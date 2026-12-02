#!/usr/bin/env python3
"""Slack full export: web UI around slack_full_export.py. Standard library only.

    python3 app.py                        # http://127.0.0.1:8781

Each export is a job: a folder under DATA_DIR/jobs/<id>/ holding the export itself
(export/), job.json (status, run history) and runner.log. The exporter runs as a child
process; Stop sends it SIGTERM (it checkpoints and exits), Resume runs it again on the
same folder and it carries on from where it stopped. A run that crashes or loses the
network is retried by itself with growing delays; a rejected token is not retried.

Tokens are kept in this process's memory only, unless "keep tokens on this server" is
ticked for a job: then they go to jobs/<id>/tokens.secret (mode 600) so the job can
resume by itself after the server or the machine restarts. Deleting the job deletes it.

Environment:
    DATA_DIR       where jobs live (default: DataLabs/outputs/slack-full-export inside the
                   workspace, else ./data next to this file)
    PORT           default 8781
    BIND           default 127.0.0.1. Keep it there and reach the UI over an SSH or SSM
                   tunnel; only bind 0.0.0.0 together with UI_PASSWORD.
    UI_PASSWORD    if set, the UI asks for it (HTTP basic auth, any user name)
    ALLOWED_HOSTS  comma separated Host headers accepted ("*" = any); default localhost
    MAX_AUTO_RETRIES  default 8
"""
from __future__ import annotations

import base64
import hmac
import json
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import threading
import time
import zipfile
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
EXPORTER = HERE / "slack_full_export.py"


def _default_data_dir():
    if os.environ.get("DATA_DIR"):
        return Path(os.environ["DATA_DIR"])
    if (HERE.parent / "datalabs_paths.py").exists():       # inside the DataLabs workspace
        sys.path.insert(0, str(HERE.parent))
        from datalabs_paths import outputs_for
        return outputs_for("slack-full-export")
    return HERE / "data"


DATA_DIR = _default_data_dir().resolve()
JOBS_DIR = DATA_DIR / "jobs"
PORT = int(os.environ.get("PORT", "8781"))
BIND = os.environ.get("BIND", "127.0.0.1")
UI_PASSWORD = os.environ.get("UI_PASSWORD", "")
_hosts = os.environ.get("ALLOWED_HOSTS", f"localhost:{PORT},127.0.0.1:{PORT},localhost,127.0.0.1")
ALLOWED_HOSTS = None if _hosts.strip() == "*" else {h.strip() for h in _hosts.split(",") if h.strip()}
MAX_AUTO_RETRIES = int(os.environ.get("MAX_AUTO_RETRIES", "8"))
EXIT_CONFIG, EXIT_STOPPED = 2, 130
TOKEN_RE = re.compile(r"^xox[bp]-[A-Za-z0-9-]{10,}$")
ID_RE = re.compile(r"^[0-9a-f]{12}$")
SKIP_IN_ZIP = {"_work", "_index"}
JOBS: dict[str, "Job"] = {}
JOBS_LOCK = threading.Lock()
SHUTTING_DOWN = threading.Event()
RESUMABLE_ON_BOOT = ("running", "stopping", "retrying", "server_stopped")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def write_json(path: Path, obj, mode=None):
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=1)
    if mode:
        os.chmod(tmp, mode)
    os.replace(tmp, path)


def read_json(path: Path, default=None):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def tail(path: Path, max_bytes=40_000, lines=200):
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            f.seek(max(0, size - max_bytes))
            data = f.read().decode("utf-8", "replace")
    except OSError:
        return []
    out = data.splitlines()
    if size > max_bytes:
        out = out[1:]
    return out[-lines:]


def pid_alive(pid):
    if not pid:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def parse_tokens(raw):
    if isinstance(raw, str):
        raw = re.split(r"[\s,]+", raw)
    toks, seen = [], set()
    for t in raw or []:
        t = (t or "").strip()
        if not t or t in seen:
            continue
        if t.startswith("xapp-"):
            raise ValueError("xapp- is an app-level token. Use the User OAuth Token (xoxp-) "
                             "or the Bot User OAuth Token (xoxb-).")
        if not TOKEN_RE.match(t):
            raise ValueError(f"'{t[:9]}...' is not a Slack user (xoxp-) or bot (xoxb-) token.")
        seen.add(t)
        toks.append(t)
    return toks


class NeedTokens(Exception):
    pass


class Job:
    def __init__(self, jid, meta=None):
        self.id = jid
        self.dir = JOBS_DIR / jid
        self.export_dir = self.dir / "export"
        self.secret = self.dir / "tokens.secret"
        self.meta = meta or {}
        self.lock = threading.RLock()
        self.tokens = None
        self.proc = None
        self.adopted_pid = None
        self.stop_requested = False
        self.retry_timer = None
        self.retry_at = None
        self._size = (0, 0.0)

    # -- persistence ---------------------------------------------------------
    @classmethod
    def create(cls, label, keep_tokens):
        jid = secrets.token_hex(6)
        job = cls(jid, {"id": jid, "label": label, "created": now_iso(), "status": "new",
                        "keep_tokens": bool(keep_tokens), "runs": [], "auto_retries": 0,
                        "last_error": None, "team": None})
        job.export_dir.mkdir(parents=True)
        os.chmod(job.dir, 0o700)
        job.save()
        return job

    def save(self):
        write_json(self.dir / "job.json", self.meta)

    def set_tokens(self, tokens):
        self.tokens = tokens
        if self.meta.get("keep_tokens"):
            write_json(self.secret, tokens, mode=0o600)

    def saved_tokens(self):
        return read_json(self.secret) if self.secret.exists() else None

    # -- running ---------------------------------------------------------------
    def running(self):
        with self.lock:
            if self.proc is not None and self.proc.poll() is None:
                return True
            return bool(self.adopted_pid and pid_alive(self.adopted_pid))

    def start(self, tokens=None, reason="start"):
        with self.lock:
            if self.running():
                raise ValueError("this export is already running")
            if tokens:
                self.set_tokens(tokens)
            toks = self.tokens or self.saved_tokens()
            if not toks:
                raise NeedTokens("Paste the tokens again to resume (they are not kept on this server).")
            self.tokens = toks
            self.cancel_retry()
            if reason in ("start", "resume"):
                self.meta["auto_retries"] = 0
            env = {k: v for k, v in os.environ.items() if not k.startswith("SLACK_TOKEN")}
            env["SLACK_TOKENS"] = ",".join(toks)
            env["PYTHONUNBUFFERED"] = "1"
            err = open(self.dir / "runner.log", "ab")
            err.write(f"\n=== {now_iso()} run ({reason})\n".encode())
            err.flush()
            self.proc = subprocess.Popen(
                [sys.executable, str(EXPORTER), "--out", str(self.export_dir)],
                env=env, cwd=str(HERE), stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                stderr=err, start_new_session=True)
            err.close()
            self.stop_requested = False
            self.meta.update(status="running", pid=self.proc.pid, last_error=None)
            self.meta["runs"].append({"started": now_iso(), "reason": reason})
            self.save()
            proc = self.proc
        threading.Thread(target=self._watch, args=(proc,), daemon=True).start()

    def _watch(self, proc):
        rc = proc.wait()
        self._finished(rc)

    def _watch_adopted(self, pid):
        while pid_alive(pid):
            time.sleep(3)
        phase = (read_json(self.export_dir / "progress.json") or {}).get("phase")
        self._finished({"finished": 0, "stopped": EXIT_STOPPED}.get(phase, 1))

    def _finished(self, rc):
        with self.lock:
            self.proc = None
            self.adopted_pid = None
            self._size = (0, 0.0)           # re-measure disk use now that the run is over
            run = self.meta["runs"][-1] if self.meta["runs"] else {}
            run.update(ended=now_iso(), exit=rc)
            self.meta["pid"] = None
            if SHUTTING_DOWN.is_set() and not self.stop_requested:
                self.meta["status"] = "server_stopped"     # resumed by load_jobs() on next start
                self.save()
                return
            summary = read_json(self.export_dir / "summary.json") or {}
            prog = read_json(self.export_dir / "progress.json") or {}
            self.meta["team"] = prog.get("team") or summary.get("team") or self.meta.get("team")
            if self.stop_requested or rc in (EXIT_STOPPED, -signal.SIGTERM, -signal.SIGINT):
                self.meta["status"] = "stopped"
            elif rc == 0:
                gaps = len(summary.get("not_exported") or [])
                files_failed = sum(v for k, v in (summary.get("files") or {}).items() if k == "failed")
                self.meta["status"] = "finished_with_gaps" if gaps or files_failed else "finished"
                self.meta["finished"] = now_iso()
            else:
                self.meta["last_error"] = self._error_text(rc)
                if rc == EXIT_CONFIG:
                    self.meta["status"] = "needs_attention"
                elif self.meta.get("auto_retries", 0) < MAX_AUTO_RETRIES and self.tokens:
                    n = self.meta["auto_retries"] = self.meta.get("auto_retries", 0) + 1
                    delay = min(900, 30 * 2 ** (n - 1))
                    self.meta["status"] = "retrying"
                    self.schedule_retry(delay)
                else:
                    self.meta["status"] = "failed"
            self.save()

    def _error_text(self, rc):
        lines = [l for l in tail(self.dir / "runner.log", lines=40) if l.strip() and not l.startswith("===")]
        if lines:
            return "\n".join(lines[-8:])
        errs = [l for l in tail(self.export_dir / "export.log", lines=200) if " ERROR " in l]
        return "\n".join(errs[-5:]) or f"exporter exited with code {rc}"

    def schedule_retry(self, delay, reason=None):
        self.cancel_retry()
        self.retry_at = time.time() + delay
        self.retry_timer = threading.Timer(delay, self._retry, args=(reason,))
        self.retry_timer.daemon = True
        self.retry_timer.start()

    def cancel_retry(self):
        if self.retry_timer:
            self.retry_timer.cancel()
        self.retry_timer = None
        self.retry_at = None

    def _retry(self, reason=None):
        try:
            self.start(reason=reason or f"auto-retry {self.meta.get('auto_retries')}")
        except Exception as e:
            with self.lock:
                self.meta.update(status="failed", last_error=f"auto-retry could not start: {e}")
                self.save()

    def stop(self):
        with self.lock:
            self.stop_requested = True
            self.cancel_retry()
            pid = self.proc.pid if self.proc is not None and self.proc.poll() is None else \
                (self.adopted_pid if self.adopted_pid and pid_alive(self.adopted_pid) else None)
            if not pid:
                if self.meta["status"] in ("retrying", "interrupted"):
                    self.meta["status"] = "stopped"
                    self.save()
                return
            self.meta["status"] = "stopping"
            self.save()
        try:
            os.killpg(pid, signal.SIGTERM)
        except ProcessLookupError:
            return

        def escalate():
            time.sleep(90)
            if pid_alive(pid):
                try:
                    os.killpg(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
        threading.Thread(target=escalate, daemon=True).start()

    def delete(self):
        with self.lock:
            if self.running():
                raise ValueError("stop the export first")
            self.cancel_retry()
            shutil.rmtree(self.dir, ignore_errors=True)

    # -- views -------------------------------------------------------------------
    def size_bytes(self):
        n, at = self._size
        if time.time() - at > (20 if self.running() else 300):
            total = 0
            for root, _, files in os.walk(self.export_dir):
                for f in files:
                    try:
                        total += os.lstat(os.path.join(root, f)).st_size
                    except OSError:
                        pass
            self._size = (total, time.time())
            n = total
        return n

    def snapshot(self):
        with self.lock:
            m = dict(self.meta)
            running = self.running()
        prog = read_json(self.export_dir / "progress.json") or {}
        summary = read_json(self.export_dir / "summary.json")
        snap = {
            **{k: m.get(k) for k in ("id", "label", "created", "status", "team", "keep_tokens",
                                     "auto_retries", "last_error", "finished")},
            "runs": m.get("runs", [])[-10:], "run_count": len(m.get("runs", [])),
            "running": running, "has_tokens": bool(self.tokens or self.secret.exists()),
            "retry_in": max(0, int(self.retry_at - time.time())) if self.retry_at else None,
            "progress": prog or None,
            "size_bytes": self.size_bytes(),
            "export_path": str(self.export_dir),
        }
        if summary:
            snap["summary"] = {k: summary.get(k) for k in (
                "team", "conversations", "coverage_by_type", "messages", "thread_replies", "users",
                "files", "dm_coverage", "not_exported", "started_utc", "finished_utc")}
            if snap["summary"].get("not_exported") and len(snap["summary"]["not_exported"]) > 200:
                snap["summary"]["not_exported"] = snap["summary"]["not_exported"][:200]
        return snap


def load_jobs():
    JOBS_DIR.mkdir(parents=True, exist_ok=True)
    for d in sorted(JOBS_DIR.iterdir()):
        meta = read_json(d / "job.json")
        if not meta or not ID_RE.match(d.name):
            continue
        job = Job(d.name, meta)
        JOBS[d.name] = job
        if meta.get("status") in RESUMABLE_ON_BOOT:
            pid = meta.get("pid")
            prog = read_json(job.export_dir / "progress.json") or {}
            if pid and pid_alive(pid) and prog.get("pid") == pid:
                # the exporter outlived the UI server (it runs in its own session): adopt it
                job.adopted_pid = pid
                job.meta["status"] = "running"
                threading.Thread(target=job._watch_adopted, args=(pid,), daemon=True).start()
                print(f"job {d.name}: exporter pid {pid} still running, re-attached", flush=True)
            else:
                job.meta["status"] = "interrupted"
                job.meta["pid"] = None
                if job.saved_tokens():
                    job.tokens = job.saved_tokens()
                    job.meta["status"] = "retrying"
                    job.schedule_retry(5, reason="resume after server restart")
                    print(f"job {d.name}: was running when the server stopped; resuming in 5s", flush=True)
            job.save()


# ── HTTP ─────────────────────────────────────────────────────────────────────

class Handler(BaseHTTPRequestHandler):
    server_version = "SlackFullExport"

    def log_message(self, fmt, *args):
        sys.stderr.write(f"{self.command} {self.path.split('?')[0]}\n")

    def _json(self, code, obj):
        raw = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _guard(self):
        if ALLOWED_HOSTS is not None and self.headers.get("Host", "") not in ALLOWED_HOSTS:
            self._json(403, {"error": "host not allowed (set ALLOWED_HOSTS)"})
            return False
        if UI_PASSWORD:
            got = self.headers.get("Authorization", "")
            ok = False
            if got.startswith("Basic "):
                try:
                    _, _, pw = base64.b64decode(got[6:]).decode().partition(":")
                    ok = hmac.compare_digest(pw.encode(), UI_PASSWORD.encode())
                except Exception:
                    ok = False
            if not ok:
                self.send_response(401)
                self.send_header("WWW-Authenticate", 'Basic realm="Slack export"')
                self.send_header("Content-Length", "0")
                self.end_headers()
                return False
        return True

    def _body(self):
        # A JSON content type forces a CORS preflight, which this server never grants.
        if "application/json" not in self.headers.get("Content-Type", ""):
            raise ValueError("send application/json")
        n = int(self.headers.get("Content-Length", "0"))
        if n > 2_000_000:
            raise ValueError("request too large")
        return json.loads(self.rfile.read(n) or b"{}")

    def _job(self, jid):
        job = JOBS.get(jid) if ID_RE.match(jid or "") else None
        if not job:
            self._json(404, {"error": "no such export"})
        return job

    def do_GET(self):
        if not self._guard():
            return
        p = self.path.split("?")[0].rstrip("/") or "/"
        parts = p.split("/")
        if p == "/":
            raw = (HERE / "index.html").read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)
        elif p == "/api/jobs":
            with JOBS_LOCK:
                jobs = sorted(JOBS.values(), key=lambda j: j.meta.get("created", ""), reverse=True)
            self._json(200, {"jobs": [j.snapshot() for j in jobs], "data_dir": str(DATA_DIR),
                             "max_auto_retries": MAX_AUTO_RETRIES})
        elif len(parts) == 5 and parts[1] == "api" and parts[2] == "jobs" and parts[4] == "log":
            job = self._job(parts[3])
            if job:
                self._json(200, {"export_log": tail(job.export_dir / "export.log"),
                                 "runner_log": tail(job.dir / "runner.log", lines=60)})
        elif len(parts) == 3 and parts[1] == "download":
            job = self._job(parts[2])
            if job:
                self._download(job)
        elif p == "/healthz":
            self._json(200, {"ok": True})
        else:
            self._json(404, {"error": "not found"})

    def _download(self, job):
        if job.running():
            return self._json(409, {"error": "stop the export (or let it finish) before downloading"})
        if not job.export_dir.exists():
            return self._json(404, {"error": "nothing exported yet"})
        name = re.sub(r"[^A-Za-z0-9._-]+", "_", job.meta.get("label") or job.id)[:60]
        self.send_response(200)
        self.send_header("Content-Type", "application/zip")
        self.send_header("Content-Disposition", f'attachment; filename="slack_export_{name}_{job.id}.zip"')
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        # Streamed straight to the socket: no temporary zip, so a 100 GB export needs no
        # 100 GB of extra disk. JSON is deflated, uploads (mostly compressed already) stored.
        try:
            with zipfile.ZipFile(self.wfile, "w", allowZip64=True) as z:
                for root, dirs, files in os.walk(job.export_dir):
                    rel_root = os.path.relpath(root, job.export_dir)
                    if rel_root == ".":
                        dirs[:] = [d for d in dirs if d not in SKIP_IN_ZIP]
                    dirs.sort()
                    for fn in sorted(files):
                        if fn.endswith((".part", ".tmp")):
                            continue
                        full = os.path.join(root, fn)
                        arc = os.path.normpath(os.path.join(rel_root, fn))
                        comp = zipfile.ZIP_DEFLATED if fn.endswith((".json", ".log", ".jsonl", ".txt")) \
                            else zipfile.ZIP_STORED
                        z.write(full, arc, compress_type=comp)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_POST(self):
        if not self._guard():
            return
        p = self.path.split("?")[0].rstrip("/")
        parts = p.split("/")
        try:
            body = self._body()
        except (ValueError, json.JSONDecodeError) as e:
            return self._json(400, {"error": str(e)})
        try:
            if p == "/api/check":
                return self._json(200, run_check(parse_tokens(body.get("tokens"))))
            if p == "/api/jobs":
                toks = parse_tokens(body.get("tokens"))
                if not toks:
                    raise ValueError("Paste at least one token.")
                label = (body.get("label") or "").strip()[:80] or f"export {datetime.now():%Y-%m-%d %H:%M}"
                job = Job.create(label, body.get("keep_tokens"))
                with JOBS_LOCK:
                    JOBS[job.id] = job
                job.start(toks, reason="start")
                return self._json(200, {"id": job.id})
            if len(parts) == 5 and parts[1] == "api" and parts[2] == "jobs":
                job = self._job(parts[3])
                if not job:
                    return
                action = parts[4]
                if action == "stop":
                    job.stop()
                elif action == "resume":
                    toks = parse_tokens(body.get("tokens")) if body.get("tokens") else None
                    job.start(toks, reason="resume")
                elif action == "forget-tokens":
                    with job.lock:
                        job.secret.unlink(missing_ok=True)
                        job.meta["keep_tokens"] = False
                        if not job.running():
                            job.tokens = None
                        job.save()
                else:
                    return self._json(404, {"error": "unknown action"})
                return self._json(200, {"ok": True})
        except NeedTokens as e:
            return self._json(409, {"error": str(e), "need_tokens": True})
        except ValueError as e:
            return self._json(400, {"error": str(e)})
        self._json(404, {"error": "not found"})

    def do_DELETE(self):
        if not self._guard():
            return
        parts = self.path.split("?")[0].rstrip("/").split("/")
        if len(parts) == 4 and parts[1] == "api" and parts[2] == "jobs":
            job = self._job(parts[3])
            if not job:
                return
            try:
                job.delete()
            except ValueError as e:
                return self._json(409, {"error": str(e)})
            with JOBS_LOCK:
                JOBS.pop(job.id, None)
            return self._json(200, {"ok": True})
        self._json(404, {"error": "not found"})


def run_check(tokens):
    if not tokens:
        raise ValueError("Paste at least one token.")
    scratch = DATA_DIR / "_check" / secrets.token_hex(6)
    scratch.mkdir(parents=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith("SLACK_TOKEN")}
    env["SLACK_TOKENS"] = ",".join(tokens)
    try:
        r = subprocess.run([sys.executable, str(EXPORTER), "--check", "--out", str(scratch)],
                           env=env, cwd=str(HERE), capture_output=True, text=True, timeout=600)
        text = (r.stdout + ("\n" + r.stderr if r.stderr.strip() else "")).strip()
        ok = r.returncode == 0
    except subprocess.TimeoutExpired:
        text, ok = "The check took longer than 10 minutes and was stopped.", False
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    text = "\n".join(re.sub(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d  ", "", l) for l in text.splitlines())
    return {"ok": ok, "output": text}


def main():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    os.chmod(DATA_DIR, 0o700)
    # CONTAINER_BIND_OK: set by the Dockerfile, where 0.0.0.0 is the container's own interface
    # and docker-compose publishes the port on the host's loopback only.
    if BIND not in ("127.0.0.1", "localhost", "::1") and not UI_PASSWORD \
            and os.environ.get("CONTAINER_BIND_OK") != "1":
        print("refusing to listen on a non-local address without UI_PASSWORD; set UI_PASSWORD "
              "or use BIND=127.0.0.1 with an SSH/SSM tunnel", file=sys.stderr)
        sys.exit(2)
    load_jobs()
    srv = ThreadingHTTPServer((BIND, PORT), Handler)
    srv.daemon_threads = True

    def shutdown(signum, frame):
        # Stop exports cleanly so they checkpoint; jobs with saved tokens resume on the next start.
        SHUTTING_DOWN.set()
        running = [j for j in JOBS.values() if j.running()]
        for j in running:
            pid = j.proc.pid if j.proc else j.adopted_pid
            try:
                os.killpg(pid, signal.SIGTERM)
            except (ProcessLookupError, TypeError):
                pass
        deadline = time.time() + 60
        while time.time() < deadline and any(j.running() for j in running):
            time.sleep(0.5)
        time.sleep(1)        # let the watcher threads record "server_stopped"
        os._exit(0)

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    print(f"Slack full export UI on http://{BIND}:{PORT}  (data: {DATA_DIR})", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
