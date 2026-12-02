#!/usr/bin/env python3
"""Complete Slack workspace export over the Web API, for Free/Pro workspaces.

No filters: every conversation, every message, every thread reply, every file the
supplied tokens can reach, plus the workspace-level data. Written in Slack's own export
layout, so the usual importers and viewers read it as-is.

On Pro, Slack's own export (Admin -> Import/Export) gives public channels only; private
channels and DMs through Slack need Business+ or Enterprise Grid. Hence the API.

Run (any 3.12 venv works; the script is stdlib only):
    skills/repo-pii-scrub/.venv/bin/python slack_full_export.py --check   # coverage, exports nothing
    skills/repo-pii-scrub/.venv/bin/python slack_full_export.py           # the export (re-run to resume)

Tokens (never on the command line) come from the environment or DataLabs/.env:
    SLACK_TOKENS=xoxp-...,xoxp-...,xoxb-...      comma separated, any mix
    SLACK_TOKEN=xoxp-...                          a single one
or --tokens-file FILE (one per line; "label<TAB>token" or "label=token" also accepted).

What a token can reach (Slack's rule, not this script's):
    user token (xoxp)  every public channel (member or not), plus the private channels,
                       DMs and group DMs that *this user* is in, plus their reminders and
                       saved items.
    bot token  (xoxb)  only channels the app is in.
    Nobody on Pro can read other people's DMs: for complete DM coverage every member
    authorizes the app and hands over their xoxp token. Each conversation is fetched
    once, by the best token that can read it; if that token is refused, the next one
    is tried.

User Token Scopes (Bot Token Scopes for a bot):
    channels:read channels:history groups:read groups:history im:read im:history
    mpim:read mpim:history users:read users:read.email users.profile:read
    usergroups:read team:read files:read bookmarks:read emoji:read
    reminders:read stars:read                  (+ admin: access/integration logs, billing)
Make it an internal app and do NOT distribute it: since 2025 Slack throttles
conversations.history/replies to ~1 request/min for non-Marketplace distributed apps.

Throughput and backoff
    Slack limits each API method per app per workspace (Tier 2 ~20/min, Tier 3 ~50/min,
    Tier 4 ~100/min), and every token of one app shares that budget. So the pacing is a
    shared token bucket per method, not per thread or per token: history, thread replies,
    members, files and profiles each run in their own pool at their own method's limit,
    at the same time. Thread replies are fetched while history is still paging.
    On a 429 the whole method pauses for Retry-After (every worker, not just the one
    that was refused) and that method's rate drops 30%; it climbs back after a run of
    successes. 5xx, network errors and Slack's internal_error retry with exponential
    backoff and full jitter (cap 5 min, 10 tries), then the conversation is left for the
    next run. HTTP keep-alive and gzip on every API call; file downloads resume a
    partial .part with a Range request.

Output, under outputs/slack-full-export/<team-domain>/ (or --out):
    users.json channels.json groups.json dms.json mpims.json   Slack export layout
    <channel or mpim name>/<YYYY-MM-DD>.json, <DM id>/<YYYY-MM-DD>.json
                         raw messages (with metadata), thread replies included, UTC days
    __uploads/<file id>/<name>   every file and canvas seen in messages, files.list,
                                 or as a channel canvas / canvas tab
    __emoji/<name>.<ext>         custom emoji images
    team.json team_profile.json user_profiles.json usergroups.json bots.json emoji.json
    files.json bookmarks.json personal/<user id>/{reminders,saved}.json
    access_logs.json integration_logs.json billable_info.json   (admin scope only)
    summary.json         coverage: what was exported, what was not and why
    export.log errors.jsonl   _index/ (resume bookkeeping)   _work/ (in-flight only)

Resuming: run the same command again. Finished conversations are skipped; an interrupted
one continues from the oldest page it saved and the threads it had not reached; files
already downloaded are not fetched again. --refresh starts over from nothing.

Not in the Web API, so not exported: other people's DMs, private channels no
token-holder is in, edit history and deleted messages, huddle recordings, Workflow
Builder definitions, Slack Lists item data.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import http.client
import json
import os
import random
import re
import shutil
import signal
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
# Inside the DataLabs workspace the shared path/secret helpers apply (one .env, one
# outputs root). Copied anywhere else (EC2, Docker) the tool stands alone.
sys.path[:0] = [str(HERE), str(HERE.parent)]
try:
    from datalabs_paths import env, outputs_for  # noqa: E402
except ImportError:
    def env(*names, default=""):
        return next((os.environ[n] for n in names if os.environ.get(n)), default)

    def outputs_for(component, *parts):
        return Path(os.environ.get("DATA_DIR", HERE / "data")).resolve().joinpath(*parts)

API = os.environ.get("SLACK_API_BASE", "https://slack.com/api/")
COMPONENT = "slack-full-export"
UA = "slack-full-export/2.0"

CONV_SCOPES = {  # conversation type -> (read scope, history scope)
    "public_channel": ("channels:read", "channels:history"),
    "private_channel": ("groups:read", "groups:history"),
    "mpim": ("mpim:read", "mpim:history"),
    "im": ("im:read", "im:history"),
}
OTHER_SCOPES = ["users:read", "users:read.email", "users.profile:read", "usergroups:read",
                "team:read", "files:read", "bookmarks:read", "emoji:read"]
USER_ONLY_SCOPES = ["reminders:read", "stars:read"]
LIST_FILE = {"public_channel": "channels.json", "private_channel": "groups.json",
             "mpim": "mpims.json", "im": "dms.json"}

# Requests per minute by Slack tier; methods not listed default to Tier 3.
TIER = {1: 1, 2: 20, 3: 50, 4: 100}
METHOD_TIER = {
    "conversations.list": 2, "conversations.history": 3, "conversations.replies": 3,
    "conversations.info": 3, "conversations.members": 4, "users.list": 2,
    "users.profile.get": 4, "team.profile.get": 3, "team.info": 3, "usergroups.list": 2,
    "emoji.list": 2, "bookmarks.list": 3, "bots.info": 3, "files.list": 3, "files.info": 4,
    "team.accessLogs": 2, "team.integrationLogs": 2, "team.billableInfo": 2,
    "reminders.list": 2, "stars.list": 3, "auth.test": 4,
}
DOWNLOAD_PER_MIN = 600   # files.slack.com is not tiered; this only starts the adaptive rate
# Test hook only (the mock suite runs at 100x); never set it against real Slack.
RATE_SCALE = float(os.environ.get("SLACK_FULL_EXPORT_RATE_SCALE", "1"))

# Errors meaning "this token cannot read that conversation": try the next token.
ACCESS_ERRORS = {"not_in_channel", "channel_not_found", "missing_scope", "not_allowed_token_type",
                 "access_denied", "no_permission", "method_not_supported_for_channel_type",
                 "invalid_auth", "token_revoked", "token_expired", "account_inactive"}
TRANSIENT_ERRORS = {"internal_error", "fatal_error", "service_unavailable", "request_timeout"}
MAX_TRANSIENT = 10
BACKOFF_CAP = 300
MAX_429_WAITS = 1000

HISTORY_WORKERS, REPLIES_WORKERS, MISC_WORKERS, DOWNLOAD_WORKERS = 4, 6, 6, 8
THREAD_CHUNK = 25
FILE_KEYS = ("id", "name", "title", "filetype", "pretty_type", "mimetype", "size", "user",
             "created", "mode", "is_external", "external_type", "url_private",
             "url_private_download", "permalink", "file_access")


class SlackError(RuntimeError):
    def __init__(self, msg, code=None):
        super().__init__(msg)
        self.code = code


class Stopped(Exception):
    pass


EXIT_CONFIG = 2      # bad token / wrong workspace: retrying will not help
EXIT_STOPPED = 130   # stopped by Ctrl-C or SIGTERM; resumable


def fatal(msg):
    print(msg, file=sys.stderr, flush=True)
    sys.exit(EXIT_CONFIG)


STOP = threading.Event()


def nap(seconds):
    """Sleep that wakes up on Ctrl-C."""
    if STOP.wait(max(0.0, seconds)):
        raise Stopped()


def jitter_backoff(attempt):
    return max(1.0, random.uniform(0, min(BACKOFF_CAP, 2 * 2 ** attempt)))


# ── small utilities ──────────────────────────────────────────────────────────

class Log:
    def __init__(self, out: Path):
        self.lock = threading.Lock()
        self.fh = open(out / "export.log", "a", encoding="utf-8")
        self.err = open(out / "errors.jsonl", "a", encoding="utf-8")

    def __call__(self, msg):
        line = f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}  {msg}"
        with self.lock:
            print(line, flush=True)
            self.fh.write(line + "\n")
            self.fh.flush()

    def error(self, where, msg, **kw):
        self(f"ERROR {where}: {msg}")
        with self.lock:
            self.err.write(json.dumps({"at": datetime.now(timezone.utc).isoformat(),
                                       "where": where, "error": str(msg), **kw}) + "\n")
            self.err.flush()


def write_json(path: Path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{threading.get_ident()}.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False)
    os.replace(tmp, path)


def read_json(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def read_jsonl(path: Path):
    if not path.exists():
        return
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                try:
                    yield json.loads(line)
                except ValueError:      # torn last line after a crash
                    continue


def safe_name(s, fallback="x"):
    return re.sub(r"[^A-Za-z0-9._-]+", "_", s or "").strip("._")[:120] or fallback


def utc_day(ts):
    return datetime.fromtimestamp(float(ts), timezone.utc).strftime("%Y-%m-%d")


def trusted_host(url):
    """The token is only ever sent to Slack itself (or the API host when mocked)."""
    host = urllib.parse.urlparse(url).hostname or ""
    api_host = urllib.parse.urlparse(API).hostname or ""
    return host == api_host or host == "slack.com" or host.endswith(".slack.com")


# ── rate limiting: one adaptive token bucket per method, shared by all tokens ─

class Bucket:
    def __init__(self, name, per_min):
        self.name = name
        self.nominal = per_min / 60.0
        self.rate = self.nominal
        self.floor = self.nominal * 0.2
        self.ceiling = self.nominal * 1.5
        self.capacity = max(1.0, per_min / 12.0)   # ~5 s of burst
        self.tokens = 1.0
        self.last = time.monotonic()
        self.blocked_until = 0.0
        self.streak = 0
        self.lock = threading.Lock()
        self.stats = Counter()

    def acquire(self):
        while True:
            with self.lock:
                now = time.monotonic()
                self.tokens = min(self.capacity, self.tokens + (now - self.last) * self.rate)
                self.last = now
                if now < self.blocked_until:
                    delay = self.blocked_until - now
                elif self.tokens >= 1:
                    self.tokens -= 1
                    self.stats["requests"] += 1
                    return
                else:
                    delay = (1 - self.tokens) / self.rate
            self.stats["paced_seconds"] += delay
            nap(min(delay, 5.0))

    def throttled(self, retry_after):
        with self.lock:
            until = time.monotonic() + retry_after
            first = until > self.blocked_until + 1
            self.blocked_until = max(self.blocked_until, until)
            if first:      # one 429 burst from many workers counts once
                self.rate = max(self.floor, self.rate * 0.7)
                self.stats["rate_limited"] += 1
                self.stats["rate_limit_seconds"] += int(retry_after)
            self.tokens = 0
            self.streak = 0
            return first

    def ok(self):
        with self.lock:
            self.streak += 1
            if self.streak >= 20 and self.rate < self.ceiling:
                self.rate = min(self.ceiling, self.rate + self.nominal * 0.05)
                self.streak = 0


class Limits:
    def __init__(self):
        self.buckets = {}
        self.lock = threading.Lock()

    def get(self, name):
        with self.lock:
            b = self.buckets.get(name)
            if b is None:
                per_min = DOWNLOAD_PER_MIN if name == "download" else TIER[METHOD_TIER.get(name, 3)]
                b = self.buckets[name] = Bucket(name, per_min * RATE_SCALE)
            return b

    def report(self):
        return {n: {**dict(b.stats), "rate_per_min_now": round(b.rate * 60, 1)}
                for n, b in sorted(self.buckets.items())}


# ── HTTP: keep-alive per thread, gzip, no token leaks on redirect ────────────

class _SafeRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        new = super().redirect_request(req, fp, code, msg, headers, newurl)
        if new is not None and not trusted_host(newurl):
            new.remove_header("Authorization")
        return new


_OPENER = urllib.request.build_opener(_SafeRedirect)


class Client:
    def __init__(self, token, log, label, limits):
        self.token = token
        self.log = log
        self.label = label
        self.limits = limits
        self.local = threading.local()
        self.stats = Counter()

    def _conn(self, scheme, netloc, fresh=False):
        pool = getattr(self.local, "pool", None)
        if pool is None:
            pool = self.local.pool = {}
        key = (scheme, netloc)
        if fresh and key in pool:
            pool.pop(key).close()
        if key not in pool:
            cls = http.client.HTTPSConnection if scheme == "https" else http.client.HTTPConnection
            pool[key] = cls(netloc, timeout=90)
        return pool[key]

    def _get(self, url):
        """One GET over a kept-alive connection. Returns (status, headers, body bytes)."""
        u = urllib.parse.urlsplit(url)
        path = u.path + ("?" + u.query if u.query else "")
        headers = {"User-Agent": UA, "Accept-Encoding": "gzip", "Connection": "keep-alive",
                   "Authorization": f"Bearer {self.token}"}
        key = (u.scheme, u.netloc)
        for reuse in (True, False):
            conn = self._conn(u.scheme, u.netloc, fresh=not reuse)
            try:
                conn.request("GET", path, headers=headers)
                r = conn.getresponse()
                body = r.read()
                break
            except (http.client.RemoteDisconnected, http.client.CannotSendRequest,
                    http.client.BadStatusLine, BrokenPipeError, ConnectionResetError):
                conn.close()
                self.local.pool.pop(key, None)
                if not reuse:      # a fresh connection failed too: a real network error
                    raise
            except BaseException:
                conn.close()
                self.local.pool.pop(key, None)
                raise
        if r.getheader("Content-Encoding", "") == "gzip":
            body = gzip.decompress(body)
        elif r.getheader("Content-Encoding", "") == "deflate":
            body = zlib.decompress(body)
        if r.getheader("Connection", "").lower() == "close":
            conn.close()
            self.local.pool.pop((u.scheme, u.netloc), None)
        return r.status, r, body

    def call(self, method, **params):
        url = API + method + ("?" + urllib.parse.urlencode(params) if params else "")
        bucket = self.limits.get(method)
        transient = waits = 0
        while True:
            bucket.acquire()
            try:
                status, resp, body = self._get(url)
            except (OSError, http.client.HTTPException) as e:
                transient += 1
                self.stats["retries"] += 1
                if transient > MAX_TRANSIENT:
                    raise SlackError(f"{method}: network error {e}", code="network")
                nap(jitter_backoff(transient))
                continue
            retry_after = resp.getheader("Retry-After")
            data = None
            if status == 200:
                try:
                    data = json.loads(body)
                except ValueError:
                    status = 502     # truncated/garbled body: treat as transient
            if status == 429 or (data is not None and data.get("error") == "ratelimited"):
                waits += 1
                if waits > MAX_429_WAITS:
                    raise SlackError(f"{method}: still rate limited after {waits} waits", code="ratelimited")
                try:
                    secs = max(1.0, float(retry_after or 30))
                except ValueError:
                    secs = 30.0
                if bucket.throttled(secs + random.uniform(0, 1)):
                    self.log(f"[{self.label}] {method} rate limited: whole method paused "
                             f"{secs:.0f}s, now {bucket.rate * 60:.0f}/min")
                continue
            if status >= 500 or status == 408 or data is None:
                transient += 1
                self.stats["retries"] += 1
                if transient > MAX_TRANSIENT:
                    raise SlackError(f"{method}: HTTP {status} after {transient} tries", code=f"http_{status}")
                nap(jitter_backoff(transient))
                continue
            if status != 200:
                raise SlackError(f"{method}: HTTP {status}", code=f"http_{status}")
            if data.get("ok"):
                bucket.ok()
                self.stats["calls"] += 1
                scopes = resp.getheader("x-oauth-scopes")
                if scopes is not None:
                    data["_scopes"] = sorted(s.strip() for s in scopes.split(",") if s.strip())
                return data
            err = data.get("error", "unknown_error")
            if err in TRANSIENT_ERRORS and transient < MAX_TRANSIENT:
                transient += 1
                self.stats["retries"] += 1
                nap(jitter_backoff(transient))
                continue
            needed = data.get("needed")
            raise SlackError(f"{method}: {err}" + (f" (needs {needed})" if needed else ""), code=err)

    def paged(self, method, key, limit=200, **params):
        cursor = None
        while True:
            p = dict(params, limit=limit)
            if cursor:
                p["cursor"] = cursor
            body = self.call(method, **p)
            yield from body.get(key) or []
            cursor = (body.get("response_metadata") or {}).get("next_cursor")
            if not cursor:
                return

    def page_numbered(self, method, key, count=1000, max_pages=None, **params):
        page = 1
        while True:
            body = self.call(method, count=count, page=page, **params)
            yield from body.get(key) or []
            paging = body.get("paging") or {}
            if page >= paging.get("pages", 1) or not body.get(key) or page == max_pages:
                return
            page += 1

    def download(self, url, dest: Path, expected_size=None, html_ok=False):
        """Stream url to dest, resuming dest.part with Range. Returns (bytes, sha256)."""
        bucket = self.limits.get("download")
        part = dest.with_name(dest.name + ".part")
        transient = waits = 0
        while True:
            offset = part.stat().st_size if part.exists() else 0
            if expected_size is not None and offset > expected_size:
                part.unlink()
                offset = 0
            headers = {"User-Agent": UA}
            if trusted_host(url):
                headers["Authorization"] = f"Bearer {self.token}"
            if offset:
                headers["Range"] = f"bytes={offset}-"
            bucket.acquire()
            try:
                r = _OPENER.open(urllib.request.Request(url, headers=headers), timeout=120)
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    waits += 1
                    if waits > MAX_429_WAITS:
                        raise SlackError("download still rate limited", code="ratelimited")
                    try:
                        secs = max(1.0, float(e.headers.get("Retry-After", "30")))
                    except ValueError:
                        secs = 30.0
                    bucket.throttled(secs + random.uniform(0, 1))
                    continue
                if e.code == 416:
                    part.unlink(missing_ok=True)
                    continue
                if e.code >= 500 and transient < MAX_TRANSIENT:
                    transient += 1
                    nap(jitter_backoff(transient))
                    continue
                raise SlackError(f"HTTP {e.code}", code=f"http_{e.code}")
            except (OSError, http.client.HTTPException) as e:
                transient += 1
                if transient > MAX_TRANSIENT:
                    raise SlackError(f"network error {e}", code="network")
                nap(jitter_backoff(transient))
                continue
            try:
                with r:
                    append = offset and r.status == 206
                    ctype = r.headers.get("Content-Type", "")
                    clen = r.headers.get("Content-Length")
                    total = (offset if append else 0) + int(clen) if clen and clen.isdigit() else None
                    with open(part, "ab" if append else "wb") as out:
                        first = not append
                        while True:
                            if STOP.is_set():
                                raise Stopped()
                            chunk = r.read(1 << 20)
                            if not chunk:
                                break
                            if first and not html_ok and ctype.startswith("text/html") \
                                    and b"<html" in chunk[:500].lower():
                                raise SlackError("got an HTML sign-in page (token lacks files:read "
                                                 "or has no access to this file)", code="html")
                            first = False
                            out.write(chunk)
                if total is not None and part.stat().st_size < total:
                    # http.client returns a short body rather than raising when the peer
                    # hangs up early; resume from what arrived.
                    raise ConnectionResetError(f"short read: {part.stat().st_size} of {total} bytes")
            except SlackError:
                part.unlink(missing_ok=True)
                raise
            except (OSError, http.client.HTTPException) as e:   # dropped mid-stream: resume
                transient += 1
                if transient > MAX_TRANSIENT:
                    raise SlackError(f"network error {e}", code="network")
                nap(jitter_backoff(transient))
                continue
            bucket.ok()
            os.replace(part, dest)
            return sha256_of(dest)


def sha256_of(path: Path):
    h, n = hashlib.sha256(), 0
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
            n += len(chunk)
    return n, h.hexdigest()


# ── tokens ───────────────────────────────────────────────────────────────────

class Token:
    def __init__(self, label, token, log, limits):
        self.label = label
        self.kind = "bot" if token.startswith("xoxb-") else "user"
        self.client = Client(token, log, label, limits)
        self.auth = {}
        self.scopes = []

    def has(self, scope):
        return scope in self.scopes

    def public(self):
        return {"label": self.label, "kind": self.kind, "user_id": self.auth.get("user_id"),
                "user": self.auth.get("user"), "team_id": self.auth.get("team_id"),
                "scopes": self.scopes}


def load_tokens(tokens_file):
    raw = []
    if tokens_file:
        for line in Path(tokens_file).read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            m = re.match(r"^(.+?)[\t=]\s*(xox[bp]-\S+)$", line)
            raw.append((m.group(1).strip(), m.group(2)) if m else (None, line))
    else:
        many = env("SLACK_TOKENS")
        one = env("SLACK_TOKEN", "SLACK_USER_TOKEN", "SLACK_BOT_TOKEN")
        vals = [t.strip() for t in many.split(",") if t.strip()] if many else ([one] if one else [])
        raw = [(None, t) for t in vals]
    out, seen = [], set()
    for i, (label, tok) in enumerate(raw, 1):
        if tok.startswith("xapp-"):
            fatal(f"token {i}: xapp- is an app-level token; use the xoxp- user or xoxb- bot token")
        if not re.match(r"^xox[bp]-", tok):
            fatal(f"token {i}: expected xoxp- (user) or xoxb- (bot)")
        if tok not in seen:
            seen.add(tok)
            out.append((label, tok))
    if not out:
        fatal("no Slack token: set SLACK_TOKENS (or SLACK_TOKEN) in DataLabs/.env, "
                 "or pass --tokens-file")
    return out


# ── one conversation's in-flight state ───────────────────────────────────────

class ConvJob:
    def __init__(self, c):
        self.c = c
        self.cid = c["id"]
        self.lock = threading.Lock()
        self.token = None
        self.info = c
        self.pending = 0           # thread chunks queued or running
        self.history_done = False
        self.failed = None
        self.finalized = False
        self.submitted = set()     # thread ts already queued this run
        self.done = threading.Event()
        self.result = None


# ── the export ───────────────────────────────────────────────────────────────

class Exporter:
    def __init__(self, args, log, out, tokens, limits):
        self.a = args
        self.log = log
        self.out = out
        self.tokens = tokens
        self.limits = limits
        self.idx = out / "_index"
        self.work = out / "_work"
        if args.refresh:
            shutil.rmtree(self.idx, ignore_errors=True)
            shutil.rmtree(self.work, ignore_errors=True)
        (self.idx / "conv").mkdir(parents=True, exist_ok=True)
        self.work.mkdir(exist_ok=True)
        self.convs = {}
        self.readers = defaultdict(list)
        self.users = {}
        self.emoji = {}
        self.jobs = {}
        self.bot_ids = set()
        self.canvas_ids = {}        # file id -> token
        self.files = {}             # file id -> {"rec", "token", "channels"}
        self.files_lock = threading.Lock()
        self.downloads = {}         # file id -> result record
        self.dl_futures = []
        self.counters = Counter()
        self.cnt_lock = threading.Lock()
        self.dl_pool = self.hist_pool = self.rep_pool = self.misc_pool = None

    def bump(self, key, n=1):
        with self.cnt_lock:
            self.counters[key] += n

    # -- discovery -----------------------------------------------------------
    def authenticate(self):
        team = None
        for t in self.tokens:
            try:
                info = t.client.call("auth.test")
            except SlackError as e:
                fatal(f"[{t.label}] token rejected ({e.code}); remove it or replace it, then re-run")
            t.auth = info
            t.scopes = info.get("_scopes", [])
            if team and info.get("team_id") != team:
                fatal(f"[{t.label}] belongs to team {info.get('team')} ({info.get('team_id')}); "
                         "all tokens must be for the same workspace")
            team = info.get("team_id")
            self.log(f"[{t.label}] {t.kind} token for {info.get('user')} ({info.get('user_id')}) "
                     f"in {info.get('team')}; {len(t.scopes)} scopes")
        team_p = self.idx / "team_id"
        if team_p.exists() and team_p.read_text().strip() != team:
            fatal(f"this output folder holds workspace {team_p.read_text().strip()}, but the tokens "
                     f"are for {team}; use a new folder (or --refresh to wipe it)")
        team_p.write_text(team)

    def discover(self):
        for t in self.tokens:
            types = [ty for ty, (rd, _) in CONV_SCOPES.items() if t.has(rd)]
            if not types:
                self.log(f"[{t.label}] no conversation read scopes; skipping discovery")
                continue
            n = 0
            for c in t.client.paged("conversations.list", "channels", limit=1000,
                                    types=",".join(types), exclude_archived="false"):
                n += 1
                prev = self.convs.get(c["id"])
                if prev is None or (c.get("is_member") and not prev.get("is_member")):
                    self.convs[c["id"]] = c
                self.readers[c["id"]].append((self.rank(t, c), t))
            self.log(f"[{t.label}] sees {n} conversations ({', '.join(types)})")
        for cid in self.readers:
            self.readers[cid] = [t for r, t in sorted(self.readers[cid], key=lambda x: x[0]) if r < 8]

    @staticmethod
    def ctype(c):
        if c.get("is_im"):
            return "im"
        if c.get("is_mpim"):
            return "mpim"
        if c.get("is_private") or c.get("is_group"):
            return "private_channel"
        return "public_channel"

    def rank(self, t, c):
        """0 best. 8+ means this token cannot read it."""
        ty = self.ctype(c)
        if not t.has(CONV_SCOPES[ty][1]):
            return 9
        if c.get("is_member") or ty == "im":
            return 0 if t.kind == "user" else 1
        if ty == "public_channel" and t.kind == "user":
            return 2
        return 8

    def dir_for(self, c):
        return c["id"] if self.ctype(c) == "im" else safe_name(c.get("name"), c["id"])

    def first_with(self, scope):
        ranked = [t for t in self.tokens if t.has(scope) and t.kind == "user"] + \
                 [t for t in self.tokens if t.has(scope) and t.kind == "bot"]
        return ranked[0] if ranked else None

    def token_by_label(self, label):
        return next((t for t in self.tokens if t.label == label), self.tokens[0])

    # -- workspace-level data (misc pool) --------------------------------------
    def _task(self, name, fn):
        def run():
            try:
                fn()
            except Stopped:
                pass
            except SlackError as e:
                self.log.error(name, e)
            except Exception as e:   # a bug must not hang or kill the run
                self.log.error(name, f"{type(e).__name__}: {e}")
        return self.misc_pool.submit(run)

    def workspace_tasks(self):
        fs = []
        t = self.first_with("users:read")
        if t:
            fs.append(self._task("users", lambda: self.task_users(t)))
        else:
            self.log.error("users.json", "no token has users:read")
        t = self.first_with("team:read")
        if t:
            fs.append(self._task("team", lambda: write_json(
                self.out / "team.json", t.client.call("team.info").get("team"))))
        t = self.first_with("usergroups:read")
        if t:
            fs.append(self._task("usergroups", lambda: write_json(
                self.out / "usergroups.json", t.client.call(
                    "usergroups.list", include_users="true", include_disabled="true",
                    include_count="true").get("usergroups"))))
        t = self.first_with("emoji:read")
        if t:
            fs.append(self._task("emoji", lambda: self.task_emoji(t)))
        admin = next((x for x in self.tokens if x.has("admin") and x.kind == "user"), None)
        if admin:
            fs.append(self._task("access_logs", lambda: self.task_access_logs(admin)))
            fs.append(self._task("integration_logs", lambda: write_json(
                self.out / "integration_logs.json",
                list(admin.client.page_numbered("team.integrationLogs", "logs")))))
            fs.append(self._task("billable_info", lambda: write_json(
                self.out / "billable_info.json",
                admin.client.call("team.billableInfo").get("billable_info"))))
        for t in self.tokens:
            if t.has("files:read"):
                fs.append(self._task(f"[{t.label}] files.list", lambda t=t: self.task_files_list(t)))
            if t.kind == "user":
                fs.append(self._task(f"[{t.label}] personal", lambda t=t: self.task_personal(t)))
        return fs

    def task_users(self, t):
        users = list(t.client.paged("users.list", "members", limit=200, include_locale="true"))
        write_json(self.out / "users.json", users)
        for u in users:
            self.users[u["id"]] = u
            if (u.get("profile") or {}).get("bot_id"):
                self.bot_ids.add(u["profile"]["bot_id"])
        self.log(f"users: {len(users)}")
        pt = self.first_with("users.profile:read")
        if not pt:
            return
        try:
            write_json(self.out / "team_profile.json", pt.client.call("team.profile.get").get("profile"))
        except SlackError as e:
            self.log.error("team.profile.get", e)
        # custom profile fields are only in users.profile.get; resumable via the cache file
        cache_p = self.idx / "user_profiles.jsonl"
        have = {r["id"] for r in read_jsonl(cache_p)}
        todo = [u["id"] for u in users if u["id"] not in have and not u.get("is_bot")
                and u["id"] != "USLACKBOT"]
        if todo:
            self.log(f"user profiles: fetching {len(todo)}")
        with open(cache_p, "a", encoding="utf-8") as fh:
            for uid in todo:
                try:
                    prof = pt.client.call("users.profile.get", user=uid, include_labels="true").get("profile")
                except SlackError as e:
                    if e.code in ("user_not_found",):
                        prof = None
                    else:
                        raise
                fh.write(json.dumps({"id": uid, "profile": prof}, ensure_ascii=False) + "\n")
                fh.flush()
        write_json(self.out / "user_profiles.json", {r["id"]: r["profile"] for r in read_jsonl(cache_p)})

    def task_emoji(self, t):
        self.emoji = t.client.call("emoji.list", include_categories="false").get("emoji") or {}
        write_json(self.out / "emoji.json", self.emoji)
        d = self.out / "__emoji"
        d.mkdir(exist_ok=True)
        n = 0
        for name, url in self.emoji.items():
            if not isinstance(url, str) or url.startswith("alias:"):
                continue
            ext = os.path.splitext(urllib.parse.urlparse(url).path)[1] or ".png"
            p = d / (safe_name(name) + ext)
            if p.exists() and p.stat().st_size:
                continue
            try:
                t.client.download(url, p)
                n += 1
            except SlackError as e:
                self.log.error(f"emoji {name}", e)
        self.log(f"custom emoji: {len(self.emoji)} ({n} images downloaded this run)")

    def task_access_logs(self, t):
        """team.accessLogs caps at 100 pages of 1000; walk back in time with `before`."""
        seen, out, before = set(), [], None
        while True:
            params = {"before": before} if before else {}
            batch = list(t.client.page_numbered("team.accessLogs", "logins", max_pages=100, **params))
            fresh = 0
            for e in batch:
                k = json.dumps(e, sort_keys=True)
                if k not in seen:
                    seen.add(k)
                    out.append(e)
                    fresh += 1
            if len(batch) < 100_000 or not fresh:
                break
            before = min(e.get("date_first", 0) for e in batch)
        write_json(self.out / "access_logs.json", out)
        self.log(f"access logs: {len(out)} entries")

    def task_files_list(self, t):
        n = 0
        for f in t.client.page_numbered("files.list", "files", count=1000):
            n += 1
            chans = (f.get("channels") or []) + (f.get("groups") or []) + (f.get("ims") or [])
            self.add_file(f, t.label, chans)
        self.log(f"[{t.label}] files.list: {n} files")

    def task_personal(self, t):
        uid = t.auth.get("user_id")
        d = self.out / "personal" / uid
        if t.has("reminders:read"):
            write_json(d / "reminders.json", t.client.call("reminders.list").get("reminders"))
        if t.has("stars:read"):
            try:
                write_json(d / "saved.json", list(t.client.paged("stars.list", "items", limit=1000)))
            except SlackError as e:
                self.log.error(f"[{t.label}] stars.list", e)

    # -- files ---------------------------------------------------------------
    def add_file(self, f, token_label, channels=()):
        fid = f.get("id")
        if not fid:
            return
        rec = {k: f[k] for k in FILE_KEYS if k in f}
        with self.files_lock:
            e = self.files.get(fid)
            is_new = e is None
            new_chans = set(channels) - (set() if is_new else e["channels"])
            if is_new:
                e = self.files[fid] = {"rec": rec, "token": token_label, "channels": set(channels)}
            else:
                if len(rec) > len(e["rec"]):
                    e["rec"] = rec
                e["channels"] |= new_chans
            if is_new or new_chans:      # persisted so a resumed run knows every file
                with open(self.idx / "filerefs.jsonl", "a", encoding="utf-8") as fh:
                    fh.write(json.dumps({"rec": e["rec"], "token": token_label,
                                         "channels": sorted(channels)}, ensure_ascii=False) + "\n")
            if fid in self.downloads or fid in self._queued:
                return
            self._queued.add(fid)
        self.dl_futures.append(self.dl_pool.submit(self.download_one, fid))

    def download_one(self, fid):
        try:
            self._download_one(fid)
        except Stopped:
            pass
        except Exception as e:
            self.log.error(f"file {fid}", f"{type(e).__name__}: {e}")

    def _download_one(self, fid):
        with self.files_lock:
            e = self.files[fid]
            f, token = dict(e["rec"]), self.token_by_label(e["token"])
        res = {"id": fid}
        url = f.get("url_private_download") or f.get("url_private")
        if f.get("mode") == "tombstone" or f.get("file_access") in ("access_denied", "file_not_found"):
            res["status"] = "unavailable"
        elif f.get("is_external") or f.get("mode") == "external":
            res["status"] = "external_link_only"
        elif not url:
            res["status"] = "no_download_url"
        else:
            dest = self.out / "__uploads" / fid / safe_name(f.get("name") or f.get("title"), fid)
            dest.parent.mkdir(parents=True, exist_ok=True)
            html_ok = (f.get("mimetype") or "").startswith("text/html") or \
                f.get("filetype") in ("quip", "canvas", "html", "space", "docs", "list")
            try:
                n, sha = token.client.download(url, dest, f.get("size"), html_ok=html_ok)
                res.update(status="downloaded", local_path=str(dest.relative_to(self.out)),
                           bytes=n, sha256=sha)
                if f.get("size") is not None and n != f["size"] and f.get("filetype") not in ("quip", "canvas"):
                    res["status"] = "downloaded_size_differs"
                self.bump("file_bytes", n)
            except SlackError as err:
                res["status"] = f"failed: {err}"
                self.log.error(f"file {fid}", err, name=f.get("name"))
        with self.files_lock:
            self.downloads[fid] = res
            self._queued.discard(fid)
            with open(self.idx / "downloads.jsonl", "a", encoding="utf-8") as fh:
                fh.write(json.dumps(res, ensure_ascii=False) + "\n")
        self.bump("files_" + res["status"].split(":")[0])

    def load_file_index(self):
        self._queued = set()
        for r in read_jsonl(self.idx / "downloads.jsonl"):
            p = self.out / r.get("local_path", "-")
            if r.get("status", "").startswith("downloaded") and p.exists() and p.stat().st_size == r.get("bytes"):
                self.downloads[r["id"]] = r
        refs = list(read_jsonl(self.idx / "filerefs.jsonl"))
        for r in refs:
            fid = r["rec"].get("id")
            e = self.files.setdefault(fid, {"rec": r["rec"], "token": r["token"], "channels": set()})
            e["channels"] |= set(r.get("channels") or [])
        if refs:
            self.log(f"resume: {len(self.files)} files known, {len(self.downloads)} already downloaded")

    def queue_known_files(self):
        for fid in list(self.files):
            if fid not in self.downloads:
                self._queued.add(fid)
                self.dl_futures.append(self.dl_pool.submit(self.download_one, fid))

    # -- conversations ---------------------------------------------------------
    def conv_done_rec(self, cid):
        return read_json(self.idx / "conv" / f"{cid}.json", None)

    def run_history(self, job):
        try:
            self._history(job)
        except Stopped:
            job.done.set()
        except SlackError as e:
            self.fail(job, e)
        except Exception as e:
            self.fail(job, f"{type(e).__name__}: {e}")

    def fail(self, job, err):
        with job.lock:
            if job.failed or job.finalized:
                return
            job.failed = str(err)
        self.log.error(job.cid, err, name=job.c.get("name"),
                       token=job.token.label if job.token else None)
        job.result = {"status": f"error: {err}", "token": job.token.label if job.token else None}
        self.bump("conversations_failed")
        job.done.set()

    def pick_token(self, job):
        last = "no_token_with_history_scope"
        for t in self.readers.get(job.cid, []):
            try:
                info = t.client.call("conversations.info", channel=job.cid,
                                     include_num_members="true").get("channel") or job.c
                return t, info, None
            except SlackError as e:
                if e.code in ACCESS_ERRORS:
                    last = e.code
                    continue
                raise
        return None, None, last

    def _history(self, job):
        c, cid = job.c, job.cid
        t, info, why = self.pick_token(job)
        if not t:
            job.result = {"status": f"unreadable: {why}"}
            self.bump("conversations_unreadable")
            job.done.set()
            return
        job.token, job.info = t, {**c, **info}
        wd = self.work / cid
        ck_p = wd / "ckpt.json"
        ck = read_json(ck_p, {})
        if ck.get("token") != t.label:          # new start, or a different token: from scratch
            shutil.rmtree(wd, ignore_errors=True)
            ck = {"token": t.label}
        (wd / "days").mkdir(parents=True, exist_ok=True)
        write_json(ck_p, ck)
        self.note_canvases(job.info, t)
        label = f"#{c.get('name')}" if c.get("name") else cid
        cl = t.client

        meta_p = wd / "meta.json"
        if not meta_p.exists():
            meta = {"members": None, "bookmarks": None}
            try:
                meta["members"] = list(cl.paged("conversations.members", "members", limit=1000, channel=cid))
            except SlackError as e:
                if self.ctype(c) == "im":
                    meta["members"] = sorted({c.get("user"), t.auth.get("user_id")} - {None})
                else:
                    self.log.error(f"{cid} members", e)
            if t.has("bookmarks:read") and self.ctype(c) != "im":
                try:
                    meta["bookmarks"] = cl.call("bookmarks.list", channel_id=cid).get("bookmarks", [])
                except SlackError as e:
                    self.log.error(f"{cid} bookmarks", e)
            write_json(meta_p, meta)

        todo_p, done_p = wd / "threads.todo", wd / "threads.done"
        done = {x for x in (done_p.read_text().split() if done_p.exists() else [])}
        resumed = [x for x in (todo_p.read_text().split() if todo_p.exists() else []) if x not in done]
        self.log(f"[{t.label}] {label}: exporting" +
                 (f" (resuming: {len(resumed)} threads pending)" if ck.get("latest") or resumed else ""))
        self.submit_threads(job, resumed)

        if not ck.get("history_done"):
            params = {"channel": cid, "inclusive": "false", "include_all_metadata": "true"}
            if ck.get("latest"):
                params["latest"] = ck["latest"]
            cursor = None
            while True:
                p = dict(params, limit=999)
                if cursor:
                    p["cursor"] = cursor
                body = cl.call("conversations.history", **p)
                msgs = body.get("messages") or []
                parents = [m["ts"] for m in msgs if m.get("reply_count")
                           and m.get("thread_ts", m["ts"]) == m["ts"]]
                with job.lock:
                    self.append_days(wd, msgs, "h")
                    if parents:
                        with open(todo_p, "a") as fh:
                            fh.write("\n".join(parents) + "\n")
                if msgs:
                    ck["latest"] = min((m["ts"] for m in msgs), key=float)
                    write_json(ck_p, ck)
                self.bump("messages", len(msgs))
                self.submit_threads(job, parents)
                cursor = (body.get("response_metadata") or {}).get("next_cursor")
                if not cursor:
                    break
            ck["history_done"] = True
            write_json(ck_p, ck)
        with job.lock:
            job.history_done = True
            ready = job.pending == 0 and not job.failed and not job.finalized
            if ready:
                job.finalized = True
        if ready:
            self.finalize(job)

    @staticmethod
    def append_days(wd, msgs, src):
        by_day = defaultdict(list)
        for m in msgs:
            if m.get("ts"):
                by_day[utc_day(m["ts"])].append(m)
        for day, ms in by_day.items():
            with open(wd / "days" / f"{day}.jsonl", "a", encoding="utf-8") as fh:
                fh.write("".join(json.dumps({"s": src, "m": m}, ensure_ascii=False) + "\n" for m in ms))

    def submit_threads(self, job, tss):
        fresh = []
        with job.lock:
            for ts in tss:
                if ts not in job.submitted:
                    job.submitted.add(ts)
                    fresh.append(ts)
            chunks = [fresh[i:i + THREAD_CHUNK] for i in range(0, len(fresh), THREAD_CHUNK)]
            job.pending += len(chunks)
        self.bump("threads_queued", len(fresh))
        for ch in chunks:
            self.rep_pool.submit(self.run_replies, job, ch)

    def run_replies(self, job, chunk):
        wd = self.work / job.cid
        try:
            for ts in chunk:
                if job.failed or STOP.is_set():
                    break
                try:
                    msgs = [r for r in job.token.client.paged(
                        "conversations.replies", "messages", limit=999, channel=job.cid, ts=ts,
                        include_all_metadata="true") if r.get("ts") != ts]
                except SlackError as e:
                    if e.code != "thread_not_found":
                        raise
                    msgs = []
                with job.lock:
                    self.append_days(wd, msgs, "r")
                    with open(wd / "threads.done", "a") as fh:
                        fh.write(ts + "\n")
                self.bump("threads_done")
                self.bump("replies", len(msgs))
        except Stopped:
            pass
        except SlackError as e:
            self.fail(job, e)
        except Exception as e:
            self.fail(job, f"{type(e).__name__}: {e}")
        finally:
            with job.lock:
                job.pending -= 1
                ready = job.history_done and job.pending == 0 and not job.failed \
                    and not job.finalized and not STOP.is_set()
                if ready:
                    job.finalized = True
            if STOP.is_set() and job.pending == 0:
                job.done.set()
            if ready:
                self.finalize(job)

    def finalize(self, job):
        """Day buckets -> sorted, de-duplicated day files. History wins on a ts clash
        (a thread broadcast appears in both history and replies)."""
        try:
            self._finalize(job)
        except Exception as e:
            with job.lock:
                job.finalized = False
            self.fail(job, f"finalize: {type(e).__name__}: {e}")

    def _finalize(self, job):
        c, cid, t = job.info, job.cid, job.token
        wd = self.work / cid
        d = self.out / self.dir_for(c)
        if d.exists():
            for old in d.glob("*.json"):
                old.unlink()
        d.mkdir(parents=True, exist_ok=True)
        n_msgs = n_reply_only = n_files = 0
        days = sorted((wd / "days").glob("*.jsonl"))
        for bucket in days:
            hist, reps = {}, {}
            for row in read_jsonl(bucket):
                m = row["m"]
                (hist if row["s"] == "h" else reps)[m["ts"]] = m
            n_reply_only += sum(1 for k in reps if k not in hist)
            reps.update(hist)
            msgs = sorted(reps.values(), key=lambda m: float(m["ts"]))
            write_json(d / (bucket.name[:-1]), msgs)      # .jsonl -> .json
            n_msgs += len(msgs)
            for m in msgs:
                if m.get("bot_id"):
                    self.bot_ids.add(m["bot_id"])
                for f in m.get("files") or []:
                    if f.get("id"):
                        n_files += 1
                        self.add_file(f, t.label, [cid])
        meta = read_json(wd / "meta.json", {})
        done_p = wd / "threads.done"
        rec = {"status": "ok", "token": t.label, "dir": self.dir_for(c), "messages": n_msgs,
               "thread_replies": n_reply_only,
               "threads": len(set(done_p.read_text().split())) if done_p.exists() else 0,
               "days": len(days), "file_refs": n_files, "conversation": c,
               "members": meta.get("members") or [], "bookmarks": meta.get("bookmarks")}
        write_json(self.idx / "conv" / f"{cid}.json", rec)
        shutil.rmtree(wd, ignore_errors=True)
        job.result = rec
        self.bump("conversations_done")
        self.log(f"[{t.label}] {('#' + c['name']) if c.get('name') else cid}: done, {n_msgs} messages "
                 f"({n_reply_only} thread-only replies), {len(days)} days, {n_files} file refs")
        job.done.set()

    def note_canvases(self, c, t):
        props = c.get("properties") or {}
        ids = []
        if (props.get("canvas") or {}).get("file_id"):
            ids.append(props["canvas"]["file_id"])
        for tab in props.get("tabs") or []:
            fid = (tab.get("data") or {}).get("file_id")
            if fid:
                ids.append(fid)
        with self.files_lock:
            for fid in ids:
                self.canvas_ids.setdefault(fid, (t, c["id"]))

    def fetch_canvases(self):
        missing = [(fid, t, cid) for fid, (t, cid) in self.canvas_ids.items() if fid not in self.files]
        for fid, t, cid in missing:
            try:
                f = t.client.call("files.info", file=fid).get("file")
                if f:
                    self.add_file(f, t.label, [cid])
            except SlackError as e:
                self.log.error(f"canvas {fid}", e)
        if self.canvas_ids:
            self.log(f"canvases: {len(self.canvas_ids)} referenced, {len(missing)} fetched via files.info")

    def fetch_bots(self):
        t = self.first_with("users:read")
        if not t or not self.bot_ids:
            return
        p = self.out / "bots.json"
        known = read_json(p, {})
        for b in sorted(self.bot_ids - set(known)):
            try:
                known[b] = t.client.call("bots.info", bot=b).get("bot")
            except SlackError as e:
                known[b] = {"id": b, "error": str(e)}
        write_json(p, known)

    # -- final writes ------------------------------------------------------------
    def write_lists(self):
        lists, bookmarks = defaultdict(list), {}
        for cid, c in self.convs.items():
            rec = self.conv_done_rec(cid) or (self.jobs[cid].result if cid in self.jobs else None) or \
                {"status": "not_attempted"}
            entry = dict(rec.get("conversation") or c)
            entry["members"] = rec.get("members") or []
            entry["_export"] = {k: v for k, v in rec.items()
                                if k not in ("members", "bookmarks", "conversation")}
            lists[self.ctype(c)].append(entry)
            if rec.get("bookmarks"):
                bookmarks[cid] = rec["bookmarks"]
        for ty, fn in LIST_FILE.items():
            write_json(self.out / fn, sorted(lists.get(ty, []), key=lambda e: e.get("name") or e["id"]))
        write_json(self.out / "bookmarks.json", bookmarks)
        return lists

    def write_files_index(self):
        index = []
        for fid, e in self.files.items():
            r = dict(e["rec"])
            r["channels"] = sorted(e["channels"])
            r["token"] = e["token"]
            r.update({k: v for k, v in (self.downloads.get(fid) or {"status": "not_downloaded"}).items()
                      if k != "id"})
            index.append(r)
        index.sort(key=lambda r: (r.get("created") or 0, r["id"]))
        write_json(self.out / "files.json", index)
        return Counter(r["status"].split(":")[0] for r in index)

    # -- progress ------------------------------------------------------------------
    def write_progress(self, phase):
        """progress.json: what the UI polls. Counters are for this run; *_total fields
        include work finished by earlier runs of the same export."""
        c = self.counters
        rl = {n: {"rate_per_min": round(b.rate * 60, 1), "rate_limited": b.stats["rate_limited"],
                  "paused": b.blocked_until > time.monotonic()}
              for n, b in self.limits.buckets.items()}
        write_json(self.out / "progress.json", {
            "phase": phase, "pid": os.getpid(), "updated_utc": datetime.now(timezone.utc).isoformat(),
            "team": self.tokens[0].auth.get("team"),
            "conversations_total": len(self.convs), "conversations_done": c["conversations_done"],
            "conversations_failed": c["conversations_failed"],
            "conversations_unreadable": c["conversations_unreadable"],
            "messages_this_run": c["messages"], "replies_this_run": c["replies"],
            "threads_queued": c["threads_queued"], "threads_done": c["threads_done"],
            "files_known": len(self.files),
            "files_done": len(self.downloads),
            "file_bytes_this_run": c["file_bytes"],
            "rate_limits": rl, "rate_limited_total": sum(v["rate_limited"] for v in rl.values()),
        })

    def monitor(self, total):
        ticks = 0
        while not STOP.wait(5):
            ticks += 1
            if getattr(self, "_finished", False):
                return
            self.write_progress("exporting")
            if ticks % 6:
                continue
            c = self.counters
            waits = sum(b.stats["rate_limited"] for b in self.limits.buckets.values())
            self.log(f"progress: conversations {c['conversations_done']}/{total} done "
                     f"({c['conversations_failed']} failed, {c['conversations_unreadable']} unreadable), "
                     f"messages {c['messages']}, threads {c['threads_done']}/{c['threads_queued']}, "
                     f"files {sum(v for k, v in c.items() if k.startswith('files_'))}/{len(self.files)} "
                     f"({c['file_bytes'] / 1e6:.0f} MB), 429s {waits}")

    # -- run -------------------------------------------------------------------------
    def run(self):
        started = datetime.now(timezone.utc).isoformat()
        self.authenticate()
        self.discover()
        self.load_file_index()
        convs = sorted(self.convs.values(),
                       key=lambda c: (list(LIST_FILE).index(self.ctype(c)), c.get("name") or c["id"]))
        done = {c["id"] for c in convs if self.conv_done_rec(c["id"])}
        for p in self.work.iterdir():            # leftovers of conversations finished earlier
            if p.name in done:
                shutil.rmtree(p, ignore_errors=True)
        todo = [c for c in convs if c["id"] not in done]
        self.log(f"conversations: {len(convs)} seen, {len(done)} already exported, {len(todo)} to do")
        self.counters["conversations_done"] = len(done)
        self.write_progress("exporting")

        self.hist_pool = ThreadPoolExecutor(HISTORY_WORKERS, thread_name_prefix="hist")
        self.rep_pool = ThreadPoolExecutor(REPLIES_WORKERS, thread_name_prefix="replies")
        self.misc_pool = ThreadPoolExecutor(MISC_WORKERS, thread_name_prefix="misc")
        self.dl_pool = ThreadPoolExecutor(DOWNLOAD_WORKERS, thread_name_prefix="dl")
        threading.Thread(target=self.monitor, args=(len(convs),), daemon=True).start()
        try:
            self.queue_known_files()
            misc = self.workspace_tasks()
            for c in todo:
                job = self.jobs[c["id"]] = ConvJob(c)
                self.hist_pool.submit(self.run_history, job)
            for job in self.jobs.values():
                while not job.done.wait(1):
                    pass
            self.fetch_canvases()
            self.fetch_bots()
            wait(misc)
            while True:              # downloads can queue more downloads' worth of refs; drain
                pending = [f for f in self.dl_futures if not f.done()]
                if not pending:
                    break
                wait(pending)
        except KeyboardInterrupt:
            STOP.set()
            self.log("interrupted: stopping workers; run the same command again to resume")
            try:
                self.write_progress("stopped")
            except Exception:
                pass
            for p in (self.hist_pool, self.rep_pool, self.misc_pool, self.dl_pool):
                p.shutdown(wait=False, cancel_futures=True)
            raise
        for p in (self.hist_pool, self.rep_pool, self.misc_pool, self.dl_pool):
            p.shutdown(wait=True)
        self._finished = True
        self.write_lists()
        file_counts = self.write_files_index()
        try:
            self.work.rmdir()
        except OSError:
            pass
        self.summary(started, convs, file_counts)
        self.write_progress("finished")

    def summary(self, started, convs, file_counts):
        recs = {c["id"]: (self.conv_done_rec(c["id"]) or (self.jobs[c["id"]].result if c["id"] in self.jobs
                          else None) or {"status": "not_attempted"}) for c in convs}
        ok = [r for r in recs.values() if r.get("status") == "ok"]
        by_type = defaultdict(Counter)
        for c in convs:
            st = recs[c["id"]].get("status", "")
            by_type[self.ctype(c)]["ok" if st == "ok" else st.split(":")[0]] += 1
        have = {t.auth.get("user_id") for t in self.tokens if t.kind == "user"}
        humans = [u for u in self.users.values()
                  if not u.get("is_bot") and not u.get("deleted") and u["id"] != "USLACKBOT"]
        s = {
            "team": self.tokens[0].auth.get("team"), "team_id": self.tokens[0].auth.get("team_id"),
            "started_utc": started, "finished_utc": datetime.now(timezone.utc).isoformat(),
            "tokens": [t.public() for t in self.tokens],
            "conversations": len(convs), "coverage_by_type": {k: dict(v) for k, v in by_type.items()},
            "messages": sum(r.get("messages", 0) for r in ok),
            "thread_replies": sum(r.get("thread_replies", 0) for r in ok),
            "users": len(self.users), "files": dict(file_counts),
            "dm_coverage": {
                "active_humans": len(humans),
                "with_user_token": sum(1 for u in humans if u["id"] in have),
                "without_user_token": sorted(u["id"] for u in humans if u["id"] not in have),
                "note": "DMs and group DMs are only exported for people whose own user token was "
                        "supplied; on Pro nobody can read anyone else's.",
            },
            "not_exported": [{"conversation": c["id"], "name": c.get("name"), "type": self.ctype(c),
                              "reason": recs[c["id"]].get("status")}
                             for c in convs if recs[c["id"]].get("status") != "ok"],
            "rate_limits": self.limits.report(),
            "api_calls": {t.label: dict(t.client.stats) for t in self.tokens},
        }
        write_json(self.out / "summary.json", s)
        self.log(f"finished: {len(ok)}/{len(convs)} conversations, {s['messages']} messages, "
                 f"files {dict(file_counts)}, {len(s['not_exported'])} not exported (summary.json)")
        if s["not_exported"]:
            self.log("conversations that failed are retried by running the same command again")


# ── --check ──────────────────────────────────────────────────────────────────

def check(exp: Exporter):
    exp.authenticate()
    want = [s for pair in CONV_SCOPES.values() for s in pair] + OTHER_SCOPES
    for t in exp.tokens:
        need = want + (USER_ONLY_SCOPES if t.kind == "user" else [])
        missing = [s for s in need if not t.has(s)
                   and not (t.kind == "bot" and s.split(":")[0] in ("im", "mpim"))]
        print(f"\n[{t.label}] {t.kind} token, user {t.auth.get('user')} ({t.auth.get('user_id')})")
        print(f"  missing recommended scopes: {', '.join(missing) or 'none'}")
        if t.kind == "bot":
            print("  bot tokens read only channels the app is in; DMs need user tokens")
    exp.discover()
    tally = defaultdict(Counter)
    for cid, c in exp.convs.items():
        tally[exp.ctype(c)]["readable" if exp.readers.get(cid) else "not readable"] += 1
    print("\nConversations visible to the tokens:")
    for ty in LIST_FILE:
        if tally.get(ty):
            print(f"  {ty:16s} " + ", ".join(f"{v} {k}" for k, v in tally[ty].items()))
    t = exp.first_with("users:read")
    if t:
        humans = [u for u in t.client.paged("users.list", "members", limit=200)
                  if not u.get("is_bot") and not u.get("deleted") and u["id"] != "USLACKBOT"]
        have = {x.auth.get("user_id") for x in exp.tokens if x.kind == "user"}
        print(f"\nDMs: {sum(1 for u in humans if u['id'] in have)} of {len(humans)} active members "
              "have supplied a user token; only their DMs and group DMs can be exported.")
    print("Private channels that no token-holder is in are invisible and cannot be exported.")


# ── main ─────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0],
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true", help="report scopes and coverage, export nothing")
    ap.add_argument("--tokens-file", help="one token per line (label<TAB>token or label=token allowed)")
    ap.add_argument("--out", help="output dir (default outputs/slack-full-export/<team-domain>)")
    ap.add_argument("--refresh", action="store_true",
                    help="forget earlier progress and export everything again")
    a = ap.parse_args()

    raw = load_tokens(a.tokens_file)
    limits = Limits()
    try:
        probe = Client(raw[0][1], print, "probe", limits).call("auth.test")
    except SlackError as e:
        fatal(f"[{raw[0][0] or 'T1'}] token rejected ({e.code}); remove it or replace it, then re-run")
    domain = urllib.parse.urlparse(probe.get("url", "")).hostname or probe.get("team_id", "workspace")
    out = Path(a.out).resolve() if a.out else outputs_for(COMPONENT, safe_name(domain.split(".")[0]))
    out.mkdir(parents=True, exist_ok=True)
    os.chmod(out, 0o700)
    log = Log(out)
    tokens = [Token(label or f"T{i}", tok, log, limits) for i, (label, tok) in enumerate(raw, 1)]
    del raw
    exp = Exporter(a, log, out, tokens, limits)
    if a.check:
        check(exp)
        return
    log(f"output: {out}")

    def on_term(signum, frame):   # docker stop / kill / EC2 shutdown: stop cleanly, like Ctrl-C
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, on_term)
    if signal.getsignal(signal.SIGINT) is signal.SIG_IGN:   # started in the background by a shell
        signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        exp.run()
    except KeyboardInterrupt:
        sys.exit(EXIT_STOPPED)


if __name__ == "__main__":
    main()
