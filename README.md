# slack-exporter

Exports a whole Slack workspace on the Free or Pro plan: every channel, private channel, DM,
group DM, thread reply, file, canvas, plus users, profiles, user groups, emoji, bookmarks and
(with an admin token) access logs. Output uses Slack's own export layout. Use it from a web UI
or the command line. Standard library only: Python 3.9+, nothing to install.

Slack's built-in export on Pro covers public channels only. This tool reads everything through
the Web API instead. There are no filters: no date range, no channel picker, no type switches.
Every run takes everything the tokens can reach.

## Quick start

```bash
git clone https://github.com/lh2-ai/slack-exporter.git
cd slack-exporter
./run.sh                                  # then open http://127.0.0.1:8781
```

You need a Slack app and a user token first; see the setup steps below.

## Files

| File | What it is |
|---|---|
| `slack_full_export.py` | the exporter (command line; the UI runs it as a subprocess) |
| `app.py`, `index.html` | the web UI: tokens, start, stop, resume, progress, zip download |
| `run.sh` | starts the UI with the first Python 3.9+ it finds |
| `Dockerfile`, `docker-compose.yml` | the same UI in a container (non-root, loopback-only port) |
| `ec2/install-service.sh` | installs the UI as a systemd service on a Linux box |

## What the tokens can reach

| Token | Reaches |
|---|---|
| user `xoxp-` | every public channel; the private channels, DMs and group DMs **this person** is in; their reminders and saved items |
| bot `xoxb-` | only the channels the app was added to |

Nobody can read another person's DMs on Pro. To export every DM, every member authorizes the
app once and you paste all their tokens. Each conversation is exported once, whichever token
sees it.

**Slack app setup** (api.slack.com → Create app → From scratch, in your workspace):

1. **OAuth & Permissions → User Token Scopes**:
   `channels:read channels:history groups:read groups:history im:read im:history mpim:read mpim:history users:read users:read.email users.profile:read usergroups:read team:read files:read bookmarks:read emoji:read reminders:read stars:read`
   (add `admin` for a workspace admin's token, to include access and integration logs).
2. Install to workspace; copy the **User OAuth Token** (`xoxp-…`). The token must start with
   lowercase `xoxp-`. If a notes app or phone capitalized it to `Xoxp-`, Slack answers
   `invalid_auth`; change the first letter back. Slack also adds the `identify` scope by itself;
   that is expected.
3. Leave the app **internal: do not distribute it**. Since 2025 Slack throttles message reads
   for distributed non-Marketplace apps to about one request a minute.
4. Other members' tokens (only needed for their DMs): Slack hands a user their token at the end
   of an OAuth sign-in, and this tool does not run that sign-in flow. The likely manual route is
   to add the member as an app **Collaborator**; they open the app's settings, install it for
   themselves and copy *their* User OAuth Token. This route has not been tried yet. Check it with
   one person before planning around it.

## Run it locally

```bash
./run.sh                                  # http://127.0.0.1:8781
docker compose up -d --build              # same, in Docker (data: ./data, or DATA_DIR_HOST)
```

Paste the tokens and press **Check tokens** for a coverage report, then **Start export**.

## Stop, fail, resume

- **Stop** stops the export cleanly. **Resume** continues where it stopped: finished conversations
  are skipped, a conversation stopped partway continues from its last saved page and the threads it
  had not reached, and downloaded files are not fetched again. A file download that was cut off
  continues from the bytes already on disk.
- A run that **crashes** or loses the network retries by itself with growing delays (30 s up to
  15 min, 8 times). A **rejected token** is not retried: replace it and press Resume.
- If the **server or machine restarts**, jobs that were running resume by themselves when
  "Keep the tokens on this server" was ticked. Otherwise they show *Interrupted*; paste the tokens
  and press Resume.
- **Finished, with gaps** means some conversations could not be read (the reasons are listed).
  *Retry what was missed* runs again and only re-tries those.

## Run it on EC2

The export is network-bound, not CPU-bound: a **t3.small** is plenty. The disk is the size of
the workspace's files plus a little JSON (Slack admin → *Analytics* shows the file storage used).
Give the EBS volume about 1.5× that.

1. Launch Amazon Linux 2023 or Ubuntu. Security group: **no inbound port except SSH** (or none at
   all with SSM). The UI is never exposed publicly.
2. Get the code onto the box (Amazon Linux: `sudo dnf install -y git` first):
   ```bash
   git clone https://github.com/lh2-ai/slack-exporter.git
   ```
3. On the box, install it as a service (starts on boot, restarts on crash):
   ```bash
   cd slack-exporter && sudo ./ec2/install-service.sh /data/slack-export
   ```
   Docker works too: `DATA_DIR_HOST=/data/slack-export docker compose up -d --build`.
4. From your machine, open a tunnel and use the UI at http://localhost:8781:
   ```bash
   ssh -N -L 8781:127.0.0.1:8781 ec2-user@<host>
   ```
   Or, without SSH, use SSM:
   ```bash
   aws ssm start-session --target <instance-id> --document-name AWS-StartPortForwardingSession --parameters portNumber=8781,localPortNumber=8781
   ```
   The export keeps running when you close the tunnel or your laptop.
5. Getting the data off the box: **Download zip** streams the zip through the tunnel. For large
   exports, copy the job folder to S3 from the box instead (needs an instance role with S3 write):
   ```bash
   aws s3 sync /data/slack-export/jobs/<job-id>/export/ s3://<bucket>/<prefix>/ --exclude "_work/*" --exclude "_index/*"
   ```

Do not bind the UI to a public address. If you must, set `UI_PASSWORD` (the server refuses a
non-local `BIND` without it) and put it behind HTTPS.

## Command line

```bash
python3 slack_full_export.py --check      # tokens from SLACK_TOKENS / SLACK_TOKEN or --tokens-file
python3 slack_full_export.py --out DIR    # run it again with the same --out to resume
```

## Output

The UI writes each job to `<DATA_DIR>/jobs/<id>/export/` (`DATA_DIR` defaults to `./data`; the
EC2 service uses the folder you passed to `install-service.sh`). Tokens are held in memory only,
unless you tick "Keep the tokens on this server", which saves them to `jobs/<id>/tokens.secret`
(mode 600). The zip download never includes them.


| Path | Contents |
|---|---|
| `users.json`, `channels.json`, `groups.json`, `dms.json`, `mpims.json` | Slack export layout |
| `<channel>/<YYYY-MM-DD>.json`, `<DM id>/<YYYY-MM-DD>.json` | raw messages with thread replies, one file per UTC day |
| `__uploads/<file id>/<name>` | files and canvases |
| `__emoji/` | custom emoji images |
| `files.json` | every file: where it was shared, download status, sha256 |
| `team.json`, `team_profile.json`, `user_profiles.json`, `usergroups.json`, `bots.json`, `emoji.json`, `bookmarks.json` | workspace data |
| `personal/<user id>/` | reminders and saved items for each token's owner |
| `access_logs.json`, `integration_logs.json`, `billable_info.json` | with the `admin` scope only |
| `summary.json` | coverage: what was exported, what was not, and why |
| `export.log`, `errors.jsonl`, `progress.json` | run logs |

Not available from the Web API on Pro: other people's DMs, private channels no token holder is
in, edit history and deleted messages, huddle recordings, Workflow Builder definitions, Slack
Lists item data.

## Rate limits

Slack limits each API method per app per workspace, and every token of the same app shares
that budget. The exporter keeps one adaptive limiter per method, shared by all tokens. Methods
run in parallel, each at its own limit. On a 429 the whole method pauses for `Retry-After` and
slows down by 30%, then speeds up again after a run of successes. Message history (999 per call)
is fast. Threads cost one call each at about 50 a minute, so a workspace with many threads
spends most of its time there.
