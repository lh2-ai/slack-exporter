#!/usr/bin/env bash
# Install the UI as a systemd service on an EC2 box (Amazon Linux 2023 or Ubuntu), so it
# starts on boot and restarts if it crashes. Run from the copied slack-full-export folder:
#   sudo ./ec2/install-service.sh [DATA_DIR]        (default DATA_DIR: /var/lib/slack-full-export)
# Then open it through a tunnel from your machine (see README).
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run with sudo" >&2; exit 1; }
APP_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DATA_DIR="${1:-/var/lib/slack-full-export}"
RUN_USER="${SUDO_USER:-ec2-user}"
PY="$(command -v python3.12 || command -v python3.11 || command -v python3)"
"$PY" -c 'import sys; sys.exit(sys.version_info < (3, 9))' || { echo "needs python 3.9+" >&2; exit 1; }
mkdir -p "$DATA_DIR"; chown "$RUN_USER" "$DATA_DIR"; chmod 700 "$DATA_DIR"
cat > /etc/systemd/system/slack-full-export.service <<UNIT
[Unit]
Description=Slack full export UI
After=network-online.target
Wants=network-online.target

[Service]
User=$RUN_USER
WorkingDirectory=$APP_DIR
Environment=DATA_DIR=$DATA_DIR
Environment=PORT=8781
Environment=BIND=127.0.0.1
ExecStart=$PY $APP_DIR/app.py
Restart=always
RestartSec=5
# SIGTERM to the UI stops running exports cleanly (they checkpoint); exports with saved
# tokens resume when the service comes back.
KillMode=mixed
KillSignal=SIGTERM
TimeoutStopSec=90

[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now slack-full-export
sleep 2
systemctl --no-pager --lines=5 status slack-full-export || true
echo
echo "Running. Data: $DATA_DIR. From your machine:"
echo "  ssh -N -L 8781:127.0.0.1:8781 $RUN_USER@<instance-public-dns>"
echo "then open http://localhost:8781"
