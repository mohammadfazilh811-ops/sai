#!/usr/bin/env bash
# Blissful Abodes Hotel Booking - Amazon EC2 Deployment Script (Amazon Linux 2023)
# Run on an EC2 instance with an attached IAM Instance Profile granting iam_policy.json.
set -euo pipefail

APP_DIR="/opt/blissful-abodes"
AWS_REGION="${AWS_REGION:-us-east-1}"
SNS_TOPIC_ARN="${SNS_TOPIC_ARN:-}"
PORT="${PORT:-5000}"

echo "==> Installing system dependencies..."
sudo dnf update -y
sudo dnf install -y python3 python3-pip git

echo "==> Preparing application directory at ${APP_DIR}..."
sudo mkdir -p "${APP_DIR}"
sudo chown -R "$USER":"$USER" "${APP_DIR}"
cp -r ./* "${APP_DIR}/"
cd "${APP_DIR}"

echo "==> Creating Python virtual environment and installing packages..."
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

SECRET_VAL="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
cat > "${APP_DIR}/.env" <<EOF
APP_MODE=aws
AWS_REGION=${AWS_REGION}
ROOMS_TABLE=${ROOMS_TABLE:-BlissfulRooms}
BOOKINGS_TABLE=${BOOKINGS_TABLE:-BlissfulBookings}
USERS_TABLE=${USERS_TABLE:-BlissfulUsers}
NOTIFICATIONS_TABLE=${NOTIFICATIONS_TABLE:-BlissfulNotifications}
SNS_TOPIC_ARN=${SNS_TOPIC_ARN}
SECRET_KEY=${SECRET_VAL}
PORT=${PORT}
FLASK_DEBUG=0
SESSION_COOKIE_SECURE=0
EOF
chmod 600 "${APP_DIR}/.env"

echo "==> Creating systemd service blissful-abodes.service..."
sudo tee /etc/systemd/system/blissful-abodes.service > /dev/null <<EOF
[Unit]
Description=Blissful Abodes Hotel Booking (Flask + Gunicorn)
After=network-online.target
Wants=network-online.target

[Service]
User=${USER}
WorkingDirectory=${APP_DIR}
EnvironmentFile=${APP_DIR}/.env
ExecStart=${APP_DIR}/.venv/bin/gunicorn --workers 3 --bind 0.0.0.0:${PORT} --timeout 60 app:app
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now blissful-abodes
sudo systemctl status blissful-abodes --no-pager

echo "==> Deployment complete! Ensure Security Group allows inbound TCP ${PORT} (or 80/443 behind Nginx)."
