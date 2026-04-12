#!/bin/bash
set -euo pipefail

REMOTE="oliver@push8030.com"
REMOTE_BIN="/opt/webnotify/webnotify"
SERVICE="webnotify"

echo "Building..."
GOOS=linux GOARCH=amd64 go build -o webnotify-deploy .

echo "Uploading..."
scp webnotify-deploy "$REMOTE:/tmp/webnotify-new"
rm webnotify-deploy

echo "Installing and restarting..."
ssh "$REMOTE" "sudo install -o webnotify -g webnotify -m 755 /tmp/webnotify-new $REMOTE_BIN && rm /tmp/webnotify-new && sudo systemctl restart $SERVICE"

echo "Checking status..."
ssh "$REMOTE" "sudo systemctl is-active $SERVICE"

echo "Done."
