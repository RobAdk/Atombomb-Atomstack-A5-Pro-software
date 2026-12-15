#!/usr/bin/env bash
# Launch the Atomstack A5 Pro controller and open it in your browser.
DIR="$(cd "$(dirname "$0")" && pwd)"
if [ -x "$DIR/bin/python" ]; then
    PY="$DIR/bin/python"
else
    echo "No virtualenv found — run ./install.sh first." >&2
    exit 1
fi
"$PY" "$DIR/app.py" "$@" &
SRV=$!
sleep 1
xdg-open http://127.0.0.1:8765 >/dev/null 2>&1 || true
wait $SRV