#!/usr/bin/env bash
# Install the Atomstack A5 Pro controller on this machine.
#
#   ./install.sh            set up the Python virtualenv + dependencies
#   ./install.sh --service  additionally install a systemd user service
#                           that starts the controller on login
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

# ---- 1. find Python 3 ------------------------------------------------------
PY=""
for c in python3 python3.13 python3.12 python3.11 python3.10 python3.9; do
    if command -v "$c" >/dev/null 2>&1; then PY="$c"; break; fi
done
if [ -z "$PY" ]; then
    echo "error: Python 3 not found. Install it first, e.g.:" >&2
    echo "  Debian/Ubuntu: sudo apt install python3 python3-venv" >&2
    echo "  Fedora:        sudo dnf install python3" >&2
    echo "  Arch:          sudo pacman -S python" >&2
    exit 1
fi
echo "Using $($PY --version)"

# ---- 2. virtualenv + dependencies -----------------------------------------
if [ ! -x "$DIR/bin/python" ]; then
    "$PY" -m venv "$DIR"
    echo "Created virtualenv in $DIR/bin"
else
    echo "Virtualenv already present, reusing."
fi
"$DIR/bin/python" -m pip install --quiet --upgrade pip
"$DIR/bin/python" -m pip install --quiet -r "$DIR/requirements.txt"
echo "Installed dependencies: $(cat "$DIR/requirements.txt")"

# ---- 3. serial port permission hint ---------------------------------------
if command -v groups >/dev/null 2>&1; then
    if ! groups | grep -qE '\b(dialout|uucp)\b'; then
        echo
        echo "note: you may not have serial port permission yet."
        echo "      If the laser port is not detected, run:"
        echo "        sudo usermod -aG dialout,uucp $USER"
        echo "      then log out and back in."
    fi
fi

# ---- 4. optional systemd user service -------------------------------------
if [ "${1:-}" = "--service" ]; then
    mkdir -p "$HOME/.config/systemd/user"
    sed "s|__DIR__|$DIR|g" "$DIR/atomstack-control.service.template" \
        > "$HOME/.config/systemd/user/atomstack-control.service"
    systemctl --user daemon-reload
    systemctl --user enable --now atomstack-control.service
    echo
    echo "Installed systemd user service 'atomstack-control'."
    echo "  status:  systemctl --user status atomstack-control"
    echo "  logs:    journalctl --user -u atomstack-control -f"
    echo "  remove:  systemctl --user disable --now atomstack-control &&"
    echo "           rm ~/.config/systemd/user/atomstack-control.service"
fi

# ---- done ------------------------------------------------------------------
cat <<EOF

Install complete. Start the controller with:

    $DIR/run.sh

Then open http://127.0.0.1:8765 in your browser.
EOF