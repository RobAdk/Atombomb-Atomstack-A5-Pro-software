#!/usr/bin/env python3
"""
Atomstack A5 Pro (GRBL) simple controller.

Runs a tiny web server; open http://127.0.0.1:8765 in your browser.
Dependencies (installed in ./atomstack-control venv): pyserial, and
Pillow (image etching feature only).

Usage:
    ./atomstack-control/bin/python app.py [--port 8765]
"""
import argparse
import glob
import io
import json
import math
import os
import re
import sys
import threading
import time
from xml.etree import ElementTree as _ET
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

import serial
from serial.tools import list_ports

DEFAULT_BAUD = 115200
SERIAL_LOCK = "/tmp/atomstack-serial.lock"

STATUS_RE = re.compile(
    r"<(?P<state>[^|]*)(?:\|MPos:(?P<mpos>[^|]*))?(?:\|WPos:(?P<wpos>[^|]*))?"
    r"(?:\|WCO:(?P<wco>[^|]*))?(?:\|FS:(?P<fs>[^|]*))?(?:\|Ov:(?P<ov>[^|]*))?"
)


class Grbl:
    """Thread-safe GRBL controller owning the serial port."""

    def __init__(self):
        self.ser = None
        self.lock = threading.Lock()
        self.job_thread = None
        self.job_lines = []
        self.job_index = 0
        self.job_cancel = threading.Event()
        self.job_pause = threading.Event()
        self.job_running = False

        # Freshest <...> realtime report seen on the wire (the job thread
        # sees the ones the status poller races the job thread for).
        self.last_rt = ""
        self.last_rt_at = 0.0
        self.last_error = ""
        self.last_port = None    # port of last successful connect, for auto-reconnect
        self.work_origin = None  # machine coords of work (0,0); set by /api/zero
        self.board_origin = None  # machine coords of board home (front-left)
        self.piece_offset = None  # [dx,dy] board->piece shift; None = no offset

    # ---------- connection ----------
    def _claim_serial(self):
        """Only one app instance may own the laser's serial port. A second
        instance opening the same tty steals bytes from the streamer and
        times out the running job — refuse instead."""
        try:
            with open(SERIAL_LOCK) as f:
                pid = int(f.read().strip() or 0)
            if pid and pid != os.getpid():
                os.kill(pid, 0)      # holder alive -> do not steal the port
                raise RuntimeError(
                    "serial port held by another atomstack instance "
                    "(pid %d)" % pid)
        except RuntimeError:
            raise
        except (OSError, ValueError):
            pass
        try:
            with open(SERIAL_LOCK, "w") as f:
                f.write(str(os.getpid()))
        except OSError:
            pass

    def connect(self, port, baud=DEFAULT_BAUD):
        with self.lock:
            self._claim_serial()
            if self.ser:
                try:
                    self.ser.close()
                except Exception:
                    pass
            self.ser = serial.Serial(port, baud, timeout=1)
            time.sleep(2.0)            # GRBL resets on open
            self.ser.reset_input_buffer()
            self.send_raw("\x18")      # soft reset: drop a job stuck in HOLD
            time.sleep(0.3)
            self.ser.reset_input_buffer()
            self.send_raw("$X\r\n")    # clear alarm state if homing enabled
            time.sleep(0.3)
            self.ser.reset_input_buffer()
            self.last_port = port
        return port

    def disconnect(self):
        with self.lock:
            if self.ser:
                try:
                    self.ser.close()
                except Exception:
                    pass
                self.ser = None
            try:
                with open(SERIAL_LOCK) as f:
                    if int(f.read().strip() or 0) == os.getpid():
                        os.remove(SERIAL_LOCK)
            except (OSError, ValueError):
                pass

    @property
    def connected(self):
        return self.ser is not None and self.ser.is_open

    def _port_is_grbl(self, port):
        """True if a GRBL board actually answers on this port.

        Machines can expose other serial devices (temperature
        controllers, bluetooth adapters); opening one of those
        "succeeds" but never replies, so existence is not enough.
        """
        try:
            ser = serial.Serial(port, DEFAULT_BAUD, timeout=0.5)
        except Exception:
            return False
        try:
            time.sleep(0.4)
            ser.reset_input_buffer()
            ser.write(b"?\n")
            ser.flush()
            time.sleep(0.4)
            return b"<" in ser.read(512)
        except Exception:
            return False
        finally:
            try:
                ser.close()
            except Exception:
                pass

    def try_reconnect(self):
        """Re-open the laser's port after a serial glitch or a reboot.

        Tries the last known port first, then the usual candidates, and
        keeps only the first one that answers like a GRBL board. Never
        reconnects while a job is streaming. Returns True on success.
        """
        if self.connected or self.job_running:
            return False
        cands = []
        if self.last_port:
            cands.append(self.last_port)
        # The board can re-enumerate under a different number after an
        # unplug or a power cycle, so probe every serial device, not
        # just the usual ttyUSB0/ttyACM0.
        for pat in ("/dev/ttyUSB*", "/dev/ttyACM*"):
            for cand in sorted(glob.glob(pat)):
                if cand not in cands:
                    cands.append(cand)
        for port in cands:
            if not os.path.exists(port):
                continue
            if not self._port_is_grbl(port):
                continue
            try:
                self.connect(port)
                return True
            except Exception:
                continue
        return False

    def dump_settings(self):
        """Read all board settings via $$ into a {"$n": "v"} dict."""
        out = self.command("$$") or ""
        settings = {}
        for line in out.splitlines():
            line = line.strip()
            if not line.startswith("$"):
                continue
            m = re.match(r"\$(\d+)=(.+)", line)
            if m:
                settings["$" + m.group(1)] = m.group(2).strip()
        return settings

    # ---------- low level ----------
    def _read_until(self, markers, timeout):
        """Read lines until one contains a marker ('ok', 'error', ...)."""
        buf = b""
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                # Read whatever has already arrived instead of asking for
                # a fixed 256 bytes: with a short 'ok' reply, read(256)
                # would block for the whole port timeout on every line.
                chunk = self.ser.read(self.ser.in_waiting or 1)
            except Exception:
                return "disconnected"
            if chunk:
                buf += chunk
                text = buf.decode("ascii", "replace")
                # Remember the freshest realtime report we pass by so the
                # status UI can show Run/MPos while a job owns the port.
                hits = re.findall(r"<[^>]*>", text)
                if hits:
                    self.last_rt = hits[-1]
                    self.last_rt_at = time.time()
                for m in markers:
                    if m in text:
                        return text.strip()
        return None  # timeout

    def send_raw(self, data):
        self.ser.write(data.encode() if isinstance(data, str) else data)
        self.ser.flush()

    def command(self, gcode, timeout=10):
        """Send one command and wait for ok/error."""
        with self.lock:
            if not self.connected:
                raise RuntimeError("not connected")
            self.send_raw(gcode.strip() + "\n")
            resp = self._read_until(("ok", "error"), timeout)
            if resp is None:
                raise RuntimeError("timeout waiting for response")
            return resp

    def status(self):
        with self.lock:
            if not self.connected:
                return None
            if self.job_running and time.time() - self.last_rt_at < 2.0:
                # The job thread's reads swallow the board's realtime
                # reports while it streams; serve the freshest one we
                # captured instead of racing the job thread for the port.
                data = self.last_rt
            else:
                # While a job is streaming, do NOT reset the input buffer:
                # it would eat the job's pending 'ok' replies and stall
                # the job thread. Leftover 'ok' bytes are harmless here.
                if not self.job_running:
                    self.ser.reset_input_buffer()
                self.send_raw("?\n")
                time.sleep(0.12)
                try:
                    # Read whatever is available instead of blocking for a
                    # full 256-byte window (which would stall the job
                    # thread for up to a second per UI poll).
                    data = b""
                    deadline = time.time() + 0.3
                    while time.time() < deadline:
                        chunk = self.ser.read(self.ser.in_waiting or 1)
                        if chunk:
                            data += chunk
                            if b">" in data:
                                break
                except Exception:
                    return None
                data = data.decode("ascii", "replace")
        return self._parse_status(data)

    def _parse_status(self, data):
        m = STATUS_RE.search(data)
        if not m:
            return {"raw": data.strip()}
        d = m.groupdict()
        out = {"state": d["state"] or "", "raw": data.strip()}
        for key in ("mpos", "wpos"):
            if d[key]:
                try:
                    out[key] = [float(v) for v in d[key].split(",")]
                except ValueError:
                    pass
        # This firmware reports WCO instead of WPos, and only intermittently.
        # Preferred: work position from the origin we recorded when zeroing.
        # Fallback: WPos = MPos - WCO (verified empirically on this machine).
        if "wpos" not in out and "mpos" in out:
            if self.work_origin is not None:
                out["wpos"] = [m - o for m, o in zip(out["mpos"], self.work_origin)]
            elif d["wco"]:
                try:
                    wco = [float(v) for v in d["wco"].split(",")]
                    out["wpos"] = [m - w for m, w in zip(out["mpos"], wco)]
                except ValueError:
                    pass
        if d["fs"]:
            try:
                parts = d["fs"].split(",")
                out["feed"] = int(float(parts[0]))
                out["spindle"] = int(float(parts[1])) if len(parts) > 1 else 0
            except ValueError:
                pass
        if d["ov"]:
            try:
                parts = d["ov"].split(",")
                out["feed_ovr"] = int(float(parts[0]))
                out["spindle_ovr"] = int(float(parts[1])) if len(parts) > 1 else 100
            except (ValueError, IndexError):
                pass
        return out

    def wait_idle(self, timeout=120):
        """Poll status until the machine reports Idle/Alarm (or timeout)."""
        end = time.time() + timeout
        while time.time() < end:
            st = self.status()
            if st and st.get("state") in ("Idle", "Alarm"):
                return st
            time.sleep(0.25)
        return self.status()

    # ---------- real-time controls ----------
    def feed_hold(self):
        with self.lock:
            self.send_raw("!")

    def resume(self):
        with self.lock:
            self.send_raw("~")

    def soft_reset(self):
        with self.lock:
            if self.connected:
                self.send_raw("\x18")
                time.sleep(0.3)
                try:
                    self.ser.reset_input_buffer()
                except Exception:
                    pass

    def unlock(self):
        return self.command("$X", timeout=5)

    # ---------- job ----------
    def start_job(self, gcode_text):
        if self.job_running:
            raise RuntimeError("a job is already running")
        lines = []
        for raw in gcode_text.splitlines():
            line = raw.split(";", 1)[0].strip()
            if line:
                lines.append(line)
        if not lines:
            raise RuntimeError("no g-code found in file")
        self.job_lines = lines
        self.job_index = 0
        self.job_cancel.clear()
        self.job_pause.clear()
        self.job_running = True
        self.job_thread = threading.Thread(target=self._run_job, daemon=True)
        self.job_thread.start()

    def _run_job(self):
        errors = []
        try:
            while self.job_index < len(self.job_lines):
                if self.job_cancel.is_set():
                    break
                while self.job_pause.is_set() and not self.job_cancel.is_set():
                    time.sleep(0.2)
                line = self.job_lines[self.job_index]
                with self.lock:
                    self.send_raw(line + "\n")
                    resp = self._read_until(("ok", "error"), timeout=120)
                if resp is None:
                    errors.append(f"line {self.job_index + 1}: timeout")
                    break
                if "error" in resp.lower():
                    errors.append(f"line {self.job_index + 1}: {resp}")
                    break
                self.job_index += 1
        except Exception as e:
            errors.append(str(e))
        finally:
            self.job_running = False
            self.last_error = "; ".join(errors)

    def cancel_job(self):
        self.job_cancel.set()
        self.job_pause.clear()
        try:
            with self.lock:
                if self.connected:
                    self.send_raw("\x18")   # soft reset drops queued moves
                    time.sleep(0.3)
                    self.ser.reset_input_buffer()
        except Exception:
            pass

    def pause_job(self):
        self.job_pause.set()
        try:
            with self.lock:
                if self.connected:
                    self.send_raw("!")
        except Exception:
            pass

    def resume_job(self):
        self.job_pause.clear()
        try:
            with self.lock:
                if self.connected:
                    self.send_raw("~")
        except Exception:
            pass

    def job_progress(self):
        total = len(self.job_lines)
        return {
            "running": self.job_running,
            "paused": self.job_pause.is_set(),
            "done": self.job_index,
            "total": total,
            "line": self.job_lines[self.job_index] if self.job_running and total else "",
            "error": self.last_error if not self.job_running else "",
        }


GRBL = Grbl()

WORKSPACE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "workspace.json")


def load_workspace():
    try:
        with open(WORKSPACE_FILE) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def save_workspace(ws):
    ws["set_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
    with open(WORKSPACE_FILE, "w") as f:
        json.dump(ws, f, indent=2)
    return ws


PIECE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "piece.json")


def load_piece():
    try:
        with open(PIECE_FILE) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def save_piece(piece):
    piece["set_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
    with open(PIECE_FILE, "w") as f:
        json.dump(piece, f, indent=2)
    return piece


SETTINGS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             "settings.json")


def load_settings():
    try:
        with open(SETTINGS_FILE) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def save_settings(settings):
    settings["updated"] = time.strftime("%Y-%m-%d %H:%M:%S")
    with open(SETTINGS_FILE, "w") as f:
        json.dump(settings, f, indent=2)
    return settings


def update_settings(**fields):
    """Merge fields into settings.json (only keys given)."""
    s = load_settings()
    s.update(fields)
    return save_settings(s)


def build_grid_gcode(ws, spacing=10.0, power_pct=20.0, feed=1500.0,
                     travel_feed=3000.0, major_every=50.0, labels=True,
                     test=False, dry=False):
    """G-code etching a reference grid onto the board, in board coords.

    The grid starts at work (0,0) — the board home — so the caller must
    restore the board origin before starting the job. Minor lines are
    burned once, major lines (every major_every mm) and the border at the
    measured edges are burned twice, and major lines + numbers at twice
    the power, so they read clearly. Laser mode is on
    ($32=1) and max spindle speed is 1000, so power % maps to S = pct*10.

    Returns (gcode_text, line_count, estimated_minutes).
    """
    x_max = float(ws.get("x_max") or 0)
    y_max = float(ws.get("y_max") or 0)
    if x_max <= 0 or y_max <= 0:
        raise RuntimeError("workspace not measured yet — run Workspace setup first")
    spacing = max(1.0, min(50.0, float(spacing)))
    power_pct = max(0.0, min(100.0, float(power_pct)))
    s_val = int(round(power_pct * 10))
    feed = max(1.0, float(feed))
    travel = max(feed, float(travel_feed))
    major = float(major_every) if major_every else 0.0
    # Major lines and coordinate numbers burn at twice the power (capped at
    # S1000) so the physical grid has the same strong/weak contrast as the
    # on-screen preview — a second pass at the same power was not visible.
    s_major = min(1000, s_val * 2)

    # M4 is required on this board: S words alone do not drive the laser —
    # the spindle enable must be active (verified 2026-12-13: FS status
    # reports S=0 for bare S commands, S=<value> once M3/M4 is on).
    # Per-segment S0 still switches the laser off during G0 travels.
    out = ["G21", "G90", "M5", "M4"]
    drawn = 0.0
    travels = 0

    def is_major(v):
        return bool(major) and abs(v / major - round(v / major)) < 1e-6

    def seg(axis, fixed, a0, a1, passes, s=None):
        """One etched segment. axis 'y' = vertical line at X=fixed.

        s overrides this segment's power (major lines and numbers burn
        hotter). In dry mode the laser stays off (S0) and every segment is
        traced exactly once regardless of the requested pass count — the
        point is to verify the path, not the burn.
        """
        nonlocal drawn, travels
        length = abs(a1 - a0)
        s_cmd = 0 if dry else (s if s is not None else s_val)
        for _ in range(1 if dry else passes):
            if axis == "y":
                out.append(f"G0 X{fixed:.3f} Y{a0:.3f}")
                out.append(f"G1 Y{a1:.3f} S{s_cmd} F{feed:.0f}")
            else:
                out.append(f"G0 X{a0:.3f} Y{fixed:.3f}")
                out.append(f"G1 X{a1:.3f} S{s_cmd} F{feed:.0f}")
            out.append("S0")
            drawn += length
            travels += 1

    if test:
        # Small hatched patch near the front-left corner to judge darkness.
        tx, ty, size = 10.0, 10.0, 40.0
        seg("y", tx, ty, ty + size, 1)
        seg("y", tx + size, ty, ty + size, 1)
        seg("x", ty, tx, tx + size, 1)
        seg("x", ty + size, tx, tx + size, 1)
        v = ty + 5.0
        while v < ty + size - 1e-6:
            seg("x", v, tx, tx + size, 1)
            v += 5.0
    else:
        xs, v = [], 0.0
        while v <= x_max + 1e-6:
            xs.append(v)
            v += spacing
        ys, v = [], 0.0
        while v <= y_max + 1e-6:
            ys.append(v)
            v += spacing
        for x in xs:
            mj = is_major(x)
            seg("y", x, 0.0, y_max, 2 if mj else 1, s_major if mj else None)
        for y in ys:
            mj = is_major(y)
            seg("x", y, 0.0, x_max, 2 if mj else 1, s_major if mj else None)
        # Border at the measured edges, double-pass, marks the true limit.
        seg("y", x_max, 0.0, y_max, 2)
        seg("x", y_max, 0.0, x_max, 2)
        # Coordinate numbers etched just inside the border, at every major
        # line, so the physical grid can be read without a screen. Digits
        # are simple seven-segment strokes, double-passed at major power.
        if labels and major and not dry:
            DH, DW, GAP = 8.0, 5.0, 2.0  # digit height, width, inter-digit gap
            SEGMAP = {
                "0": "abcdef", "1": "bc", "2": "abdeg", "3": "abcdg",
                "4": "bcfg", "5": "acdfg", "6": "acdefg", "7": "abc",
                "8": "abcdefg", "9": "abcdfg",
            }
            SEGP = {  # segment -> (x0, y0, x1, y1) offsets inside the digit
                "a": (0, DH, DW, DH), "b": (DW, DH / 2, DW, DH),
                "c": (DW, 0, DW, DH / 2), "d": (0, 0, DW, 0),
                "e": (0, 0, 0, DH / 2), "f": (0, DH / 2, 0, DH),
                "g": (0, DH / 2, DW, DH / 2),
            }

            def draw_number(text, ox, oy):
                """Seven-segment number, bottom-left corner at (ox, oy)."""
                for i, ch in enumerate(text):
                    dx = ox + i * (DW + GAP)
                    for nm in SEGMAP[ch]:
                        x0, y0, x1, y1 = SEGP[nm]
                        if y0 == y1:
                            seg("x", oy + y0, dx + x0, dx + x1, 2, s_major)
                        else:
                            seg("y", dx + x0, oy + y0, oy + y1, 2, s_major)

            for x in xs:
                if is_major(x) and x > 0:
                    t = str(int(round(x)))
                    tw = len(t) * DW + (len(t) - 1) * GAP
                    ox = min(max(x - tw / 2, 2.0), x_max - tw - 2.0)
                    draw_number(t, ox, 2.0)
            for y in ys:
                if is_major(y) and y > 0:
                    t = str(int(round(y)))
                    oy = min(max(y - DH / 2, 2.0), y_max - DH - 2.0)
                    draw_number(t, 2.0, oy)

    out.append("M5")  # leave the laser cleanly off after the job
    est = drawn / feed + travels * 15.0 / travel + (0.5 if test else 3.0)
    return "\n".join(out) + "\n", len(out), est


# ---------- image -> raster etch g-code ----------

UPLOAD_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "uploads")

# Material presets for the Atomstack A5 Pro (5W diode).
# Each material carries separate per-job-type settings:
#   etch = {power %, feed mm/min, step mm}  -> image-etch inputs
#   cut  = {power %, feed mm/min, passes}   -> SVG-cut inputs (or None)
# Values compiled Oct/Nov 2026 from community charts — the bonnycreations
# .com A5 Pro tables (community-tested / verified where noted) and the
# lumenlaser.app 5W guide. The user can create custom materials in the
# UI, saved to settings.json.
SEED_MATERIALS = [
    {"name": "Wood (hard/birch)",
     "etch": {"power": 45, "feed": 2500, "step": 0.25},
     "cut": {"power": 100, "feed": 160, "passes": 2},
     "note": "etch 45%/2500 — bonny A5 Pro · cut 3mm basswood ×2 verified"},
    {"name": "Bamboo",
     "etch": {"power": 45, "feed": 2000, "step": 0.25},
     "cut": {"power": 100, "feed": 300, "passes": 4},
     "note": "etch community-tested · cut 5W-converted estimate, use air"},
    {"name": "MDF",
     "etch": {"power": 40, "feed": 2000, "step": 0.25},
     "cut": {"power": 100, "feed": 90, "passes": 2},
     "note": "dusty + smoky; test on scrap · cut estimate for 3mm, no air"},
    {"name": "Cork",
     "etch": {"power": 30, "feed": 3000, "step": 0.25},
     "cut": {"power": 100, "feed": 800, "passes": 2},
     "note": "etch verified — low power stops burning · cut ×2, no air"},
    {"name": "Leather",
     "etch": {"power": 50, "feed": 2500, "step": 0.15},
     "cut": {"power": 80, "feed": 700, "passes": 2},
     "note": "etch verified; keep ≤50% (beam can cut thin leather) · cut w/air"},
    {"name": "Canvas",
     "etch": {"power": 85, "feed": 800, "step": 0.25},
     "cut": {"power": 100, "feed": 400, "passes": 2},
     "note": "etch 85%/800 for 5W diode — 30% too faint on light canvas; test on scrap first · cut estimate, pin flat"},
    {"name": "Paper / cardstock",
     "etch": {"power": 20, "feed": 4000, "step": 0.15},
     "cut": {"power": 25, "feed": 6000, "passes": 1},
     "note": "very light; fine step keeps type crisp · cardstock cut verified"},
    {"name": "Acrylic (cast, coloured)",
     "etch": {"power": 30, "feed": 2000, "step": 0.25},
     "cut": {"power": 100, "feed": 200, "passes": 4},
     "note": "etch verified · cut: dark/coloured cast only, clear won't cut"},
    {"name": "Slate / stone",
     "etch": {"power": 60, "feed": 6000, "step": 0.15},
     "cut": None,
     "note": "verified Oct 2026 — engraves white; invert image · mark only"},
    {"name": "Anodised aluminium",
     "etch": {"power": 80, "feed": 1500, "step": 0.1},
     "cut": None,
     "note": "verified — strips anodising to bright metal · mark only"},
    {"name": "Balsa",
     "etch": {"power": 27, "feed": 2000, "step": 0.25},
     "cut": {"power": 70, "feed": 300, "passes": 2},
     "note": "cut verified for 2mm sheet · kerf ≈0.15 mm, pin down"},
]


def _norm_mat(m):
    """Upgrade an older flat custom material {power, feed, step, cut_feed}
    to the etch/cut shape the built-in presets use."""
    if isinstance(m, dict) and "etch" not in m and "power" in m:
        cut = None
        if m.get("cut_feed") not in (None, ""):
            try:
                cut = {"power": float(m.get("power", 50)),
                       "feed": float(m["cut_feed"]), "passes": 1}
            except (TypeError, ValueError):
                cut = None
        return {"name": m.get("name", ""), "note": m.get("note", ""),
                "etch": {"power": m.get("power", 50),
                         "feed": m.get("feed", 1500),
                         "step": m.get("step", 0.25)},
                "cut": cut}
    return m


IMAGE_MAX_BYTES = 30 * 1024 * 1024


def safe_image_name(name):
    """Sanitize an uploaded file name to something safe to store on disk."""
    base = os.path.basename(str(name or "").strip())
    base = re.sub(r"[^\w .()-]+", "_", base).strip(" .") or "image"
    if not os.path.splitext(base)[1]:
        base += ".png"
    return base[:120]


def image_path(name):
    p = os.path.join(UPLOAD_DIR, safe_image_name(name))
    if not os.path.isfile(p):
        raise RuntimeError("image not found — upload it first: " +
                           safe_image_name(name))
    return p


def save_upload(name, data):
    """Store an uploaded image; return (name, width_px, height_px, format).

    Decodes the file fully with Pillow so corrupt data is rejected here
    rather than at etch time. Transparent images are flattened onto black
    (transparent = no burn) before anything else happens.
    """
    from PIL import Image
    if not data:
        raise RuntimeError("empty upload")
    if len(data) > IMAGE_MAX_BYTES:
        raise RuntimeError("image too large (max %d MB)"
                           % (IMAGE_MAX_BYTES // (1024 * 1024)))
    try:
        with Image.open(io.BytesIO(data)) as im:
            w, h = im.size
            fmt = im.format or "?"
            im.load()  # full decode; raises on corrupt/truncated data
    except Exception as e:
        raise RuntimeError("could not read image: %s" % e)
    os.makedirs(UPLOAD_DIR, exist_ok=True)
    base = safe_image_name(name)
    with open(os.path.join(UPLOAD_DIR, base), "wb") as f:
        f.write(data)
    return base, w, h, fmt


def load_etch_matrix(name, width_mm, height_mm, step, invert,
                     contrast=25.0, brightness=15.0, gamma=1.0,
                     black_pct=10.0, white_pct=100.0,
                     bg_remove=False, bg_tol=25.0, mask_b64=None):
    """Decode an uploaded image into burn-intensity rows (0..255 each).

    Tone pipeline (standard laser-engraving practice, see research
    Dec 14 2026): flatten transparency onto black, convert to
    grayscale, optional invert, resample to one cell per `step` mm,
    modest sharpening, then a 256-entry LUT applying contrast,
    brightness, black/white-point levels and gamma. The returned values
    are FINAL burn intensities: 0 = laser off, 255 = full power.

    Background removal (Dec 14 2026): with bg_remove the background
    tone is detected as the MEDIAN of a band along the source image's
    outer border; every cell within bg_tol of that tone (compared on
    original brightness, so it is invert-independent) is forced to 0 —
    the laser never fires there. mask_b64 is an optional base64 PNG
    (data-URL or raw) at source resolution, white = keep, black =
    erase; erased cells are forced to 0 as well. Both are applied
    after resampling, before the LUT (lut[0] is 0 for every setting,
    so ordering cannot change the result).

    With invert=True (the default) the intensity equals the original
    brightness, so the WHITE regions of the source image are the ones
    etched; with invert=False the standard convention applies and dark
    regions burn. Row 0 is the top of the image. Transparent pixels
    were flattened to black at upload, i.e. they never burn.

    The levels/gamma LUT is what makes the black point useful: cells
    below it clip to 0 (no burn, no faint haze, smaller file) and a
    black point high enough turns the job into line-art threshold mode.
    Gamma > 1 pulls mid-tones down (they burn lighter) to compensate
    for wood darkening non-linearly; tune it with a test burn.
    """
    from PIL import Image, ImageFilter
    step = max(0.05, min(2.0, float(step)))
    width_mm = max(1.0, min(400.0, float(width_mm)))
    height_mm = max(1.0, min(400.0, float(height_mm)))
    cols = max(1, int(round(width_mm / step)))
    rows = max(1, int(round(height_mm / step)))

    con = 1.0 + max(0.0, min(2.0, float(contrast))) / 100.0
    bri = max(0.0, min(60.0, float(brightness)))
    gam = max(0.2, min(4.0, float(gamma)))
    bp = max(0.0, min(90.0, float(black_pct))) / 100.0
    wp = max(bp + 0.01, min(1.0, float(white_pct) / 100.0))
    lut = []
    for v in range(256):
        t = (v - 128) * con + 128 + bri          # contrast, brightness
        t = (t / 255.0 - bp) / (wp - bp)          # levels: clip to [0,1]
        t = 0.0 if t < 0.0 else (1.0 if t > 1.0 else t)
        lut.append(int(round(t ** gam * 255)))    # gamma

    with Image.open(image_path(name)) as im:
        if im.mode == "RGBA" or (im.mode == "P" and "transparency" in im.info):
            rgba = im.convert("RGBA")
            bg = Image.new("RGBA", rgba.size, (0, 0, 0, 255))
            im = Image.alpha_composite(bg, rgba)
        im = im.convert("L")
        bgval = None
        if bg_remove:
            # Detect the background tone from the source image's outer
            # border (median of an edge band). Flip it for the invert
            # comparison below; distance |v-bg| is flip-invariant, so
            # one tolerance works for both conventions.
            W, H = im.size
            band = max(1, min(6, W // 15, H // 15))
            px = im.load()
            samples = []
            for x in range(0, W, 2):
                for y in range(0, band):
                    samples.append(px[x, y])
                for y in range(H - band, H):
                    samples.append(px[x, y])
            for y in range(0, H, 2):
                for x in range(0, band):
                    samples.append(px[x, y])
                for x in range(W - band, W):
                    samples.append(px[x, y])
            samples.sort()
            bgval = samples[len(samples) // 2]
            if not invert:
                bgval = 255 - bgval   # image got flipped above
        if not invert:
            im = im.point(lambda v: 255 - v)
        im = im.resize((cols, rows), Image.LANCZOS)
        zero = None
        if bg_remove or mask_b64:
            from operator import and_
            src = im.tobytes()
            if bg_remove:
                # Remove only the background connected to the image
                # border (flood fill within tolerance), so enclosed
                # regions that merely share the background tone - a
                # white centre inside a dark ring, for example - are
                # kept instead of being punched out.
                from collections import deque
                tol = int(max(0.0, min(100.0, float(bg_tol))))
                flooded = bytearray(len(src))
                dq = deque()

                def _seed(i):
                    if not flooded[i] and abs(src[i] - bgval) <= tol:
                        flooded[i] = 1
                        dq.append(i)

                for c in range(cols):
                    _seed(c)
                    _seed((rows - 1) * cols + c)
                for r in range(rows):
                    _seed(r * cols)
                    _seed(r * cols + cols - 1)
                while dq:
                    i = dq.popleft()
                    r, c = divmod(i, cols)
                    if c and not flooded[i - 1] and abs(src[i - 1] - bgval) <= tol:
                        flooded[i - 1] = 1
                        dq.append(i - 1)
                    if c < cols - 1 and not flooded[i + 1] and abs(src[i + 1] - bgval) <= tol:
                        flooded[i + 1] = 1
                        dq.append(i + 1)
                    if r and not flooded[i - cols] and abs(src[i - cols] - bgval) <= tol:
                        flooded[i - cols] = 1
                        dq.append(i - cols)
                    if r < rows - 1 and not flooded[i + cols] and abs(src[i + cols] - bgval) <= tol:
                        flooded[i + cols] = 1
                        dq.append(i + cols)
                z = bytes(map(lambda f: 1 - f, flooded))   # 1 = burn, 0 = skip
            else:
                z = b"\x01" * len(src)
            if mask_b64:
                import base64 as _b64
                msk = Image.open(io.BytesIO(
                    _b64.b64decode(mask_b64.split(",", 1)[-1]))).convert("L")
                msk = msk.resize((cols, rows), Image.NEAREST)
                mkeep = msk.point(lambda v: 0 if v < 128 else 1).tobytes()
                z = bytes(map(and_, z, mkeep))   # erased mask cells -> 0
            zero = z
        im = im.filter(ImageFilter.UnsharpMask(radius=1, percent=60,
                                                threshold=2))
        if zero:
            zimg = Image.frombytes("L", (cols, rows),
                                   bytes(zero)).point(
                lambda v: 0 if v else 255)   # skipped cells -> black
            im = Image.composite(Image.new("L", im.size, 0), im, zimg)
        im = im.point(lut)
        data = im.tobytes()
    return [data[r * cols:(r + 1) * cols] for r in range(rows)], cols, rows


def shift_gcode(txt, dx, dy):
    """Copy g-code text with every X/Y coordinate moved by (dx, dy).

    Batch etching repeats the same image on several pieces: the base
    text is built once and duplicated with plain arithmetic shifts,
    exact for the fixed-precision numbers the builder emits. Only X
    and Y words are touched — S/F values stay put.
    """
    def sub(m):
        v = float(m.group(2)) + (dx if m.group(1) == "X" else dy)
        return m.group(1) + "%.3f" % v
    return re.sub(r"([XY])(-?\d+\.\d+)", sub, txt)


# ------------------------------------------------------- SVG vector cut
# Minimal stdlib-only SVG parser and cut G-code generator. Handles the
# shape elements that matter for cutting (path/rect/circle/ellipse/
# line/polyline/polygon), transform lists on elements and groups, and
# the full path command subset (M L H V C S Q T A Z, absolute and
# relative). Curves and arcs are sampled into short line segments, so
# every shape ends up as one or more polylines that can be kerf-
# offset and burned as G1 moves.

_SVG_SHAPE_TAGS = {"path", "rect", "circle", "ellipse", "line",
                   "polyline", "polygon"}
_SVG_DOCS = {}  # name -> {"shapes": [{"pts": [(x,y)...], "closed": bool}],
                #           "w_mm": float, "h_mm": float, "bbox": [...]}


def _svg_tag(el):
    t = el.tag
    return t.split("}")[-1] if isinstance(t, str) else ""


def _svg_nums(s):
    return [float(t) for t in re.split(r"[\s,]+", (s or "").strip()) if t]


def _svg_mm(a, b):
    """Matrix product A·B for [a,b,c,d,e,f] (B applied first)."""
    a1, b1, c1, d1, e1, f1 = a
    a2, b2, c2, d2, e2, f2 = b
    return (a1 * a2 + c1 * b2, b1 * a2 + d1 * b2,
            a1 * c2 + c1 * d2, b1 * c2 + d1 * d2,
            a1 * e2 + c1 * f2 + e1, b1 * e2 + d1 * f2 + f1)


def _svg_xform(s):
    m = (1.0, 0.0, 0.0, 1.0, 0.0, 0.0)
    if not s:
        return m
    for name, args in re.findall(
            r"(matrix|translate|scale|rotate|skewX|skewY)\s*\(([^)]*)\)",
            s):
        v = _svg_nums(args)
        if name == "translate":
            t = (1.0, 0.0, 0.0, 1.0,
                 v[0] if v else 0.0, v[1] if len(v) > 1 else 0.0)
        elif name == "scale":
            sx = v[0] if v else 1.0
            t = (sx, 0.0, 0.0, v[1] if len(v) > 1 else sx, 0.0, 0.0)
        elif name == "matrix" and len(v) >= 6:
            t = tuple(v[:6])
        elif name == "rotate" and v:
            rad = math.radians(v[0])
            c, sn = math.cos(rad), math.sin(rad)
            rot = (c, sn, -sn, c, 0.0, 0.0)
            if len(v) >= 3:
                t = _svg_mm((1.0, 0.0, 0.0, 1.0, v[1], v[2]),
                            _svg_mm(rot, (1.0, 0.0, 0.0, 1.0,
                                          -v[1], -v[2])))
            else:
                t = rot
        elif name == "skewX" and v:
            t = (1.0, 0.0, math.tan(math.radians(v[0])), 1.0, 0.0, 0.0)
        elif name == "skewY" and v:
            t = (1.0, math.tan(math.radians(v[0])), 0.0, 1.0, 0.0, 0.0)
        else:
            continue
        m = _svg_mm(m, t)
    return m


def _svg_pt(m, x, y):
    a, b, c, d, e, f = m
    return (a * x + c * y + e, b * x + d * y + f)


def _svg_bezier(p0, p1, p2, p3):
    """Sample a cubic Bezier into line segments (~0.15 unit chords)."""
    length = (math.hypot(p1[0] - p0[0], p1[1] - p0[1]) +
              math.hypot(p2[0] - p1[0], p2[1] - p1[1]) +
              math.hypot(p3[0] - p2[0], p3[1] - p2[1]))
    n = max(4, min(48, int(length / 0.15)))
    pts = []
    for i in range(1, n + 1):
        t = i / n
        u = 1.0 - t
        pts.append((u * u * u * p0[0] + 3 * u * u * t * p1[0] +
                    3 * u * t * t * p2[0] + t * t * t * p3[0],
                    u * u * u * p0[1] + 3 * u * u * t * p1[1] +
                    3 * u * t * t * p2[1] + t * t * t * p3[1]))
    return pts


def _svg_quad(p0, p1, p2):
    length = (math.hypot(p1[0] - p0[0], p1[1] - p0[1]) +
              math.hypot(p2[0] - p1[0], p2[1] - p1[1]))
    n = max(4, min(32, int(length / 0.15)))
    pts = []
    for i in range(1, n + 1):
        t = i / n
        u = 1.0 - t
        pts.append((u * u * p0[0] + 2 * u * t * p1[0] + t * t * p2[0],
                    u * u * p0[1] + 2 * u * t * p1[1] + t * t * p2[1]))
    return pts


def _svg_arc(x1, y1, rx, ry, phi_deg, fa, fs, x2, y2):
    """Endpoint->center parameterisation (SVG spec), sampled to lines."""
    if rx == 0 or ry == 0:
        return [(x2, y2)]
    phi = math.radians(phi_deg)
    cp, sp = math.cos(phi), math.sin(phi)
    x1p = cp * (x1 - x2) / 2.0 + sp * (y1 - y2) / 2.0
    y1p = -sp * (x1 - x2) / 2.0 + cp * (y1 - y2) / 2.0
    lam = x1p * x1p / (rx * rx) + y1p * y1p / (ry * ry)
    if lam > 1:
        s = math.sqrt(lam)
        rx, ry = rx * s, ry * s
    rx2, ry2 = rx * rx, ry * ry
    den = rx2 * y1p * y1p + ry2 * x1p * x1p
    co = max(0.0, (rx2 * ry2 - den) / den) if den else 0.0
    sq = math.sqrt(co)
    if fa == fs:
        sq = -sq
    cxp = sq * rx * y1p / ry
    cyp = -sq * ry * x1p / rx
    cx = cp * cxp - sp * cyp + (x1 + x2) / 2.0
    cy = sp * cxp + cp * cyp + (y1 + y2) / 2.0

    def ang(ux, uy, vx, vy):
        l = math.hypot(ux, uy) * math.hypot(vx, vy) or 1.0
        a = math.acos(max(-1.0, min(1.0, (ux * vx + uy * vy) / l)))
        if ux * vy - uy * vx < 0:
            a = -a
        return a

    th1 = ang(1.0, 0.0, (x1p - cxp) / rx, (y1p - cyp) / ry)
    dth = ang((x1p - cxp) / rx, (y1p - cyp) / ry,
              (-x1p - cxp) / rx, (-y1p - cyp) / ry)
    if not fs and dth > 0:
        dth -= 2 * math.pi
    if fs and dth < 0:
        dth += 2 * math.pi
    n = max(8, min(64, int(abs(dth) / 0.1)))
    pts = []
    for i in range(1, n + 1):
        t = th1 + dth * i / n
        ex, ey = rx * math.cos(t), ry * math.sin(t)
        pts.append((cp * ex - sp * ey + cx, sp * ex + cp * ey + cy))
    return pts


_SVG_PATH_TOKEN = re.compile(
    r"([MmLlHhVvCcSsQqTtAaZz])|"
    r"([-+]?(?:\d*\.\d+|\d+\.?)(?:[eE][-+]?\d+)?)")


def _svg_path_loops(d):
    """Parse a path `d` into [(points, closed)] polylines."""
    toks = []
    for c, n in _SVG_PATH_TOKEN.findall(d or ""):
        toks.append((c, float(n) if n else None))
    loops = []
    cur = None
    x = y = sx = sy = 0.0
    lc = lq = None  # last cubic / quad control point (for S and T)
    i = 0
    n_tok = len(toks)

    def take(k):
        nonlocal i
        vals = []
        for j in range(k):
            if i + j < n_tok and toks[i + j][1] is not None:
                vals.append(toks[i + j][1])
            else:
                vals.append(0.0)
        i += k
        return vals

    while i < n_tok:
        if not toks[i][0]:
            i += 1
            continue
        cmd = toks[i][0]
        i += 1
        rel = cmd.islower()
        cc = cmd.upper()
        ox, oy = (x, y) if rel else (0.0, 0.0)
        if cc == "M":
            a = take(2)
            x, y = ox + a[0], oy + a[1]
            if cur and len(cur) > 1:
                loops.append((cur, False))
            cur = [(x, y)]
            sx, sy = x, y
            lc = lq = None
            while i < n_tok and toks[i][1] is not None:
                b = take(2)
                x, y = x + b[0], y + b[1]
                cur.append((x, y))
        elif cc == "L":
            a = take(2)
            x, y = ox + a[0], oy + a[1]
            if cur is None:
                cur = [(x, y)]
            cur.append((x, y))
            lc = lq = None
        elif cc == "H":
            a = take(1)
            x = x + a[0] if rel else a[0]
            if cur is None:
                cur = [(x, y)]
            cur.append((x, y))
            lc = lq = None
        elif cc == "V":
            a = take(1)
            y = y + a[0] if rel else a[0]
            if cur is None:
                cur = [(x, y)]
            cur.append((x, y))
            lc = lq = None
        elif cc == "C":
            a = take(6)
            x0, y0 = x, y
            p1 = (x0 + a[0], y0 + a[1]) if rel else (a[0], a[1])
            p2 = (x0 + a[2], y0 + a[3]) if rel else (a[2], a[3])
            x, y = (x0 + a[4], y0 + a[5]) if rel else (a[4], a[5])
            if cur is None:
                cur = [(x0, y0)]
            cur.extend(_svg_bezier((x0, y0), p1, p2, (x, y)))
            lc, lq = p2, None
        elif cc == "S":
            a = take(4)
            x0, y0 = x, y
            p1 = (2 * x0 - lc[0], 2 * y0 - lc[1]) if lc else (x0, y0)
            p2 = (x0 + a[0], y0 + a[1]) if rel else (a[0], a[1])
            x, y = (x0 + a[2], y0 + a[3]) if rel else (a[2], a[3])
            if cur is None:
                cur = [(x0, y0)]
            cur.extend(_svg_bezier((x0, y0), p1, p2, (x, y)))
            lc, lq = p2, None
        elif cc == "Q":
            a = take(4)
            x0, y0 = x, y
            p1 = (x0 + a[0], y0 + a[1]) if rel else (a[0], a[1])
            x, y = (x0 + a[2], y0 + a[3]) if rel else (a[2], a[3])
            if cur is None:
                cur = [(x0, y0)]
            cur.extend(_svg_quad((x0, y0), p1, (x, y)))
            lq, lc = p1, None
        elif cc == "T":
            a = take(2)
            x0, y0 = x, y
            p1 = (2 * x0 - lq[0], 2 * y0 - lq[1]) if lq else (x0, y0)
            x, y = (x0 + a[0], y0 + a[1]) if rel else (a[0], a[1])
            if cur is None:
                cur = [(x0, y0)]
            cur.extend(_svg_quad((x0, y0), p1, (x, y)))
            lq, lc = p1, None
        elif cc == "A":
            a = take(7)
            x0, y0 = x, y
            rx, ry = abs(a[0]), abs(a[1])
            fa, fs = int(a[2]) & 1, int(a[3]) & 1
            x, y = (x0 + a[5], y0 + a[6]) if rel else (a[5], a[6])
            if cur is None:
                cur = [(x0, y0)]
            cur.extend(_svg_arc(x0, y0, rx, ry, a[4], fa, fs, x, y))
            lc = lq = None
        elif cc == "Z":
            if cur and len(cur) > 1:
                cur.append((sx, sy))
                loops.append((cur, True))
            cur = None
            x, y = sx, sy
            lc = lq = None
    if cur and len(cur) > 1:
        loops.append((cur, False))
    return loops


def _svg_shape_loops(tag, el):
    """Geometry of one shape element as [(points, closed)]."""
    if tag == "path":
        return _svg_path_loops(el.get("d"))
    if tag == "rect":
        x = float(el.get("x") or 0)
        y = float(el.get("y") or 0)
        w = float(el.get("width") or 0)
        h = float(el.get("height") or 0)
        return [([(x, y), (x + w, y), (x + w, y + h), (x, y + h)], True)]
    if tag in ("circle", "ellipse"):
        cx = float(el.get("cx") or 0)
        cy = float(el.get("cy") or 0)
        rx = float(el.get("r") or el.get("rx") or 0)
        ry = float(el.get("ry") or el.get("r") or 0)
        pts = [(cx + rx * math.cos(2 * math.pi * i / 64),
                cy + ry * math.sin(2 * math.pi * i / 64))
               for i in range(64)]
        return [(pts, True)]
    if tag == "line":
        return [([(float(el.get("x1") or 0), float(el.get("y1") or 0)),
                  (float(el.get("x2") or 0), float(el.get("y2") or 0))],
                 False)]
    v = _svg_nums(el.get("points"))
    pts = list(zip(v[0::2], v[1::2]))
    return [(pts, tag == "polygon")] if len(pts) > 1 else []


def _svg_unit_mm(val):
    m = re.match(r"\s*(-?[\d.]+)\s*(px|mm|cm|in|pt|pc)?\s*$", val or "")
    if not m:
        return None
    v = float(m.group(1))
    u = (m.group(2) or "px").lower()
    return {"px": v * 25.4 / 96, "mm": v, "cm": v * 10, "in": v * 25.4,
            "pt": v * 25.4 / 72, "pc": v * 25.4 / 6}[u]


def svg_parse(text):
    """Parse SVG text into {"shapes", "w_mm", "h_mm", "bbox"} (shape
    points stay in user units; w_mm/h_mm give the native size)."""
    root = _ET.fromstring(text)
    vb = _svg_nums(root.get("viewBox")) if root.get("viewBox") else None
    w_mm = h_mm = None
    if vb and len(vb) == 4 and vb[2] > 0 and vb[3] > 0:
        wmm = _svg_unit_mm(root.get("width"))
        scale = (wmm / vb[2]) if wmm else 25.4 / 96.0
        w_mm = vb[2] * scale
        h_mm = vb[3] * scale
    else:
        w_mm = _svg_unit_mm(root.get("width"))
        h_mm = _svg_unit_mm(root.get("height"))
    shapes = []

    def walk(el, m):
        for ch in el:
            tag = _svg_tag(ch)
            if not tag:
                continue
            m2 = _svg_mm(m, _svg_xform(ch.get("transform")))
            if tag in ("g", "svg"):
                walk(ch, m2)
            elif tag in _SVG_SHAPE_TAGS:
                if (ch.get("display") == "none" or
                        ch.get("visibility") == "hidden"):
                    continue
                for pts, closed in _svg_shape_loops(tag, ch):
                    shapes.append({"pts": [_svg_pt(m2, p[0], p[1])
                                           for p in pts],
                                   "closed": closed})

    walk(root, (1.0, 0.0, 0.0, 1.0, 0.0, 0.0))
    xs = [p[0] for s in shapes for p in s["pts"]]
    ys = [p[1] for s in shapes for p in s["pts"]]
    if xs:
        bbox = [min(xs), min(ys), max(xs), max(ys)]
        if w_mm is None:
            w_mm = bbox[2] - bbox[0]
        if h_mm is None:
            h_mm = bbox[3] - bbox[1]
    else:
        bbox = [0.0, 0.0, 0.0, 0.0]
        w_mm = w_mm or 100.0
        h_mm = h_mm or 100.0
    return {"shapes": shapes, "w_mm": float(w_mm), "h_mm": float(h_mm),
            "bbox": bbox}


def _svg_area(pts):
    """Signed area; positive = counter-clockwise."""
    s = 0.0
    n = len(pts)
    for i in range(n):
        x0, y0 = pts[i]
        x1, y1 = pts[(i + 1) % n]
        s += x0 * y1 - x1 * y0
    return s / 2.0


def _svg_offset(pts, d, closed):
    """Miter-limited polygon offset; d>0 offsets left of travel."""
    n = len(pts)
    if n < 2 or d == 0:
        return pts
    out = []
    for i in range(n):
        prev = pts[i - 1] if (i > 0 or closed) else pts[i]
        nxt = pts[(i + 1) % n] if (i + 1 < n or closed) else pts[i]
        e1 = (pts[i][0] - prev[0], pts[i][1] - prev[1])
        e2 = (nxt[0] - pts[i][0], nxt[1] - pts[i][1])
        l1 = math.hypot(*e1) or 1.0
        l2 = math.hypot(*e2) or 1.0
        n1 = (-e1[1] / l1, e1[0] / l1)
        n2 = (-e2[1] / l2, e2[0] / l2)
        vx, vy = n1[0] + n2[0], n1[1] + n2[1]
        l = math.hypot(vx, vy)
        if l < 1e-6:
            out.append(pts[i])
            continue
        # |n1+n2| = 2*cos(theta/2); clamp the miter like a cutter path
        s = min(4.0, abs(d) / (l / 2.0)) * (1.0 if d >= 0 else -1.0)
        out.append((pts[i][0] + vx * s, pts[i][1] + vy * s))
    return out


# ---- text tool: turn a string into flattened vector loops ----
_FONT_DIRS = ("/usr/share/fonts/TTF", "/usr/share/fonts/liberation",
              "/usr/share/fonts/truetype/dejavu")
_FONT_KINDS = {
    "sans": ("DejaVuSans.ttf", "LiberationSans-Regular.ttf"),
    "sans-bold": ("DejaVuSans-Bold.ttf", "LiberationSans-Bold.ttf"),
    "serif": ("DejaVuSerif.ttf", "LiberationSerif-Regular.ttf"),
    "serif-bold": ("DejaVuSerif-Bold.ttf", "LiberationSerif-Bold.ttf"),
    "mono": ("DejaVuSansMono.ttf", "LiberationMono-Regular.ttf"),
    "mono-bold": ("DejaVuSansMono-Bold.ttf", "LiberationMono-Bold.ttf"),
}


def _font_path(kind):
    import os
    for d in _FONT_DIRS:
        for fn in _FONT_KINDS.get(kind, _FONT_KINDS["sans"]):
            p = os.path.join(d, fn)
            if os.path.exists(p):
                return p
    return None


def _flatten_quad(p0, c, p1, n=8):
    out = []
    for i in range(1, n + 1):
        t = i / float(n)
        a = (1.0 - t) * (1.0 - t)
        b = 2.0 * (1.0 - t) * t
        d = t * t
        out.append((a * p0[0] + b * c[0] + d * p1[0],
                    a * p0[1] + b * c[1] + d * p1[1]))
    return out


def text_to_doc(text, size_mm=20.0, kind="sans"):
    """Flatten `text` into an SVG-doc-like dict of closed loops (mm).

    Reads the TrueType outlines with fontTools, flattens the quadratic
    curves into short segments and lays the glyphs out left to right
    using their real advance widths.  Y is up (font space);
    svg_work_loops() flips it for the bed.
    """
    from fontTools.ttLib import TTFont
    path = _font_path(kind)
    if not path:
        raise RuntimeError("no TrueType font found for " + str(kind))
    f = TTFont(path)
    upem = float(f["head"].unitsPerEm) or 1000.0
    scale = max(0.01, float(size_mm)) / upem
    cmap = f.getBestCmap() or {}
    gset = f.getGlyphSet()
    hmtx = f["hmtx"]

    class _Pen:
        def __init__(self):
            self.shapes = []
            self.cur = []
            self.last = None

        def moveTo(self, pts):
            self.cur = [pts]
            self.last = pts

        def lineTo(self, pts):
            self.cur.append(pts)
            self.last = pts

        def qCurveTo(self, *pts):
            # last point is on-curve; the rest are off-curve controls
            # (TrueType chains imply on-curve midpoints between them)
            if not pts:
                return
            end = pts[-1]
            offs = list(pts[:-1]) or [end]
            on = self.last
            for i in range(len(offs)):
                if i + 1 < len(offs):
                    nxt = ((offs[i][0] + offs[i + 1][0]) / 2.0,
                           (offs[i][1] + offs[i + 1][1]) / 2.0)
                else:
                    nxt = end
                self.cur.extend(_flatten_quad(on, offs[i], nxt))
                on = nxt

        def closePath(self):
            if len(self.cur) > 2:
                self.shapes.append(self.cur)
            self.cur = []
            self.last = None

    def adv(name):
        try:
            return float(hmtx[name][0])
        except Exception:
            return 0.5 * upem

    space_name = cmap.get(32)
    space_adv = adv(space_name) if space_name else 0.5 * upem
    shapes = []
    x = 0.0
    for ch in str(text):
        if ch == " ":
            x += space_adv * scale
            continue
        name = cmap.get(ord(ch))
        if name is None:
            x += space_adv * scale
            continue
        pen = _Pen()
        try:
            gset[name].draw(pen)
        except Exception:
            pass
        for c in pen.shapes:
            shapes.append({
                "pts": [[round(x + a * scale, 3), round(b * scale, 3)]
                        for a, b in c],
                "closed": True})
        x += adv(name) * scale
    xs = [p[0] for sh in shapes for p in sh["pts"]]
    w = (max(xs) - min(xs)) if xs else 0.0
    return {"w_mm": round(w, 2) or round(x * scale, 2),
            "h_mm": round(float(size_mm), 2), "shapes": shapes}


def svg_work_loops(doc, scale, x_mm, y_mm):
    """Scaled, placed, Y-flipped loops in machine work coordinates."""
    xs = [p[0] for s in doc["shapes"] for p in s["pts"]]
    ys = [p[1] for s in doc["shapes"] for p in s["pts"]]
    xmin = min(xs) if xs else 0.0
    ymax = max(ys) if ys else 0.0
    out = []
    for sh in doc["shapes"]:
        # flip Y so the drawing is right-side-up on the bed, anchored at
        # the requested placement corner
        pts = [(x_mm + (x - xmin) * scale, y_mm + (ymax - y) * scale)
               for x, y in sh["pts"]]
        out.append((pts, sh["closed"]))
    return out


def build_svg_gcode(doc, scale=1.0, x_mm=0.0, y_mm=0.0, passes=1,
                    feed=300.0, power_pct=80.0, kerf=0.0,
                    kerf_dir="in"):
    """Cut G-code for a parsed SVG doc. Returns (text, lines, minutes)."""
    feed = max(1.0, float(feed))
    passes = max(1, int(passes))
    s_max = max(1, min(1000, int(round(float(power_pct) * 10))))
    out = ["G21", "G90", "M5", "M4", "S0"]
    length = 0.0
    for pts, closed in svg_work_loops(doc, scale, x_mm, y_mm):
        if kerf > 0:
            if closed:
                # _svg_offset offsets LEFT of travel; for a CCW loop the
                # left side is the inside, so "out" needs a negative d.
                ccw = _svg_area(pts) >= 0
                sign = (-1.0 if ccw else 1.0) if kerf_dir == "out" \
                    else (1.0 if ccw else -1.0)
            else:
                sign = 1.0 if kerf_dir == "out" else -1.0
            pts = _svg_offset(pts, sign * kerf, closed)
        for _ in range(passes):
            cur = pts[0]
            out.append("G0 X%.3f Y%.3f" % (cur[0], cur[1]))
            out.append("S%d" % s_max)
            for nx, ny in pts[1:]:
                length += math.hypot(nx - cur[0], ny - cur[1])
                out.append("G1 X%.3f Y%.3f F%.0f" % (nx, ny, feed))
                cur = (nx, ny)
            if closed:
                nx, ny = pts[0]
                length += math.hypot(nx - cur[0], ny - cur[1])
                out.append("G1 X%.3f Y%.3f F%.0f" % (nx, ny, feed))
            out.append("S0")
    txt = "\n".join(out) + "\n"
    return txt, len(txt.splitlines()), length / feed


def build_image_gcode(name, width_mm=120.0, height_mm=90.0, invert=True,
                      power_pct=85.0, feed=1500.0, step=0.25,
                      contrast=25.0, brightness=15.0, gamma=1.0,
                      black_pct=10.0, white_pct=100.0,
                      x_mm=0.0, y_mm=0.0,
                      bg_remove=False, bg_tol=25.0, mask_b64=None,
                      clip=None, mirror_x=False, mirror_y=False,
                      rotary_axis=None):
    """G-code that raster-etches an uploaded image onto material.

    The image is resampled to one cell per `step` mm and burned as
    horizontal scan lines, alternating direction each row (serpentine)
    so travel stays short. Power is dynamic ($32=1 on this board): each
    run of equally-dark cells becomes one G1 whose S value is the
    cell's burn intensity scaled to power_pct (S = intensity/255*
    power_pct*10, capped at the board max of 1000). Cells that would
    burn at S0 are skipped entirely — the laser stays off — which keeps
    the file small. M4 must be active for the S words to drive the
    laser (see build_grid_gcode), and S0 switches it off between moves.

    Orientation: the image's top row is placed at the FAR side (high Y)
    and its left column at the low-X side, so the etched image reads
    upright when viewed from the front of the machine. The image
    occupies work (x_mm, y_mm)..(x_mm+width_mm, y_mm+height_mm);
    x_mm/y_mm place it anywhere on the piece or board (the UI drags
    this around).

    Returns (gcode_text, line_count, estimated_minutes, stats).
    """
    rows_px, cols, rows = load_etch_matrix(
        name, width_mm, height_mm, step, invert,
        contrast=contrast, brightness=brightness, gamma=gamma,
        black_pct=black_pct, white_pct=white_pct,
        bg_remove=bg_remove, bg_tol=bg_tol, mask_b64=mask_b64)
    # Per-copy mirroring (the UI's Flip buttons): reverse the sampled
    # matrix before any clipping/serpentine runs, so the burn geometry
    # is the mirror image of the unmirrored etch.
    if mirror_x:
        rows_px = [list(r)[::-1] for r in rows_px]
    if mirror_y:
        rows_px = list(rows_px)[::-1]
    s_max = max(1, min(1000, int(round(float(power_pct) * 10))))
    feed = max(1.0, float(feed))
    x_mm = float(x_mm)
    y_mm = float(y_mm)

    # Rotary (mug) mode: the roller kit replaces one motor port. With the
    # rotary on X (the default) the toolpath is a normal X raster; with the
    # rotary on Y the scan (circumferential) axis becomes Y and the other
    # gantry axis indexes the lines on X.
    rot_y = str(rotary_axis or "x").lower() == "y"
    def sx(v): return f"Y{v:.3f}" if rot_y else f"X{v:.3f}"
    def sy(v): return f"X{v:.3f}" if rot_y else f"Y{v:.3f}"

    # Optional piece-shape clip: burn rows are cut off at the workpiece
    # outline so etches on non-rectangular pieces stay inside their
    # shape. clip = {shape, x, y, w, h, r} in the same work coordinates
    # the image placement uses (the UI converts board -> work).
    clip_shape = (clip or {}).get("shape") or "rect"
    if clip_shape not in ("rect", "circle", "ellipse", "rrect",
                          "diamond", "triangle"):
        clip_shape = "rect"

    def clip_xrange(y):
        """Allowed X range [xl, xh] for machine row y, or None when the
        row misses the clip shape entirely."""
        if not clip:
            return None
        cx0 = float(clip.get("x", 0)); cy0 = float(clip.get("y", 0))
        cw = float(clip.get("w", 0)); ch = float(clip.get("h", 0))
        if cw <= 0 or ch <= 0:
            return None
        xl, xh = cx0, cx0 + cw
        if clip_shape == "rect":
            return [xl, xh]
        ccx, ccy = cx0 + cw / 2.0, cy0 + ch / 2.0
        rx, ry = cw / 2.0, ch / 2.0
        if clip_shape in ("circle", "ellipse"):
            dy = (y - ccy) / ry
            if abs(dy) >= 1.0:
                return None
            hw = rx * math.sqrt(max(0.0, 1.0 - dy * dy))
            return [ccx - hw, ccx + hw]
        if clip_shape == "diamond":
            dy = abs(y - ccy) / ry
            if dy >= 1.0:
                return None
            hw = rx * (1.0 - dy)  # width tapers linearly to the tips
            return [ccx - hw, ccx + hw]
        if clip_shape == "triangle":
            # apex at the top centre, full width along the bottom edge
            t = (y - cy0) / ch    # 0 at the base, 1 at the apex
            if t < 0.0 or t >= 1.0:
                return None
            hw = rx * (1.0 - t)
            return [ccx - hw, ccx + hw]
        # rrect: full width except inside the corner bands, where the
        # radius-r corner circles pull the edges in
        rr = max(0.0, min(float(clip.get("r") or 0), min(cw, ch) / 2.0))
        if rr <= 0:
            return [xl, xh]
        d = min(y - cy0, cy0 + ch - y)  # depth into a corner band
        if d < rr:
            dy = min(rr, rr - d)        # offset from the corner centre
            dx = math.sqrt(max(0.0, rr * rr - dy * dy))
            inset = rr - dx
            return [xl + inset, xh - inset]
        return [xl, xh]

    out = ["G21", "G90", "M5", "M4", "S0"]
    drawn = 0.0
    travels = 0
    runs = 0
    burned_cells = 0
    cur_x = 0.0
    first_burn = True

    for r, row in enumerate(rows_px):
        # Image row r -> machine Y; row 0 (top of image) at the far side.
        y = y_mm + height_mm - (r + 0.5) * step
        ltr = (r % 2 == 0)  # serpentine: alternate direction every row
        row_started = False
        cur_s = 0
        n = len(row)
        if clip:
            cr = clip_xrange(y)
            if cr is None:
                continue  # row falls entirely outside the piece shape
        else:
            cr = None

        def xedge(c):
            """Machine X of the boundary between image columns c-1 and c.
            Cell c always sits at the SAME board X on every row; only the
            scan direction alternates (serpentine). Mirroring odd rows
            around the image center made left/right-asymmetric rows
            zigzag (visible horizontal banding), so placement is now
            direction-independent."""
            return x_mm + c * step

        burn_runs = []
        i = 0
        while i < n:
            s = row[i] * s_max // 255
            j = i + 1
            while j < n and row[j] * s_max // 255 == s:
                j += 1
            if s > 0:
                burn_runs.append((i, j, s))
            i = j
        # ltr rows burn left->right; rtl rows burn the same cells
        # right->left (serpentine) so travel between rows stays short.
        for (i, j, s) in (burn_runs if ltr else burn_runs[::-1]):
            xlo, xhi = xedge(i), xedge(j)
            if cr is not None:
                # clip the run to the piece outline on this row
                xlo = max(xlo, cr[0]); xhi = min(xhi, cr[1])
                if xhi - xlo <= 1e-9:
                    continue
            x0, x1 = (xlo, xhi) if ltr else (xhi, xlo)
            if not row_started:
                out.append(f"G0 {sx(x0)} {sy(y)}")
                row_started = True
                travels += 1
            else:
                if cur_s > 0:
                    out.append("S0")  # laser off while traveling
                    cur_s = 0
                if abs(x0 - cur_x) > 1e-9:
                    out.append(f"G0 {sx(x0)}")
                    travels += 1
            if first_burn:
                out.append(f"G1 {sx(x1)} S{s} F{feed:.0f}")
                first_burn = False
            else:
                out.append(f"G1 {sx(x1)} S{s}")
            runs += 1
            if cr is not None:
                # abs(): rtl (serpentine) rows burn right-to-left
                burned_cells += max(0, int(round(abs(x1 - x0) / step)))
            else:
                burned_cells += (j - i)
            drawn += abs(x1 - x0)
            cur_x = x1
            cur_s = s
        if cur_s > 0:
            out.append("S0")

    out.append("M5")  # leave the laser cleanly off after the job
    est = drawn / feed + travels * 15.0 / 6000.0 + 3.0
    stats = {
        "cols": cols, "rows": rows, "runs": runs,
        "burn_pct": round(100.0 * burned_cells / max(1, cols * rows), 1),
    }
    return "\n".join(out) + "\n", len(out), est, stats


def build_piece_outline_gcode(piece, power_pct=80.0, feed=300.0,
                              passes=1):
    """G-code tracing a workpiece outline so the piece can be cut out.

    piece = {x, y, w, h, shape, r} in work coordinates (the UI sends the
    piece through the same work-offset transform as every other job).
    rect and rrect trace lines and R-arcs; circle traces two half-circle
    G2 arcs with I/J; ellipse is approximated with short line segments;
    diamond and triangle trace straight-line polygons.
    passes repeats the closed loop. Returns (gcode_text, lines, est_min).
    """
    x = float(piece.get("x", 0)); y = float(piece.get("y", 0))
    w = max(1.0, float(piece.get("w", 10)))
    h = max(1.0, float(piece.get("h", 10)))
    shape = piece.get("shape") or "rect"
    if shape not in ("rect", "circle", "ellipse", "rrect",
                     "diamond", "triangle"):
        shape = "rect"
    rr = max(0.0, min(float(piece.get("r") or 0), min(w, h) / 2.0))
    power_pct = max(0.0, min(100.0, float(power_pct)))
    s_val = int(round(power_pct * 10))
    feed = max(1.0, float(feed))
    passes = max(1, min(20, int(passes)))

    out = ["G21", "G90", "M5", "M4", "S0"]
    state = {"x": None, "y": None, "drawn": 0.0}

    def travel(x1, y1):
        out.append(f"G0 X{x1:.3f} Y{y1:.3f}")
        state["x"], state["y"] = x1, y1

    def burn(x1, y1, length=None):
        px = state["x"]; py = state["y"]
        if length is None:
            length = math.hypot(x1 - (px if px is not None else x1),
                                y1 - (py if py is not None else y1))
        state["drawn"] += length
        out.append(f"G1 X{x1:.3f} Y{y1:.3f} S{s_val} F{feed:.0f}")
        state["x"], state["y"] = x1, y1

    def arc(x1, y1, length, ccw, ij=None, r=None):
        state["drawn"] += length
        cmd = "G3" if ccw else "G2"
        tail = (f"I{ij[0]:.3f} J{ij[1]:.3f}" if ij is not None
                else f"R{r:.3f}")
        out.append(f"{cmd} X{x1:.3f} Y{y1:.3f} {tail} "
                   f"S{s_val} F{feed:.0f}")
        state["x"], state["y"] = x1, y1

    if shape == "rect":
        def loop():
            travel(x, y)
            burn(x + w, y); burn(x + w, y + h)
            burn(x, y + h); burn(x, y)
    elif shape == "rrect":
        q = math.pi * rr / 2.0  # quarter-arc length

        def loop():
            travel(x + rr, y)
            burn(x + w - rr, y)
            arc(x + w, y + rr, q, True, r=rr)
            burn(x + w, y + h - rr)
            arc(x + w - rr, y + h, q, True, r=rr)
            burn(x + rr, y + h)
            arc(x, y + h - rr, q, True, r=rr)
            burn(x, y + rr)
            arc(x + rr, y, q, True, r=rr)
    elif shape == "circle":
        cx, cy = x + w / 2.0, y + h / 2.0
        rad = min(w, h) / 2.0  # circle pieces keep w==h; be forgiving

        def loop():
            travel(cx + rad, cy)
            arc(cx - rad, cy, math.pi * rad, False, ij=(-rad, 0.0))
            arc(cx + rad, cy, math.pi * rad, False, ij=(rad, 0.0))
    elif shape == "diamond":
        cx, cy = x + w / 2.0, y + h / 2.0

        def loop():
            travel(cx, y + h)      # top tip
            burn(x + w, cy); burn(cx, y); burn(x, cy)
            burn(cx, y + h)        # close back at the top tip
    elif shape == "triangle":
        cx = x + w / 2.0           # apex on top, base on the bottom edge

        def loop():
            travel(cx, y + h)
            burn(x + w, y); burn(x, y)
            burn(cx, y + h)        # close back at the apex
    else:  # ellipse: Ramanujan-perimeter-seeded line approximation
        rx, ry = w / 2.0, h / 2.0
        cx, cy = x + rx, y + ry
        per = (math.pi * (3 * (rx + ry)
               - math.sqrt((3 * rx + ry) * (rx + 3 * ry))))
        n = max(48, min(720, int(round(per / 0.5))))

        def loop():
            px0 = cx + rx; py0 = cy
            travel(px0, py0)
            for k in range(1, n + 1):
                t = 2.0 * math.pi * k / n
                qx, qy = cx + rx * math.cos(t), cy + ry * math.sin(t)
                burn(qx, qy, math.hypot(qx - px0, qy - py0))
                px0, py0 = qx, qy

    for _ in range(passes):
        loop()
        out.append("S0")  # laser off between passes
    out.append("M5")
    est = state["drawn"] / feed + passes * 15.0 / 6000.0 + 3.0
    return "\n".join(out) + "\n", len(out), est


# ---------- web server ----------
HTML_PAGE = """<!doctype html>
<html><head><meta charset="utf-8"><title>Atomstack A5 Pro</title>
<meta name="viewport" content="width=device-width, initial-scale=1">
<style>
:root{--bg:#14161a;--panel:#1e2228;--line:#2c323b;--fg:#e6e9ee;--dim:#9aa4b2;
--acc:#3b82f6;--ok:#22c55e;--warn:#f59e0b;--err:#ef4444}
*{box-sizing:border-box}
body{margin:0;font-family:system-ui,sans-serif;background:var(--bg);color:var(--fg)}
header{padding:14px 20px;background:var(--panel);border-bottom:1px solid var(--line);
display:flex;align-items:center;gap:14px;flex-wrap:wrap;position:relative}
.menu{position:absolute;left:16px;top:56px;z-index:50;background:var(--panel);
border:1px solid var(--line);border-radius:10px;padding:6px;display:flex;
flex-direction:column;gap:2px;box-shadow:0 10px 26px rgba(0,0,0,.55);
min-width:180px}
.menu button{text-align:left;background:none;border:none;color:var(--fg);
padding:9px 10px;border-radius:6px;font-size:13px}
.menu button:hover{background:#2a313b}
.menu[hidden]{display:none}
.grp{margin-top:12px;border:1px solid var(--line);border-radius:8px;
padding:10px 12px;background:#181c22}
.grp-t{font-size:11px;color:var(--dim);text-transform:uppercase;
letter-spacing:.06em;margin-bottom:8px;font-weight:600}
.grp .row{gap:12px}
.grp label{display:inline-flex;align-items:center;gap:6px;font-size:12px;
color:var(--dim);white-space:nowrap}
.grp input[type=number]{width:78px}
.grp select{height:32px}
details summary{color:var(--dim);font-size:12px;cursor:pointer}
h1{font-size:17px;margin:0;font-weight:600}
main{max-width:1280px;margin:0 auto;padding:18px;display:flex;gap:16px;
align-items:flex-start}
.rail{flex:0 0 86px;display:flex;flex-direction:column;gap:6px;
background:var(--panel);border:1px solid var(--line);border-radius:10px;
padding:8px;position:sticky;top:12px}
.rail .railbtn{display:flex;flex-direction:column;align-items:center;
gap:5px;background:none;border:1px solid transparent;color:var(--dim);
border-radius:8px;padding:10px 2px;font-size:11px;font-weight:600}
.rail .railbtn .ric{font-size:20px;line-height:1}
.rail .railbtn:hover{background:#262c35}
.rail .railbtn.active{background:var(--acc);border-color:var(--acc);color:#fff}
.pages{flex:1;min-width:0}
.workspace{display:grid;grid-template-columns:minmax(0,1fr) 330px;gap:16px;
align-items:start}
.sidecol{display:grid;gap:16px;align-content:start}
.zoombar{margin-top:10px}
@media (max-width:980px){.workspace{grid-template-columns:1fr}}
.card{background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:16px}
.card h2{margin:0 0 12px;font-size:14px;color:var(--dim);text-transform:uppercase;
letter-spacing:.06em}
button{background:#2a313b;color:var(--fg);border:1px solid var(--line);border-radius:7px;
padding:8px 14px;font-size:14px;cursor:pointer}
button:hover{background:#333c48}
button.primary{background:var(--acc);border-color:var(--acc)}
button.primary:hover{filter:brightness(1.1)}
button.danger{background:#7f1d1d;border-color:#7f1d1d}
button:disabled{opacity:.45;cursor:default}
.row{display:flex;gap:10px;flex-wrap:wrap;align-items:center}
select,input[type=number]{background:#12151a;color:var(--fg);border:1px solid var(--line);
border-radius:7px;padding:8px}
.status{font-family:ui-monospace,monospace;font-size:14px}
.pill{display:inline-block;padding:3px 10px;border-radius:99px;font-size:12px;font-weight:600}
.pill.idle{background:#14532d}.pill.run{background:#1e3a8a}.pill.alarm{background:#7f1d1d}
.pill.off{background:#374151}
.grid{display:grid;grid-template-columns:repeat(3,56px);gap:6px;justify-content:start}
.pos{font-family:ui-monospace,monospace;font-size:14px;color:var(--dim)}
.progress{height:10px;background:#12151a;border-radius:99px;overflow:hidden;margin:10px 0}
.progress>div{height:100%;background:var(--acc);width:0%;transition:width .2s}
#log{background:#0d0f12;border:1px solid var(--line);border-radius:8px;height:160px;
overflow-y:auto;padding:10px;font-family:ui-monospace,monospace;font-size:12px;
white-space:pre-wrap;color:var(--dim)}
#fileinfo{color:var(--dim);font-size:13px}
input[type=range]{width:220px;vertical-align:middle}
#gridWrap{position:relative;flex:1;min-width:0}
.objwrap{display:flex;gap:12px;align-items:flex-start}
.tree{width:100%;background:#101318;border:1px solid var(--line);
 border-radius:8px;padding:8px;font-size:12px;min-height:160px;max-height:570px;
 overflow-y:auto}
.tree-t{font-size:10px;text-transform:uppercase;letter-spacing:.08em;
 color:var(--dim);margin-bottom:6px}
.tnode{padding:5px 6px;border-radius:6px;cursor:pointer;color:var(--fg);
 white-space:nowrap;overflow:hidden;text-overflow:ellipsis;user-select:none}
.tnode:hover{background:#262c35}
.tnode.sel{background:rgba(59,130,246,.25);outline:1px solid #3b82f6}
.tnode.child{margin-left:16px}
.tdim{color:var(--dim);font-size:10px}
#gridSvg{width:100%;background:#101318;border:1px solid var(--line);
border-radius:8px;touch-action:none;display:block}
#pathCanvas{position:absolute;inset:0;width:100%;height:100%;pointer-events:none}
.tabbar{display:flex;gap:8px}
.tabbtn{background:var(--panel);border:1px solid var(--line);color:var(--dim);
border-radius:8px;padding:9px 20px;font-size:14px;font-weight:600}
.tabbtn:hover{background:#262c35}
.tabbtn.active{background:var(--acc);border-color:var(--acc);color:#fff}
.tabpage{display:grid;gap:16px;flex:1;min-width:0}
 .subtabbar{display:flex;gap:8px;border-bottom:1px solid var(--line);padding-bottom:10px}
 .subtabbtn{background:var(--panel);border:1px solid var(--line);color:var(--dim);
   padding:7px 14px;border-radius:8px;cursor:pointer;font-size:13px}
 .subtabbtn:hover{background:#262c35}
 .subtabbtn.active{background:var(--acc);border-color:var(--acc);color:#fff}
</style></head><body>
<header>
  <button id="btnFileMenu" type="button" title="File menu"
  style="font-size:16px;line-height:1;padding:6px 12px">&#9776;</button>
  <div id="fileMenu" class="menu" hidden>
    <button id="btnSaveCanvas" type="button">Save project&hellip;</button>
    <button id="btnLoadCanvas" type="button">Open project&hellip;</button>
  </div>
  <h1>Atomstack A5 Pro</h1>
  <select id="portSel"></select>
  <button id="btnConnect" class="primary">Connect</button>
  <span id="statePill" class="pill off">disconnected</span>
  <button id="btnGo" class="primary" title="Start the job on the active tab"
  style="margin-left:auto">Start</button>
</header>
<main>
  <nav class="rail">
    <button class="tabbtn railbtn" data-tab="materials"
    title="Material library for etch and cut"><span class="ric">M</span>Materials</button>
    <button class="tabbtn railbtn active" data-tab="design"
    title="Canvas, pieces and position"><span class="ric">&#9638;</span>Design</button>
    <button class="tabbtn railbtn" data-tab="jobs"
    title="G-code, image etching and SVG cut"><span class="ric">&#9654;</span>Jobs</button>
    <button class="tabbtn railbtn" data-tab="machine"
    title="Jog, home, unlock"><span class="ric">&#10022;</span>Machine</button>
    <button class="tabbtn railbtn" data-tab="text"
    title="Engrave or cut text"><span class="ric">A</span>Text</button>
    <button class="tabbtn railbtn" data-tab="setup"
    title="Grid, workspace, backup"><span class="ric">&#9881;</span>Setup</button>
  </nav>
  <div class="pages">
  <div id="tab-design" class="tabpage">
  <div class="workspace">
  <div class="card">
    <h2>Canvas</h2>
    <div class="pos" id="offsetState" style="margin-bottom:10px">no offset &mdash;
    g-code jobs start at board home (front-left)</div>
    <div id="gridWrap">
      <svg id="gridSvg" viewBox="0 0 100 100"></svg>
      <canvas id="pathCanvas"></canvas>
    </div>
    <div class="row zoombar">
      <button id="zoomOut" title="Zoom out">&#8722;</button>
      <span class="pos" id="zoomPct" style="min-width:52px;text-align:center">100%</span>
      <button id="zoomIn" title="Zoom in">+</button>
      <button id="zoomFit" title="Fit the whole board">Fit</button>
    </div>
    <div class="grp">
      <div class="grp-t">Piece offset</div>
      <div class="row">
        <label>Piece W <input type="number" id="pieceW" value="120" min="1"
        > mm</label>
        <label>H <input type="number" id="pieceH" value="90" min="1"
        > mm</label>
        <label>X <input type="number" id="pieceX" value="20" min="0"
        > mm</label>
        <label>Y <input type="number" id="pieceY" value="20" min="0"
        > mm</label>
        <button id="btnApplyOffset" class="primary">Apply piece offset</button>
        <button id="btnClearOffset">Clear offset</button>
        <span class="pos">drag the blue rectangle, or type exact values</span>
      </div>
    </div>
  </div>
  <div class="sidecol">
  <div class="card"><h2>Objects</h2>
    <div class="tree" id="objTree"></div></div>
  <div class="card">
    <h2>Position &amp; status</h2>
    <div class="status" id="statusText">not connected</div>
    <div class="grp" style="margin-top:10px">
      <div class="grp-t">Live position</div>
      <div class="pos">Machine: <span id="mpos">-</span><br>
      Work: <span id="wpos">-</span></div>
    </div>
  </div>

  <div class="card" id="imgPropsCard" style="display:none">
    <h2>Image properties</h2>
      <div class="grp">
        <div class="grp-t">Size &amp; placement</div>
        <div class="row">
          <label>Width <input type="number" id="imgW" value="120" min="5"
          max="400"> mm</label>
          <label>Height <input type="number" id="imgH" value="90" min="5"
          max="400"> mm</label>
          <label><input type="checkbox" id="imgLock" checked> lock aspect</label>
          <label>X <input type="number" id="imgX" value="0" min="0"
          max="400"> mm</label>
          <label>Y <input type="number" id="imgY" value="0" min="0"
          max="400"> mm</label>
          <label>Detail <select id="imgStep">
          <option value="0.5">0.5 mm (fast)</option>
          <option value="0.25">0.25 mm</option>
          <option value="0.15">0.15 mm</option>
          <option value="0.1" selected>0.1 mm (photo)</option></select></label>
        </div>
      </div>
  </div>
  <div class="card">
    <h2>Workpieces</h2>
    <div class="grp" style="margin-top:0">
      <div class="row">
        <button id="btnDrawPiece">Draw piece</button>
        <button id="btnCopyPiece">Copy</button>
        <button id="btnPastePiece">Paste</button>
        <button id="btnDelPiece">Delete</button>
        <button id="btnUndo" disabled title="Ctrl+Z">Undo</button>
        <button id="btnRedo" disabled title="Ctrl+Y">Redo</button>
        <input type="file" id="canvasFile" accept=".json,application/json"
        style="display:none">
        <span class="pos" id="piecesInfo">1 piece</span>
      </div>
      <div class="row">
        <label>Shape
        <select id="pieceShape" title="Outline shape of the selected piece">
          <option value="rect">Rectangle</option>
          <option value="circle">Circle</option>
          <option value="ellipse">Ellipse</option>
          <option value="rrect">Rounded rect</option>
          <option value="diamond">Diamond</option>
          <option value="triangle">Triangle</option>
        </select></label>
        <label id="pieceRLab" style="display:none">Corner R
        <input type="number" id="pieceR" value="5" min="0.5" step="0.5"
        > mm</label>
        <button id="btnCutPiece" title="Cut the selected piece outline using the SVG cut power / feed / passes">Cut outline</button>
        <span class="pos">image etches clip to the piece outline</span>
      </div>
      <div class="row" title="Ctrl-click pieces or image copies in the Objects list to select several">
        <button id="btnAlignL" disabled title="Align the left edges of all selected pieces">Align L</button>
        <button id="btnAlignR" disabled title="Align the right edges of all selected pieces">Align R</button>
        <button id="btnAlignT" disabled title="Align the top edges of all selected pieces">Align T</button>
        <button id="btnAlignB" disabled title="Align the bottom edges of all selected pieces">Align B</button>
        <button id="btnFlipH" disabled title="Mirror the selected image copies left-to-right">Flip H</button>
        <button id="btnFlipV" disabled title="Mirror the selected image copies top-to-bottom">Flip V</button>
      </div>
      <div class="row" title="These values replace the material's settings for this piece only">
        <label><input type="checkbox" id="ovrOn"> Override for this piece</label>
        <label>Etch % <input type="number" id="ovrEp" min="1" max="100" step="5" placeholder="-"></label>
        <label>Etch feed <input type="number" id="ovrEf" min="1" step="100" placeholder="-"></label>
        <label>Cut % <input type="number" id="ovrCp" min="1" max="100" step="5" placeholder="-"></label>
        <label>Cut feed <input type="number" id="ovrCf" min="1" step="50" placeholder="-"></label>
        <label>Cut passes <input type="number" id="ovrCn" min="1" step="1" placeholder="1"></label>
      </div>
    </div>
  </div>
  </div><!-- /sidecol -->
  </div><!-- /workspace -->
  </div><!-- /tab-design -->

  <div id="tab-jobs" class="tabpage" style="display:none">
  <div class="card">
    <div class="subtabbar">
      <button class="subtabbtn active" data-jobtab="gcode">G-code job</button>
      <button class="subtabbtn" data-jobtab="image">Image etching</button>
      <button class="subtabbtn" data-jobtab="svg">SVG cut</button>
    </div>
    <div id="jobtab-gcode" class="jobtabpage">
      <div class="grp" style="margin-top:10px">
        <div class="grp-t">File &amp; transport</div>
        <div class="row">
          <input type="file" id="file" accept=".gcode,.nc,.gco,.txt">
          <button id="btnStart" class="primary" disabled>Start</button>
          <button id="btnPause" disabled>Pause</button>
          <button id="btnResume" disabled>Resume</button>
          <button id="btnClearPath" disabled>Clear path</button>
        </div>
        <div id="fileinfo" style="margin-top:8px">No file loaded</div>
        <div id="pathInfo" class="pos" style="margin-top:4px"></div>
      </div>
      <div class="progress" style="margin-top:10px"><div id="progBar"></div></div>
      <div id="progText" class="pos"></div>
    </div>
    <div id="jobtab-image" class="jobtabpage" style="display:none">
      <div class="row" style="margin-top:10px">
        <input type="file" id="imgFile"
        accept="image/png,image/jpeg,image/gif,image/bmp,image/webp,image/tiff,.png,.jpg,.jpeg,.gif,.bmp,.webp,.tif,.tiff">
        <span id="imgInfo" class="pos">no image loaded</span>
      </div>
      <div style="margin-top:10px"><canvas id="imgPrev" width="2" height="2"
        style="max-width:100%;border:1px solid var(--line);border-radius:8px;
        background:#101318"></canvas></div>
      <div class="grp">
        <div class="grp-t">Tone</div>
        <div class="row">
          <label>Contrast <input type="range" id="imgContrast" min="0" max="100"
          value="25" style="width:110px">
          <span class="pos" id="imgContrastVal">25</span>%</label>
          <label>Bright <input type="range" id="imgBrightness" min="0" max="60"
          value="15" style="width:110px">
          <span class="pos" id="imgBrightnessVal">15</span></label>
          <label>Gamma <input type="number" id="imgGamma" value="1.0" min="0.5"
          max="2.5" step="0.1"></label>
          <label>Black pt <input type="range" id="imgBlack" min="0" max="50"
          value="10" style="width:90px">
          <span class="pos" id="imgBlackVal">10</span>%</label>
          <label>White pt <input type="range" id="imgWhite" min="50" max="100"
          value="100" style="width:90px">
          <span class="pos" id="imgWhiteVal">100</span>%</label>
          <label><input type="checkbox" id="imgInvert" checked>
          invert (etch whites)</label>
        </div>
      </div>
      <div class="grp">
        <div class="grp-t">Background</div>
        <div class="row">
          <label><input type="checkbox" id="imgBgRemove"> remove background</label>
          <label>Tol <input type="range" id="imgBgTol" min="0" max="100"
          value="25" style="width:110px">
          <span class="pos" id="imgBgTolVal">25</span></label>
        </div>
      </div>
      <div class="grp">
        <div class="grp-t">Erase tool</div>
        <div class="row">
          <button id="btnImgErase">Erase tool: off</button>
          <label>Brush <input type="range" id="imgBrush" min="4" max="80"
          value="24" style="width:110px">
          <span class="pos" id="imgBrushVal">24</span> px</label>
          <button id="btnImgMaskClear">Clear erase</button>
          <span class="pos" id="imgMaskInfo"></span>
        </div>
      </div>
      <div class="grp">
        <div class="grp-t">Burn</div>
        <div class="row">
          <label>Power <input type="number" id="imgPower" value="85" min="5"
          max="100"> %</label>
          <label>Feed <input type="number" id="imgFeed" value="1500" min="1"
          > mm/min</label>
          <label><input type="checkbox" id="imgBatch"> etch every copy</label>
          <button id="btnImgPreview">Preview path</button>
          <button id="btnImgReset">Reset values</button>
          <button id="btnImgEtch" class="primary" disabled>Etch image</button>
          <span class="pos" id="imgEst"></span>
        </div>
      </div>
      <details style="margin-top:12px">
      <summary>How it works &amp; tips</summary>
      <div class="pos" style="margin-top:8px">The image is converted to
      grayscale, then run through a tone pipeline (contrast, brightness,
      black/white point, gamma) — the thumbnail shows exactly what will
      burn. Raise the <b>black point</b> to cut faint haze and save time
      (near 50% makes pure line art); raise <b>gamma</b> if mid-tones burn
      too dark on wood. <b>Placement:</b> drag the purple rectangle on the
      grid (or type X/Y) to put the image anywhere — e.g. the upper-right
      corner of a large piece. With a piece offset applied it is measured
      from the piece corner, otherwise from the board home corner.
      <b>Background:</b> tick <b>Remove background</b> to skip the border
      tone automatically (the image's edge pixels define it) and use
      <b>Tol</b> to widen or narrow what counts as background — raise it
      until faint edges around the subject stop burning. For anything the
      automatic pass misses, turn on the <b>erase tool</b> and paint over
      those areas on the thumbnail; erased regions never burn, and
      <b>Clear erase</b> starts over.
      Preview the path before etching.</div>
      </details>
    </div>
    <div id="jobtab-svg" class="jobtabpage" style="display:none">
    <div class="row">
      <button id="btnSvgLoad" type="button">Open SVG…</button>
      <input type="file" id="svgFile" accept=".svg,image/svg+xml"
      style="display:none">
      <span class="pos" id="svgInfo">no SVG loaded</span>
    </div>
    <div class="grp" style="margin-top:10px">
      <div class="grp-t">Cut settings</div>
      <div class="row">
        <label>Width mm <input type="number" id="svgW" value="100" step="1"
        min="1"></label>
        <label>Passes <input type="number" id="svgPasses" value="1" min="1"
        max="9"></label>
        <label>Feed <input type="number" id="svgFeed" value="300" min="1"
        > mm/min</label>
        <label>Power <input type="number" id="svgPower" value="80" min="1"
        max="100"> %</label>
      </div>
    </div>
    <div class="grp">
      <div class="grp-t">Kerf &amp; placement</div>
      <div class="row">
        <label>Kerf <select id="svgKerfDir">
          <option value="in">inside</option>
          <option value="out">outside</option>
          <option value="none">none</option>
        </select>
        <input type="number" id="svgKerf" value="0" step="0.05" min="0"
        max="1"> mm</label>
        <label>At x <input type="number" id="svgX" value="0" step="1"></label>
        <label>y <input type="number" id="svgY" value="0" step="1"></label>
        <button id="btnSvgCut" class="primary" type="button"
        disabled>Cut SVG</button>
        <span class="pos" id="svgEst"></span>
      </div>
    </div>
    <details style="margin-top:12px">
    <summary>How SVG cut works</summary>
    <div class="pos" style="margin-top:8px">Open a vector file and it
    is drawn on the grid in <b>teal</b> exactly where it will cut.
    <b>Width</b> rescales the whole drawing; <b>kerf</b> offsets the
    cut path inside or outside the outline so slide-fit joints come
    out tight (a 5W diode kerf is ~0.15 mm — start at 0.07–0.1 mm per
    side). With <b>etch every copy</b> ticked the same cut is repeated
    on every image copy. Nothing starts until you press
    <b>Cut SVG</b>.</div>
    </details>
    </div>
  </div>

  <div class="card">
    <h2>Log</h2>
    <div id="log"></div>
  </div>
  </div><!-- /tab-jobs -->

  <div id="tab-machine" class="tabpage" style="display:none">

  <div class="card">
    <h2>Manual control</h2>
    <div class="grp" style="margin-top:0">
      <div class="grp-t">Jog</div>
      <div class="row">
        <label>Step <select id="step"><option>0.5</option><option selected>1</option>
        <option>5</option><option>10</option></select> mm</label>
        <label>Feed <input type="number" id="jogFeed" value="1000" min="1"
        max="10000"> mm/min</label>
      </div>
      <div class="grid">
        <span></span><button data-jog="0,1">▲</button><span></span>
        <button data-jog="-1,0">◀</button>
        <span></span>
        <button data-jog="1,0">▶</button>
        <span></span><button data-jog="0,-1">▼</button><span></span>
      </div>
    </div>
    <div class="grp">
      <div class="grp-t">Machine</div>
      <div class="row">
        <button id="btnZero" class="primary">Set home here</button>
        <button id="btnGoHome">Go to home</button>
        <button id="btnUnlock">Unlock ($X)</button>
        <button id="btnReset">Soft reset</button>
        <button id="btnKill" class="danger">Cancel job</button>
      </div>
    </div>
    <div class="grp">
      <div class="grp-t">Workspace &amp; backup</div>
      <div class="row">
        <button id="btnSetup">Workspace setup</button>
        <span id="wsInfo" class="pos"></span>
      </div>
      <div class="row" style="margin-top:8px">
        <button id="btnRestoreSettings">Restore board settings</button>
        <span id="backupInfo" class="pos"></span>
      </div>
    </div>
    <details style="margin-top:12px">
    <summary>Home &amp; backup notes</summary>
    <div class="pos" style="margin-top:8px">Set home here: move the head to the
    front-left corner, then click.<br>
    No endstops &mdash; GRBL can&rsquo;t see the head moved by hand. After moving
    the head manually or restarting the laser, set home again.<br>
    A backup of the board&rsquo;s own settings ($$), plus your saved home
    position, piece offset and grid preferences, is kept in settings.json
    and restored on startup. After a power loss the machine forgets where
    the head is &mdash; jog to your reference corner and set home again;
    the backup only restores the remembered numbers.</div>
    </details>
  </div>

  </div><!-- /tab-machine -->

  <div id="tab-materials" class="tabpage" style="display:none">
  <div class="card">
    <h2>Material</h2>
    <div class="row">
      <label>Material <select id="imgMaterial" style="width:220px"
      title="global: preloads power, feed and detail for image etching and SVG cut"></select></label>
      <span class="pos" id="matReadout">no material selected</span>
    </div>
    <div class="grp" id="matEditor" style="display:none">
      <div class="grp-t" id="matEditorTitle">Material settings</div>
      <div class="row">
        <label>Name <input type="text" id="matName" style="width:130px"
        placeholder="e.g. my oak coaster"></label>
        <label>Note <input type="text" id="matNote" style="width:240px"
        placeholder="optional"></label>
      </div>
      <div class="row"><b style="font-size:12px">Image&nbsp;etch</b>
        <label>Power <input type="number" id="matPower" min="5" max="100"
        value="50"> %</label>
        <label>Feed <input type="number" id="matFeed" min="1"
        value="1500"> mm/min</label>
        <label>Step <input type="number" id="matStep" min="0.05" max="1"
        step="0.05" value="0.25"> mm</label>
      </div>
      <div class="row"><b style="font-size:12px">SVG&nbsp;cut</b>
        <label>Power <input type="number" id="matCutPower" min="5" max="100"
        value="" placeholder="opt"> %</label>
        <label>Feed <input type="number" id="matCutFeed" min="1"
        value="" placeholder="opt"> mm/min</label>
        <label>Passes <input type="number" id="matCutPasses" min="1" max="20"
        value="" placeholder="opt"> ×</label>
      </div>
      <div class="row">
        <button id="matSave" type="button">Save material</button>
        <button id="matDelete" type="button" style="display:none">Delete</button>
        <span class="pos" id="matInfo"></span>
      </div>
    </div>
    <details style="margin-top:12px">
    <summary>What materials do</summary>
    <div class="pos" style="margin-top:8px">Each material carries
    separate <b>Image etch</b> settings (power, feed, line step) and
    <b>SVG cut</b> settings (power, feed, passes) — the same material
    etches and cuts at very different settings. Picking a material
    preloads both; the editable fields apply to the next job
    immediately. G-code jobs use the speeds and powers written in the
    file itself. Built-in materials are never overwritten: tweaking one
    and saving creates a new custom material. Values compiled Oct 2026
    from community charts (bonnycreations.com A5 Pro, lumenlaser.app 5W)
    — always test on scrap first.</div>
    </details>
  </div>

  </div>

  <div id="tab-setup" class="tabpage" style="display:none">
  <div class="card">
    <h2>Etch grid onto the board</h2>
    <div class="grp" style="margin-top:0">
      <div class="grp-t">Grid settings</div>
      <div class="row">
        <label>Spacing <input type="number" id="gridSpacing" value="10" min="1"
        max="50"> mm</label>
        <label>Power <input type="number" id="gridPower" value="20" min="1"
        max="100"> %</label>
        <label>Feed <input type="number" id="gridFeed" value="1500" min="1"
        > mm/min</label>
        <label>Major every <input type="number" id="gridMajor" value="50"
        min="0"> mm</label>
        <label><input type="checkbox" id="gridLabels" checked> Numbers</label>
      </div>
    </div>
    <div class="grp">
      <div class="grp-t">Run</div>
      <div class="row">
        <button id="btnDry">Dry run (laser off)</button>
        <button id="btnTestPatch">Etch test patch</button>
        <button id="btnGrid" class="primary">Etch grid</button>
        <span class="pos" id="gridEst"></span>
      </div>
    </div>
    <details style="margin-top:12px">
    <summary>Notes</summary>
    <div class="pos" style="margin-top:8px">The grid is etched from board home
    (front-left corner): every 10&nbsp;mm, heavier every 50&nbsp;mm, plus a border
    at the measured edges. Set home at the front-left corner first. Use the test
    patch to check how dark the burn is before committing to the full grid.</div>
    </details>
  </div>
  <div class="card">
    <h2>Rotary attachment (mug mode)</h2>
    <div class="grp" style="margin-top:0">
      <div class="grp-t">Attachment</div>
      <div class="row">
        <label>Motor port
        <select id="rotAxis">
          <option value="x" selected>X axis port</option>
          <option value="y">Y axis port</option>
        </select></label>
        <label>Roller dia <input type="number" id="rotRollerD" value="20"
        min="5" step="0.5"> mm</label>
        <label>Steps per roller rev <input type="number" id="rotStepsRev"
        value="3200" min="1" step="1"></label>
      </div>
      <div class="row">
        <label>Cup dia <input type="number" id="rotCupD" value="80" min="10"
        step="1"> mm</label>
        <label>Seam overlap <input type="number" id="rotOverlap" value="2"
        min="0" step="0.5"> mm</label>
        <label><input type="checkbox" id="rotOn"> rotary mode</label>
        <button id="btnRotApply" class="primary">Apply to machine</button>
        <button id="btnRotTest">Test one wrap</button>
        <span class="pos" id="rotStatus"></span>
      </div>
    </div>
    <div class="grp">
      <div class="grp-t">Calibration</div>
      <div class="row">
        <label>Etch a 50 mm line, measured:
        <input type="number" id="rotCal" value="50" min="1" step="0.1"> mm
        </label>
        <button id="btnRotCal">Apply measured correction</button>
      </div>
      <div class="pos">Rotary mode rescales the motor port's steps/mm so one
      step equals one step of cup surface. With rotary mode on, the image
      width is set to the cup circumference + overlap (the unrolled wrap) and
      the other axis indexes line by line as usual. If a wrap comes out
      stretched or squashed, measure a 50 mm test line and enter the measured
      length here &mdash; the steps get rescaled to match. If the object slips
      on the rollers, add rubber bands or a weight inside the cup.</div>
    </div>
  </div>
  </div><!-- /tab-setup -->

  <div id="tab-text" class="tabpage" style="display:none">
  <div class="card">
    <h2>Text</h2>
    <div class="grp" style="margin-top:0">
      <div class="row">
        <label>Text <input type="text" id="txtText" value="Hello"
        style="width:240px"></label>
        <label>Font
        <select id="txtFont" title="Installed TrueType fonts">
          <option value="sans">Sans</option>
          <option value="sans-bold">Sans bold</option>
          <option value="serif">Serif</option>
          <option value="serif-bold">Serif bold</option>
          <option value="mono">Mono</option>
          <option value="mono-bold">Mono bold</option>
        </select></label>
        <label>Size <input type="number" id="txtSize" value="20"
        min="2" max="300" step="1"> mm</label>
      </div>
      <div class="row">
        <label>X <input type="number" id="txtX" value="0" step="5">
        mm</label>
        <label>Y <input type="number" id="txtY" value="0" step="5">
        mm</label>
        <label>Power % <input type="number" id="txtPower" value="80"
        min="1" max="100" step="5"></label>
        <label>Feed <input type="number" id="txtFeed" value="300"
        min="1" step="50"></label>
        <label>Passes <input type="number" id="txtPasses" value="1"
        min="1" step="1"></label>
      </div>
      <div class="row">
        <button id="btnTxtPreview">Preview path</button>
        <button id="btnTxtCut" class="primary">Cut text</button>
        <span class="pos" id="txtInfo">TrueType outlines, flattened and
        Y-flipped for the bed</span>
      </div>
    </div>
  </div>
  </div><!-- /tab-text -->
  </div><!-- /pages -->
</main>
<div id="setupOverlay" style="display:none;position:fixed;inset:0;background:rgba(0,0,0,.65);
 align-items:center;justify-content:center;z-index:10">
 <div class="card" style="max-width:560px;width:92%;max-height:90vh;overflow-y:auto">
   <h2>Workspace setup</h2>
   <div id="setupBody" style="font-size:14px;line-height:1.55"></div>
   <div class="row" style="margin-top:14px" id="setupBtns"></div>
   <div class="row" style="margin-top:10px"><button id="btnSetupClose">Close</button></div>
 </div>
</div>
<script>
const $=id=>document.getElementById(id);
let connected=false, job=null;
function log(msg){const el=$('log');el.textContent+=msg+"\\n";el.scrollTop=el.scrollHeight;
  if(el.textContent.length>8000)el.textContent=el.textContent.slice(-8000);}
async function api(path,body){
  const isGet=(path==='status'||path==='ports'||path==='progress'||path==='workspace'||path==='piece'||path==='pieces'||path==='materials');
  const opt=isGet?{}:{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify(body||{})};
  const r=await fetch('/api/'+path,opt);
  const j=await r.json();
  if(j.error)throw new Error(j.error);
  return j;
}
// Busy guard: disable a button while its command is in flight so extra
// clicks can't queue duplicate instructions. Restores prior disabled state.
function tap(b,fn){
  if(b.dataset.busy)return;
  b.dataset.busy='1';b._wasDis=b.disabled;b.disabled=true;
  Promise.resolve().then(fn).catch(()=>{}).finally(()=>{
    delete b.dataset.busy;b.disabled=!!b._wasDis;});
}
function on(id,fn){const b=$(id);b.onclick=()=>tap(b,fn);}
function setDis(id,v){const b=$(id);if(b&&!b.dataset.busy)b.disabled=v;}
async function refreshPorts(){
  try{const j=await api('ports');const sel=$('portSel');const cur=sel.value;
    sel.innerHTML='';for(const p of j.ports){const o=document.createElement('option');
      o.value=p.device;o.textContent=p.device+(p.description?' — '+p.description:'');
      sel.appendChild(o);}
    if(cur)[...sel.options].forEach(o=>{if(o.value===cur)sel.value=cur;});
  }catch(e){}
}
async function doConnect(){
  const btn=$('btnConnect');
  try{
    if(connected){await api('disconnect');}
    else{await api('connect',{port:$('portSel').value});log('connected to '+$('portSel').value+'. If the laser was restarted or the head moved by hand, set home again.');
      await loadWorkspace();
      matLoad();
      if(!$('wsInfo').dataset.set){setupOpen();}}
  }catch(e){log('connect error: '+e.message);}
  poll();
}
async function poll(){
  try{
    const j=await api('status');
    connected=j.connected;
    const pill=$('statePill');
    pill.className='pill '+(connected?(j.state==='Idle'?'idle':j.state&&j.state.startsWith('Alarm')?'alarm':'run'):'off');
    pill.textContent=connected?(j.state||'?'):'disconnected';
    $('btnConnect').textContent=connected?'Disconnect':'Connect';
    if(j.mpos)$('mpos').textContent=j.mpos.map(v=>v.toFixed(2)).join(', ');
    if(j.wpos)$('wpos').textContent=j.wpos.map(v=>v.toFixed(2)).join(', ');
    if(j.piece_offset!==undefined)updateOffsetState(j.piece_offset);
    headBoard=(connected&&j.wpos)?
      [j.wpos[0]+((j.piece_offset&&j.piece_offset[0])||0),
       j.wpos[1]+((j.piece_offset&&j.piece_offset[1])||0)]:null;
    drawGrid();

    $('statusText').textContent=connected?(j.raw||''):'not connected';
    job=await api('progress');
    const pct=job.total?Math.round(100*job.done/job.total):0;
    $('progBar').style.width=pct+'%';
    $('progText').textContent=job.total?`${job.done}/${job.total} lines (${pct}%)`+
      (job.running?(job.paused?' — paused':' — '+job.line):'')+(job.error?' — '+job.error:''):'';
    setDis('btnStart',!connected||job.running||!fileLoaded);
    setDis('btnPause',!job.running||job.paused);
    setDis('btnResume',!job.running||!job.paused);
  }catch(e){}
  setTimeout(poll,600);
}
let fileLoaded=false;
on('btnConnect',doConnect);
document.querySelectorAll('[data-jog]').forEach(b=>{
  b.onclick=()=>tap(b,async()=>{const[x,y]=b.dataset.jog.split(',').map(Number);
    try{await api('jog',{x,y,step:parseFloat($('step').value),
      feed:parseFloat($('jogFeed').value)});}catch(e){log('jog error: '+e.message);}});
});
on('btnZero',async()=>{try{await api('zero');log('home set at current position');}catch(e){log(e.message);}});
on('btnGoHome',async()=>{try{await api('gotohome');log('moving to home (G0 X0 Y0, laser off)');}catch(e){log(e.message);}});
on('btnUnlock',async()=>{try{const j=await api('unlock');log('unlock: '+j.result);}catch(e){log(e.message);}});
on('btnReset',async()=>{try{await api('reset');log('soft reset sent');}catch(e){log(e.message);}});
on('btnKill',async()=>{try{await api('cancel');log('job cancelled');}catch(e){log(e.message);}});
$('file').onchange=e=>{const f=e.target.files[0];if(!f)return;
  const r=new FileReader();r.onload=()=>{fileLoaded=true;
    $('fileinfo').textContent=f.name+' ('+f.size.toLocaleString()+' bytes)';
    window._gcode=r.result;loadToolpath(r.result);};r.readAsText(f);};
on('btnStart',async()=>{try{await api('start',{gcode:window._gcode});log('job started');}
  catch(e){log('start error: '+e.message);}});
on('btnPause',async()=>{try{await api('pause');}catch(e){}});
on('btnResume',async()=>{try{await api('resume');}catch(e){}});


// ---------- g-code toolpath preview ----------
let toolpath=null, offsetActive=false;
function parseToolpath(text){
  const segs=[];let x=0,y=0,abs=true,unit=1,laser=false,s=0;
  let burnLen=0,travelLen=0,nBurn=0,nTravel=0,truncated=false;
  let sMin=1e9,sMax=-1;
  // Raster jobs at photo detail produce hundreds of thousands of runs
  // (a 100x90mm etch at 0.1mm is ~160k+), so the cap has to be high
  // enough not to silently clip the bottom half of the image.
  const CAP=2000000;
  const lines=String(text).split(/\\r?\\n/);
  // nIdx counts non-comment lines exactly like the server's job lines,
  // so each segment records the job progress index it belongs to and
  // the burn overlay can reveal only what has been etched so far.
  let nIdx=0;
  for(const raw of lines){
    const line=raw.replace(/\\(.*?\\)/g,' ').replace(/;.*$/,'').trim();
    if(!line)continue;
    const li=nIdx++;
    const words=[];const re=/([A-Za-z])\\s*(-?\\d*\\.?\\d+)/g;let m;
    while((m=re.exec(line)))words.push([m[1].toUpperCase(),parseFloat(m[2])]);
    let motion=null,tX=null,tY=null,iX=null,iY=null,sWord=null,g92=false;
    for(const[w,v]of words){
      if(w==='G'){
        if(Math.abs(v-91.1)<1e-9){abs=true;continue;}
        const n=Math.round(v);
        if(n===0||n===1||n===2||n===3)motion=n;
        else if(n===90)abs=true;
        else if(n===91)abs=false;
        else if(n===20)unit=25.4;else if(n===21)unit=1;
        else if(n===92)g92=true;
      }else if(w==='M'){const n=Math.round(v);
        if(n===3||n===4)laser=true;
        else if(n===5)laser=false;
      }else if(w==='S')sWord=v;
      else if(w==='X')tX=v*unit;
      else if(w==='Y')tY=v*unit;
      else if(w==='I')iX=v*unit;
      else if(w==='J')iY=v*unit;
    }
    if(sWord!=null)s=sWord;
    if(g92){if(tX!=null)x=tX;if(tY!=null)y=tY;}
    const burn=laser&&s>0&&motion!==0;
    const push=(nx,ny)=>{
      if(truncated||segs.length>=CAP){truncated=true;return;}
      const len=Math.hypot(nx-x,ny-y);
      if(len<1e-9)return;
      segs.push({x1:x,y1:y,x2:nx,y2:ny,burn:burn,s:burn?s:0,li:li});
      if(burn){burnLen+=len;nBurn++;
        if(s<sMin)sMin=s;if(s>sMax)sMax=s;}
      else{travelLen+=len;nTravel++;}
    };
    if(motion===0||motion===1){
      const nx=(tX!=null)?(abs?tX:x+tX):x;
      const ny=(tY!=null)?(abs?tY:y+tY):y;
      push(nx,ny);x=nx;y=ny;
    }else if(motion===2||motion===3){
      const nx=(tX!=null)?(abs?tX:x+tX):x;
      const ny=(tY!=null)?(abs?tY:y+tY):y;
      const cx=x+(iX||0),cy=y+(iY||0);
      const r=Math.hypot(x-cx,y-cy);
      if(r>1e-9){
        const a0=Math.atan2(y-cy,x-cx);
        const a1=Math.atan2(ny-cy,nx-cx);
        let sweep=motion===3?(a1-a0):(a0-a1);
        sweep=sweep%(Math.PI*2);if(sweep<0)sweep+=Math.PI*2;
        if(sweep<1e-9)sweep=Math.PI*2;
        const n=Math.max(2,Math.min(256,
          Math.ceil(sweep/(2*Math.acos(Math.max(-1,1-0.05/r))))));
        const dir=motion===3?1:-1;
        for(let k=1;k<=n;k++){
          const a=a0+dir*sweep*k/n;
          push(cx+r*Math.cos(a),cy+r*Math.sin(a));
        }
        x=nx;y=ny;
      }else{x=nx;y=ny;}
    }
  }
  if(!segs.length)return null;
  let x0=1e9,y0=1e9,x1=-1e9,y1=-1e9;
  for(const g of segs){
    if(g.x1<x0)x0=g.x1;if(g.y1<y0)y0=g.y1;
    if(g.x2>x1)x1=g.x2;if(g.y2>y1)y1=g.y2;
  }
  return{segs:segs,bbox:[x0,y0,x1,y1],burnLen:burnLen,travelLen:travelLen,
    nBurn:nBurn,nTravel:nTravel,truncated:truncated,
    sMin:nBurn?sMin:0,sMax:nBurn?sMax:0};
}
function loadToolpath(text){
  try{toolpath=parseToolpath(text);}
  catch(e){toolpath=null;log('preview parse error: '+e.message);}
  setDis('btnClearPath',!toolpath);
  updatePathInfo();drawGrid();
}
function updatePathInfo(){
  const el=$('pathInfo');
  if(!toolpath){el.textContent='';return;}
  const t=toolpath,b=t.bbox;
  const w=(b[2]-b[0]).toFixed(1),h=(b[3]-b[1]).toFixed(1);
  const sw=a=>'<span style="display:inline-block;width:11px;height:11px;'+
    'border-radius:2px;background:rgba(40,28,20,'+a+');border:1px solid #555;'+
    'vertical-align:-1px"></span>';
  el.innerHTML=sw(0.25)+sw(0.55)+sw(0.9)+' burn preview'+
    (t.nBurn?' (power S'+Math.round(t.sMin)+'&ndash;S'+Math.round(t.sMax)+
    ', light&thinsp;&rarr;&thinsp;dark = weak&thinsp;&rarr;&thinsp;strong)':'')+
    ': '+t.nBurn+' segments, '+(t.burnLen/1000).toFixed(2)+' m &nbsp; '+
    '<span style="color:#8b93a1">&#9476;&#9476;</span> travel: '+t.nTravel+
    ' &nbsp; size: '+w+' &times; '+h+' mm'+
    (t.truncated?' <b>(preview truncated)</b>':'')+
    (offsetActive?' &mdash; shown at piece offset':'');
}
on('btnClearPath',()=>{toolpath=null;setDis('btnClearPath',true);
  updatePathInfo();drawGrid();});
// map laser power (S value, 0..1000 scale) to a burn look: faint grey at
// low power, near-black scorch at full power, wider kerf at higher power.
// Drawn per-segment on a canvas overlay so repeated passes accumulate darker.
function burnStyle(s){
  const p=Math.max(0,Math.min(1,(s||0)/1000));
  return{r:40,g:28,b:20,a:0.10+0.90*p,w:0.35+0.95*p};
}
function burnCtx(){
  const cv=$('pathCanvas');
  if(!cv||!cv.getContext)return null;
  return cv.getContext('2d');
}
function clearBurnCanvas(){
  const cv=$('pathCanvas');const ctx=burnCtx();
  if(!ctx)return;
  ctx.clearRect(0,0,cv.width||0,cv.height||0);
}
// Row pitch of a raster toolpath: median gap between distinct burn Y
// values. Raster rows sit exactly one `step` apart, so this recovers the
// step in mm without the parser knowing it. 0 = not a raster job.
function burnPitch(){
  const u={};
  for(const g of toolpath.segs)
    if(g.burn)u[Math.round(g.y1*100)/100]=1;
  const ys=Object.keys(u).map(Number).sort((a,b)=>a-b);
  if(ys.length<2)return 0;
  const d=[];
  for(let i=1;i<ys.length;i++)d.push(ys[i]-ys[i-1]);
  d.sort((a,b)=>a-b);
  return d[d.length>>1];
}
function drawBurnCanvas(vx0,vy0,vw,vh,ox,oy,H){
  const cv=$('pathCanvas');const ctx=burnCtx();
  if(!ctx)return;
  const svg=$('gridSvg');
  const box=(svg.getBoundingClientRect)?svg.getBoundingClientRect():
    {width:760,height:570};
  const dpr=(typeof window!=='undefined'&&window.devicePixelRatio)||1;
  const cw=Math.max(1,Math.round((box.width||760)*dpr));
  const ch=Math.max(1,Math.round((box.height||570)*dpr));
  if(cv.width!==cw)cv.width=cw;
  if(cv.height!==ch)cv.height=ch;
  ctx.clearRect(0,0,cw,ch);
  if(!toolpath||!toolpath.segs.length)return;
  const kx=cw/vw,ky=ch/vh;
  const pitch=burnPitch();
  // While a job runs, reveal only the segments already executed, so
  // the overlay shows what has been etched so far instead of the
  // finished picture. Outside a job the full preview stays.
  const cut=(job&&job.running&&typeof job.done==='number')?job.done:Infinity;
  if(pitch>0){
    // Raster job: each screen pixel samples exactly ONE source cell.
    // Painting row-by-row instead merges ~8 matrix rows into every
    // screen pixel at photo detail, and the serpentine mirror shifts
    // odd rows horizontally — so light wedges got overwritten by the
    // dark background of the mirrored neighbour rows and the whole
    // etch read as one uniform haze. Per-pixel inverse mapping makes
    // the preview's tone equal the source's tone exactly.
    let minx=1e9,maxx=-1e9,maxy=-1e9,miny=1e9;
    for(const g of toolpath.segs){
      if(!g.burn)continue; // bbox of the WHOLE job: geometry stays fixed
      if(g.x1+ox<minx)minx=g.x1+ox;
      if(g.x2+ox>maxx)maxx=g.x2+ox;
      if(g.y1+oy<miny)miny=g.y1+oy;
      if(g.y2+oy>maxy)maxy=g.y2+oy;
    }
    const wM=Math.max(pitch,maxx-minx),hM=Math.max(pitch,maxy-miny);
    const colsN=Math.round(wM/pitch),rowsN=Math.round(hM/pitch);
    const cellA=new Map(); // r*colsN+c -> alpha 0..255
    for(const g of toolpath.segs){
      if(!g.burn||g.li>cut)continue;
      const a=Math.round(burnStyle(g.s).a*255);
      const r=Math.max(0,Math.min(rowsN-1,
        Math.round((maxy-(g.y1+oy))/pitch-0.5)));
      const xa=Math.min(g.x1,g.x2)+ox,xb=Math.max(g.x1,g.x2)+ox;
      const ca=Math.round((xa-minx)/pitch),cb=Math.round((xb-minx)/pitch);
      for(let c=Math.max(0,ca);c<Math.min(colsN,cb);c++)cellA.set(r*colsN+c,a);
    }
    const st0=burnStyle(500);
    const img=ctx.createImageData(cw,ch);
    const d=img.data;
    for(let py=0;py<ch;py++){
      const by=H-vy0-py/ky; // board y of this pixel row
      const r=Math.floor((maxy-by)/pitch);
      if(r<0||r>=rowsN)continue;
      let i=py*cw*4;
      for(let px=0;px<cw;px++,i+=4){
        const bx=px/kx+vx0;
        const c=Math.floor((bx-minx)/pitch);
        if(c<0||c>=colsN)continue;
        const a=cellA.get(r*colsN+c);
        if(a){d[i]=st0.r;d[i+1]=st0.g;d[i+2]=st0.b;d[i+3]=a;}
      }
    }
    ctx.putImageData(img,0,0);
    return;
  }
  ctx.lineCap='round';
  for(const g of toolpath.segs){
    if(!g.burn||g.li>cut)continue;
    const st=burnStyle(g.s);
    ctx.strokeStyle='rgba('+st.r+','+st.g+','+st.b+','+st.a.toFixed(3)+')';
    ctx.lineWidth=Math.max(0.7,st.w*kx);
    ctx.beginPath();
    ctx.moveTo((g.x1+ox-vx0)*kx,(H-g.y1-oy-vy0)*ky);
    ctx.lineTo((g.x2+ox-vx0)*kx,(H-g.y2-oy-vy0)*ky);
    ctx.stroke();
  }
}
window.addEventListener('resize',()=>drawGrid());

// ---------- board grid & workpiece ----------
let boardWs=null, headBoard=null, dragging=false, dragOff=[0,0];
let resizing=null; // {h:'tl|tr|bl|br', fx, fy} while a corner is dragged
let draggingImg=false, dragOffImg=[0,0];
// Multi-piece canvas: `piece` always aliases the selected piece so all
// existing offset/placement code keeps working untouched.
let pieces=[{x:20,y:20,w:120,h:90}], actIdx=0;
let piece=pieces[0];
let pieceClip=null, drawMode=false, drawingNew=null, lastBoardPt=null;
// Image copies: each entry is the board-space top-left of one placement
// of the uploaded image. selP/selI hold selected piece/copy indices so
// whole groups can be moved, copied and pasted together.
let imgCopies=[], imgSel=0, selP=new Set(), selI=new Set(), groupDrag=null;
let svgDoc=null, svgLoops=[];
const GPAD=30;
let viewZoom=1;
function gridParams(){return{
  spacing:parseFloat($('gridSpacing').value)||10,
  power_pct:parseFloat($('gridPower').value)||20,
  feed:parseFloat($('gridFeed').value)||1500,
  major_every:parseFloat($('gridMajor').value)||0,
  labels:$('gridLabels').checked};}
function readPieceInputs(){
  const w=Math.max(1,parseFloat($('pieceW').value)||1);
  const h=Math.max(1,parseFloat($('pieceH').value)||1);
  let x=Math.round(parseFloat($('pieceX').value)||0);
  let y=Math.round(parseFloat($('pieceY').value)||0);
  const W=boardWs?boardWs.x_max:1e9,H=boardWs?boardWs.y_max:1e9;
  x=Math.max(0,Math.min(x,Math.max(0,W-1)));
  y=Math.max(0,Math.min(y,Math.max(0,H-1)));
  // keep the pieces list in sync with the boxes, not just the alias
  const sh=($('pieceShape')&&$('pieceShape').value)||'rect';
  const rr=Math.max(0.5,parseFloat($('pieceR').value)||5);
  const prevOv=(actIdx>=0&&actIdx<pieces.length&&pieces[actIdx])?
    (pieces[actIdx].ovr||null):null;
  const p={x,y,w,h,shape:sh,
    r:sh==='rrect'?Math.min(rr,Math.min(w,h)/2):0,ovr:prevOv};
  if(actIdx<0||actIdx>=pieces.length){pieces.push(p);actIdx=pieces.length-1;}
  else pieces[actIdx]=p;
  return p;
}
function syncPieceInputs(){
  if(!piece)return;
  $('pieceW').value=Math.round(piece.w);$('pieceH').value=Math.round(piece.h);
  $('pieceX').value=Math.round(piece.x);$('pieceY').value=Math.round(piece.y);
  const sh=piece.shape||'rect';
  if($('pieceShape'))$('pieceShape').value=sh;
  if($('pieceR'))$('pieceR').value=Math.round((piece.r||5)*10)/10;
  const rl=$('pieceRLab');if(rl)rl.style.display=sh==='rrect'?'':'none';
  const o=piece.ovr||null;
  if($('ovrOn'))$('ovrOn').checked=!!o;
  if($('ovrEp'))$('ovrEp').value=o&&o.ep!=null?o.ep:'';
  if($('ovrEf'))$('ovrEf').value=o&&o.ef!=null?o.ef:'';
  if($('ovrCp'))$('ovrCp').value=o&&o.cp!=null?o.cp:'';
  if($('ovrCf'))$('ovrCf').value=o&&o.cf!=null?o.cf:'';
  if($('ovrCn'))$('ovrCn').value=o&&o.cn!=null?o.cn:'';
}
// ---- multi-piece canvas helpers ----
function setAct(i){
  if(!pieces.length){piece=null;actIdx=-1;updPiecesInfo();drawGrid();
    savePieces();return;}
  actIdx=Math.max(0,Math.min(i,pieces.length-1));
  piece=pieces[actIdx];syncPieceInputs();updPiecesInfo();drawGrid();
  savePieces();
}
function updPiecesInfo(){
  const el=$('piecesInfo');if(!el)return;
  el.textContent=pieces.length+' piece'+(pieces.length>1?'s':'')+
    ' · '+(imgName?imgCopies.length+' image '+
    (imgCopies.length>1?'copies':'copy'):'no image yet');
  const d=$('btnDelPiece');if(d)d.disabled=false;
  const many=selP.size>1;
  ['btnAlignL','btnAlignR','btnAlignT','btnAlignB'].forEach(id=>{
    const b=$(id);if(b)b.disabled=!many;});
  const anyI=selI.size>0;
  ['btnFlipH','btnFlipV'].forEach(id=>{
    const b=$(id);if(b)b.disabled=!anyI;});
}
function savePieces(){
  try{api('pieces',{pieces:pieces.map(p=>({x:p.x,y:p.y,w:p.w,h:p.h,
    shape:p.shape||'rect',r:p.r||0,ovr:p.ovr||null})),
    imgCopies:imgCopies.map(c=>({x:c.x,y:c.y,mx:!!c.mx,my:!!c.my}))})
    .catch(()=>{});}catch(e){}
}
// ---- undo / redo: snapshot the layout before each edit ----
let undoStack=[],redoStack=[],editFocus=null,dragUndoSnap=null;
function snapState(){return JSON.stringify({
  p:pieces.map(q=>({x:q.x,y:q.y,w:q.w,h:q.h,
    shape:q.shape||'rect',r:q.r||0,ovr:q.ovr||null})),
  c:imgCopies.map(q=>({x:q.x,y:q.y,mx:!!q.mx,my:!!q.my})),a:actIdx,s:imgSel});}
function pushUndo(s){undoStack.push(s);
  if(undoStack.length>60)undoStack.shift();
  redoStack.length=0;updUndoBtns();}
function pushUndoNow(){pushUndo(snapState());}
function applySnap(js){const o=JSON.parse(js);
  pieces.splice(0,pieces.length);
  o.p.forEach(q=>pieces.push({x:q.x,y:q.y,w:q.w,h:q.h,
    shape:q.shape||'rect',r:q.r||0,ovr:q.ovr||null}));
  imgCopies.splice(0,imgCopies.length);
  o.c.forEach(q=>imgCopies.push({x:q.x,y:q.y,mx:!!q.mx,my:!!q.my}));
  actIdx=pieces.length?Math.max(0,Math.min(o.a,pieces.length-1)):-1;
  imgSel=imgCopies.length?Math.max(0,Math.min(o.s,imgCopies.length-1)):0;
  piece=pieces.length?pieces[actIdx]:null;
  selP.clear();selI.clear();
  syncPieceInputs();if(imgName)syncImgInputs();
  updPiecesInfo();drawGrid();savePieces();}
function doUndo(){if(!undoStack.length)return;
  redoStack.push(snapState());applySnap(undoStack.pop());updUndoBtns();}
function doRedo(){if(!redoStack.length)return;
  undoStack.push(snapState());applySnap(redoStack.pop());updUndoBtns();}
function updUndoBtns(){const u=$('btnUndo'),r=$('btnRedo');
  if(u)u.disabled=!undoStack.length;
  if(r)r.disabled=!redoStack.length;}
// text-box edits: remember the state on focus, commit it on change
['pieceW','pieceH','pieceX','pieceY','imgX','imgY'].forEach(id=>{
  $(id).onfocus=()=>{editFocus=snapState();};
  $(id).onchange=()=>{
    if(editFocus&&editFocus!==snapState())pushUndo(editFocus);
    editFocus=null;};
});
// ---- object tree (left of the workspace grid) ----
// Shows every workpiece; an uploaded image appears as a child of the
// piece it sits on (its top-left falls inside the piece rectangle).
// Copies not on any piece are grouped under "Images off-piece".
function pieceOfImg(c){
  for(let i=0;i<pieces.length;i++){const p=pieces[i];
    if(c.x>=p.x-1&&c.x<=p.x+p.w+1&&c.y>=p.y-1&&c.y<=p.y+p.h+1)return i;}
  return -1;}
function renderTree(){
  const t=$('objTree');if(!t)return;
  const kids=[];  // piece index -> array of image copy indices
  pieces.forEach((p,i)=>kids[i]=[]);
  const off=[];
  if(imgName)imgCopies.forEach((c,i)=>{
    const pi=pieceOfImg(c);
    if(pi>=0)kids[pi].push(i);else off.push(i);});
  let s='<div class="tree-t">Objects</div>';
  const row=(kind,i,label,sel)=>
    '<div class="tnode'+(kind==='i'?' child':'')+
    (sel?' sel':'')+'" data-kind="'+kind+'" data-i="'+i+
    '" title="'+label.replace(/"/g,'&quot;')+'">'+label+'</div>';
  pieces.forEach((p,i)=>{
    const sel=selP.has(i)||(selP.size===0&&selI.size>0&&
      kids[i].some(j=>selI.has(j)));
    const shp=(p.shape&&p.shape!=='rect')?
      ' '+(p.shape==='rrect'?'rounded':p.shape):'';
    s+=row('p',i,'▸ Piece '+(i+1)+shp+
      (p.ovr?' <span class="tdim">ovr</span>':'')+
      ' <span class="tdim">'+Math.round(p.w)+'×'+Math.round(p.h)+
      '</span>',sel);
    kids[i].forEach(j=>{
      s+=row('i',j,'🖼 image copy '+(j+1)+
        ((imgCopies[j].mx)?' ⇄':'')+((imgCopies[j].my)?' ⇅':''),
        selI.has(j));});});
  if(off.length){
    s+=row('p',-1,'🖼 Images off-piece <span class="tdim">'+
      off.length+'</span>',selI.size>0&&off.some(j=>selI.has(j)));
    off.forEach(j=>{
      s+=row('i',j,'🖼 image copy '+(j+1)+
        ((imgCopies[j].mx)?' ⇄':'')+((imgCopies[j].my)?' ⇅':''),
        selI.has(j));});}
  t.innerHTML=s;}
// Click a tree row: piece -> select the piece; image -> select the
// copy; ctrl-click a piece -> piece plus every image copy on it.
function treeClick(kind,i,ctrl){
  if(kind==='p'){
    if(i<0)return;               // header row for off-piece images
    if(ctrl){
      selP.add(i);setAct(i);
      imgCopies.forEach((c,j)=>{if(pieceOfImg(c)===i)selI.add(j);});
      const first=imgCopies.findIndex(c=>pieceOfImg(c)===i);
      if(first>=0)imgSel=first;
    }else{
      selP.clear();selI.clear();selP.add(i);setAct(i);}
  }else{
    if(ctrl){selI.add(i);imgSel=i;}
    else{selP.clear();selI.clear();selI.add(i);imgSel=i;}
    syncImgInputs();
  }
  drawGrid();}
$('objTree').addEventListener('click',ev=>{
  const n=ev.target.closest('.tnode');if(!n)return;
  treeClick(n.dataset.kind,parseInt(n.dataset.i,10),
    !!(ev.ctrlKey||ev.metaKey));});
// ---- work items: board<->work conversions, selection, group ops ----
function boardFromWork(x,y){
  const ox=offsetActive&&piece?piece.x:0,oy=offsetActive&&piece?piece.y:0;
  return[Math.round((x+ox)*10)/10,Math.round((y+oy)*10)/10];}
function workFromBoard(x,y){
  const ox=offsetActive&&piece?piece.x:0,oy=offsetActive&&piece?piece.y:0;
  return[Math.round((x-ox)*10)/10,Math.round((y-oy)*10)/10];}
function imgSize(){return{w:parseFloat($('imgW').value)||0,
  h:parseFloat($('imgH').value)||0};}
// The X/Y boxes always show the selected copy, in work coordinates.
function syncImgInputs(){
  const c=imgCopies[imgSel];if(!c)return;
  const p=workFromBoard(c.x,c.y);
  $('imgX').value=p[0];$('imgY').value=p[1];}
function writeImgInputsToSel(){
  const c=imgCopies[imgSel];if(!c)return;
  const p=boardFromWork(parseFloat($('imgX').value)||0,
    parseFloat($('imgY').value)||0);
  c.x=p[0];c.y=p[1];}
// Press an item: plain click selects it alone; shift-click toggles it
// into/out of the group; clicking inside an existing group keeps the
// whole group selected so it can be dragged together.
function pressSelect(kind,i,ev){
  if(ev&&(ev.shiftKey||ev.ctrlKey||ev.metaKey)){
    if(kind==='p'){if(selP.has(i))selP.delete(i);else selP.add(i);}
    else{if(selI.has(i))selI.delete(i);else selI.add(i);imgSel=i;}
  }else{
    const s=kind==='p'?selP:selI;
    const inGroup=s.has(i)&&(selP.size+selI.size>1);
    if(!inGroup){
      selP.clear();selI.clear();
      if(kind==='p')selP.add(i);else{selI.add(i);imgSel=i;}
    }}
  syncImgInputs();drawGrid();}
function startGroupDrag(p,ev){
  const items=[];
  for(const i of selP){const q=pieces[i];
    items.push({o:q,x:q.x,y:q.y,w:q.w,h:q.h});}
  for(const i of selI){const c=imgCopies[i];const sz=imgSize();
    items.push({o:c,x:c.x,y:c.y,w:sz.w,h:sz.h});}
  groupDrag={bx:p[0],by:p[1],items:items};
  dragUndoSnap=snapState();
  if(ev)ev.preventDefault();}
function copySelection(){
  const items=[];let ax=0,ay=0;
  if(selP.size){const p=pieces[selP.values().next().value];ax=p.x;ay=p.y;}
  else if(selI.size){const c=imgCopies[selI.values().next().value];
    ax=c.x;ay=c.y;}
  else if(piece){ax=piece.x;ay=piece.y;
    items.push({kind:'p',dx:0,dy:0,w:piece.w,h:piece.h,
      shape:piece.shape||'rect',r:piece.r||0});}
  for(const i of selP){const p=pieces[i];
    items.push({kind:'p',dx:p.x-ax,dy:p.y-ay,w:p.w,h:p.h,
      shape:p.shape||'rect',r:p.r||0});}
  for(const i of selI){const c=imgCopies[i];
    items.push({kind:'i',dx:c.x-ax,dy:c.y-ay,mx:!!c.mx,my:!!c.my});}
  pieceClip={items:items};
  log('copied '+items.length+' item(s) — Ctrl+V or Paste to place');}
// Paste the clipboard group with its anchor point at (x,y), clamped.
function pasteClipAt(x,y){
  if(!pieceClip||!pieceClip.items||!pieceClip.items.length)return;
  pushUndoNow();
  const nP=[],nI=[];
  for(const it of pieceClip.items){
    const sz=it.kind==='p'?{w:it.w,h:it.h}:imgSize();
    let px=Math.max(0,Math.round(x+it.dx)),
        py=Math.max(0,Math.round(y+it.dy));
    if(boardWs){
      px=Math.min(px,Math.max(0,boardWs.x_max-sz.w));
      py=Math.min(py,Math.max(0,boardWs.y_max-sz.h));}
    if(it.kind==='p'){pieces.push({x:px,y:py,w:it.w,h:it.h,
      shape:it.shape||'rect',r:it.r||0});
      nP.push(pieces.length-1);}
    else{imgCopies.push({x:px,y:py,mx:!!it.mx,my:!!it.my});
      nI.push(imgCopies.length-1);}}
  selP=new Set(nP);selI=new Set(nI);
  if(nI.length)imgSel=nI[nI.length-1];
  if(nP.length){actIdx=nP[0];piece=pieces[actIdx];syncPieceInputs();}
  syncImgInputs();updPiecesInfo();drawGrid();savePieces();}
function updateOffsetState(po){
  offsetActive=!!(po&&po.length>=2);
  const el=$('offsetState');
  if(po&&po.length>=2){
    el.textContent='piece offset ACTIVE: ('+fmt1(po[0])+', '+fmt1(po[1])+
      ') — g-code (0,0) is the piece corner';
    el.style.color='var(--warn)';
  }else{
    el.textContent='no offset — g-code jobs start at board home (front-left)';
    el.style.color='var(--dim)';
  }
}
function svgToBoard(ev){
  const svg=$('gridSvg');
  const pt=svg.createSVGPoint();pt.x=ev.clientX;pt.y=ev.clientY;
  const m=svg.getScreenCTM();if(!m)return[0,0];
  const p=pt.matrixTransform(m.inverse());
  return[p.x,(boardWs?boardWs.y_max:0)-p.y];
}
// SVG tag for a piece outline in board space (H = board height, the
// y-flip happens here). Every shape keeps its x/y/w/h bounding box, so
// placement, drag and the resize handles work for all shapes.
function pieceShapeTag(pc,H,attr,fill,stroke,sw,op,dash){
  const px=pc.x,py=H-pc.y-pc.h;
  const sh=pc.shape||'rect';
  const common=' '+attr+' fill="'+fill+'" stroke="'+stroke+
    '" stroke-width="'+sw+'" opacity="'+op+
    (dash?'" stroke-dasharray="'+dash:'')+
    '" style="cursor:grab"';
  if(sh==='circle'||sh==='ellipse'){
    const cx=(px+pc.w/2).toFixed(2),cy=(py+pc.h/2).toFixed(2);
    if(sh==='circle')
      return '<circle'+common+' cx="'+cx+'" cy="'+cy+'" r="'+
        (Math.min(pc.w,pc.h)/2).toFixed(2)+'"/>';
    return '<ellipse'+common+' cx="'+cx+'" cy="'+cy+'" rx="'+
      (pc.w/2).toFixed(2)+'" ry="'+(pc.h/2).toFixed(2)+'"/>';
  }
  if(sh==='diamond'||sh==='triangle'){
    const cx=(px+pc.w/2).toFixed(2),cy=(py+pc.h/2).toFixed(2);
    const tp=py.toFixed(2),bt=(py+pc.h).toFixed(2);
    const lf=px.toFixed(2),rt=(px+pc.w).toFixed(2);
    const pts=(sh==='diamond')
      ?cx+','+tp+' '+rt+','+cy+' '+cx+','+bt+' '+lf+','+cy
      :cx+','+tp+' '+rt+','+bt+' '+lf+','+bt;
    return '<polygon'+common+' points="'+pts+'"/>';
  }
  const rx=(sh==='rrect'&&pc.r>0)?' rx="'+(Math.round(pc.r*100)/100)+
    '"':'';
  return '<rect'+common+' x="'+px+'" y="'+py+'" width="'+pc.w+
    '" height="'+pc.h+'"'+rx+'/>';
}
function drawGrid(){
  const svg=$('gridSvg');
  if(!boardWs||!boardWs.x_max){
    renderTree();
    svg.setAttribute('viewBox','0 0 100 100');
    svg.innerHTML='<text x="8" y="50" font-size="11" fill="#9aa4b2">'+
      'Run Workspace setup first — the grid covers the measured area.</text>';
    clearBurnCanvas();
    return;
  }
  const W=boardWs.x_max,H=boardWs.y_max;
  const sp=Math.max(1,Math.min(50,parseFloat($('gridSpacing').value)||10));
  const mj=parseFloat($('gridMajor').value)||0;
  const ox=offsetActive&&piece?piece.x:0, oy=offsetActive&&piece?piece.y:0;
  let vx0=-GPAD,vy0=-GPAD,vw=W+2*GPAD,vh=H+2*GPAD;
  if(toolpath&&toolpath.segs.length){
    let minx=1e9,miny=1e9,maxx=-1e9,maxy=-1e9;
    for(const g of toolpath.segs){
      if(g.x1+ox<minx)minx=g.x1+ox;
      if(g.y1+oy<miny)miny=g.y1+oy;
      if(g.x2+ox>maxx)maxx=g.x2+ox;
      if(g.y2+oy>maxy)maxy=g.y2+oy;
    }
    vx0=Math.min(vx0,minx-GPAD);
    vy0=Math.min(vy0,(H-maxy)-GPAD);
    vw=Math.max(vw,(maxx+GPAD)-vx0);
    vh=Math.max(vh,(H-miny)+GPAD-vy0);
  }
  if(viewZoom!==1){
    const cx=vx0+vw/2,cy=vy0+vh/2;
    vw/=viewZoom;vh/=viewZoom;vx0=cx-vw/2;vy0=cy-vh/2;
  }
  svg.setAttribute('viewBox',vx0+' '+vy0+' '+vw+' '+vh);
  let s='<rect x="0" y="0" width="'+W+'" height="'+H+
    '" fill="#d8c49e" stroke="#8f7f61" stroke-width="1"/>';
  let x,y;
  for(x=0;x<=W+1e-6;x+=sp){
    const isM=mj>0&&Math.abs(x/mj-Math.round(x/mj))<1e-6;
    s+='<line x1="'+x+'" y1="0" x2="'+x+'" y2="'+H+
      '" stroke="'+(isM?'#96835f':'#c3b28c')+'" stroke-width="'+(isM?0.9:0.4)+'"/>';
  }
  for(y=0;y<=H+1e-6;y+=sp){
    const isM=mj>0&&Math.abs(y/mj-Math.round(y/mj))<1e-6;
    s+='<line x1="0" y1="'+(H-y)+'" x2="'+W+'" y2="'+(H-y)+
      '" stroke="'+(isM?'#96835f':'#c3b28c')+'" stroke-width="'+(isM?0.9:0.4)+'"/>';
  }
  // coordinate numbers etched just inside the border (mirrors the burn)
  if($('gridLabels').checked&&mj>0){
    for(x=mj;x<=W+1e-6;x+=mj)
      s+='<text x="'+x+'" y="'+(H-4)+'" font-size="7" fill="#6f6248" '+
        'text-anchor="middle">'+Math.round(x)+'</text>';
    for(y=mj;y<=H+1e-6;y+=mj)
      s+='<text x="3" y="'+(H-y+2.5)+'" font-size="7" fill="#6f6248">'+
        Math.round(y)+'</text>';
  }
  // rulers: fixed-thickness bands on the top and left margins (like
  // Atomstack Studio); a tick per grid spacing, a number every 50 mm.
  const band=16/viewZoom,tk=band*0.4,f=1/viewZoom;
  s+='<rect x="'+vx0+'" y="'+vy0+'" width="'+vw+'" height="'+band+
    '" fill="#171a20"/>';
  s+='<rect x="'+vx0+'" y="'+vy0+'" width="'+band+'" height="'+vh+
    '" fill="#171a20"/>';
  for(x=0;x<=W+1e-6;x+=sp){
    const big=Math.abs(x/50-Math.round(x/50))<1e-6;
    s+='<line x1="'+x+'" y1="'+(vy0+band)+'" x2="'+x+'" y2="'+
      (vy0+band-(big?tk:tk*0.55))+'" stroke="#6b7484" '+
      'stroke-width="'+(0.5*f)+'"/>';
    if(big)s+='<text x="'+x+'" y="'+(vy0+band-tk-2*f)+'" font-size="'+
      (8*f)+'" fill="#9aa4b2" text-anchor="middle">'+Math.round(x)+
      '</text>';
  }
  for(y=0;y<=H+1e-6;y+=sp){
    const big=Math.abs(y/50-Math.round(y/50))<1e-6;
    s+='<line x1="'+(vx0+band)+'" y1="'+(H-y)+'" x2="'+
      (vx0+band-(big?tk:tk*0.55))+'" y2="'+(H-y)+'" stroke="#6b7484" '+
      'stroke-width="'+(0.5*f)+'"/>';
    if(big)s+='<text transform="rotate(-90 '+(vx0+band-tk-2*f)+' '+
      (H-y)+')" x="'+(vx0+band-tk-2*f)+'" y="'+(H-y)+'" font-size="'+
      (8*f)+'" fill="#9aa4b2" text-anchor="middle">'+Math.round(y)+
      '</text>';
  }
  // head marker in board coordinates (y flipped: svg y grows downward)
  if(headBoard&&headBoard[0]>=-2&&headBoard[1]>=-2&&
     headBoard[0]<=W+2&&headBoard[1]<=H+2){
    const hx=headBoard[0],hy=H-headBoard[1];
    s+='<line x1="'+(hx-6)+'" y1="'+hy+'" x2="'+(hx+6)+'" y2="'+hy+
      '" stroke="#ef4444" stroke-width="1"/>';
    s+='<line x1="'+hx+'" y1="'+(hy-6)+'" x2="'+hx+'" y2="'+(hy+6)+
      '" stroke="#ef4444" stroke-width="1"/>';
    s+='<circle cx="'+hx+'" cy="'+hy+'" r="2.5" fill="#ef4444"/>';
  }
  // g-code toolpath preview: travel stays in the svg (grey dashed);
  // burn marks go to the canvas overlay so passes accumulate darker.
  // Raster jobs skipped: ~900 dashed travel lines (one per row) alias
  // into horizontal stripes that visually cut the etch into bands and
  // break the tone gradient; the canvas burn layer already shows it all.
  const pit=(toolpath&&toolpath.segs.length)?burnPitch():0;
  const cut=(job&&job.running&&typeof job.done==='number')?job.done:Infinity;
  if(toolpath&&toolpath.segs.length&&!(pit>0&&pit<0.5)){
    let dTravel='';
    for(const g of toolpath.segs){
      if(g.burn||g.li>cut)continue;
      dTravel+='M'+(g.x1+ox).toFixed(2)+' '+(H-g.y1-oy).toFixed(2)+
        'L'+(g.x2+ox).toFixed(2)+' '+(H-g.y2-oy).toFixed(2);
    }
    if(dTravel)s+='<path d="'+dTravel+'" fill="none" stroke="#5b6472" '+
      'stroke-width="0.3" stroke-dasharray="1.5 1.5" opacity="0.8"/>';
  }
  drawBurnCanvas(vx0,vy0,vw,vh,ox,oy,H);
  // workpiece rectangles: every piece is drawn; the selected one gets
  // the label and corner handles. Click/drag any piece to move it,
  // drag a corner of the selected one to resize.
  const hs=Math.max(3,Math.min(12,(W+H)*0.012));
  pieces.forEach((pc,i)=>{
    const isA=i===actIdx;
    const px=pc.x,py=H-pc.y-pc.h;
    s+=pieceShapeTag(pc,H,isA?'id="pieceRect"':'class="pc" data-i="'+i+
      '"','rgba(59,130,246,'+(isA?'.16)':'.06')+'','#3b82f6',
      isA?1.4:0.8,isA?1:0.75);
    if(isA){
      s+='<text x="'+px+'" y="'+(py-4)+'" font-size="10" fill="#3b82f6">'+
        Math.round(pc.w)+'×'+Math.round(pc.h)+' @ ('+
        Math.round(pc.x)+','+Math.round(pc.y)+')</text>';
      for(const[h,hx,hy]of[['tl',px,py],['tr',px+pc.w,py],
          ['bl',px,py+pc.h],['br',px+pc.w,py+pc.h]])
        s+='<rect class="ph" data-h="'+h+'" x="'+(hx-hs/2).toFixed(2)+
          '" y="'+(hy-hs/2).toFixed(2)+'" width="'+hs.toFixed(2)+
          '" height="'+hs.toFixed(2)+'" rx="'+(hs*0.2).toFixed(2)+'" '+
          'fill="#fff" stroke="#3b82f6" stroke-width="'+(hs*0.16).toFixed(2)+
          '" style="cursor:'+((h==='tl'||h==='br')?'nwse':'nesw')+
          '-resize"/>';
    }
    if(selP.has(i)&&!isA)
      s+=pieceShapeTag(pc,H,'','none','#e2e8f0',1,0.9,'3 2');
  });
  if(drawingNew){
    const dn={x:drawingNew.x,y:drawingNew.y,w:drawingNew.w,
      h:drawingNew.h,shape:($('pieceShape')&&$('pieceShape').value)||
      'rect',r:0};
    s+=pieceShapeTag(dn,H,'','rgba(255,255,255,.08)','#fff',0.8,1,
      '4 3');}
  // image copies: every placement is drawn; the selected one gets the
  // label. Drag any copy to move it (together with its group if more
  // than one item is selected).
  if(imgName&&imgCopies.length){
    const sz=imgSize();
    imgCopies.forEach((c,i)=>{
      const isA=i===imgSel;
      const ix=c.x,iy=H-c.y-sz.h;
      s+='<rect class="ic" data-i="'+i+'" x="'+ix+'" y="'+iy+
        '" width="'+sz.w+'" height="'+sz.h+
        '" fill="rgba(168,85,247,'+(isA?'.14':'.07')+'" stroke="#a855f7" '+
        'stroke-width="'+(isA?1.4:0.8)+'" stroke-dasharray="5 3" '+
        'opacity="'+(isA?1:0.7)+'" style="cursor:grab"/>';
      if(isA)s+='<text x="'+ix+'" y="'+(iy-4)+'" font-size="10" '+
        'fill="#a855f7">image '+Math.round(sz.w)+'×'+Math.round(sz.h)+
        ' @ ('+Math.round(c.x)+','+Math.round(c.y)+
        ')'+(c.mx?' ⇄':'')+(c.my?' ⇅':'')+'</text>';
      if(selI.has(i)&&!isA)
        s+='<rect x="'+ix+'" y="'+iy+'" width="'+sz.w+'" height="'+
          sz.h+'" fill="none" stroke="#e2e8f0" stroke-width="1" '+
          'stroke-dasharray="3 2"/>';
    });
  }
  // SVG cut preview: teal outlines in machine work space, flipped to
  // board space and shifted by the active piece offset like everything
  // else drawn from work coordinates.
  if(svgLoops&&svgLoops.length){
    for(const lp of svgLoops){
      let d='';
      lp.pts.forEach((p,i)=>{
        d+=(i?'L':'M')+(p[0]+ox).toFixed(2)+' '+(H-(p[1]+oy)).toFixed(2);
      });
      if(lp.closed)d+='Z';
      s+='<path d="'+d+'" fill="none" stroke="#22d3ee" '+
        'stroke-width="0.6" opacity="0.9"/>';
    }
  }
  svg.innerHTML=s;
  const pr=$('pieceRect');
  pr.addEventListener('pointerdown',ev=>{
    if(drawMode)return;
    ev.stopPropagation();
    pressSelect('p',actIdx,ev);
    startGroupDrag(svgToBoard(ev),ev);
  });
  document.querySelectorAll('.pc').forEach(el=>{
    el.addEventListener('pointerdown',ev=>{
      if(drawMode)return;
      ev.stopPropagation();
      const i=parseInt(el.dataset.i,10);
      setAct(i);
      pressSelect('p',i,ev);
      startGroupDrag(svgToBoard(ev),ev);
    });
  });
  document.querySelectorAll('.ic').forEach(el=>{
    el.addEventListener('pointerdown',ev=>{
      ev.stopPropagation();
      pressSelect('i',parseInt(el.dataset.i,10),ev);
      startGroupDrag(svgToBoard(ev),ev);
    });
  });
  document.querySelectorAll('.ph').forEach(el=>{
    el.addEventListener('pointerdown',ev=>{
      ev.stopPropagation();
      const h=el.dataset.h;
      // the opposite corner stays pinned while this one is dragged
      resizing={h:h,fx:h[1]==='l'?piece.x+piece.w:piece.x,
                     fy:h[1]==='t'?piece.y+piece.h:piece.y};
      dragUndoSnap=snapState();
      ev.preventDefault();
    });
  });
  renderTree();
}
window.addEventListener('pointermove',ev=>{
  if(boardWs)lastBoardPt=svgToBoard(ev);
  if(drawingNew&&boardWs){
    const p=svgToBoard(ev);
    const x=Math.max(0,Math.min(p[0],boardWs.x_max));
    const y=Math.max(0,Math.min(p[1],boardWs.y_max));
    drawingNew={x0:drawingNew.x0,y0:drawingNew.y0,
      x:Math.min(drawingNew.x0,x),y:Math.min(drawingNew.y0,y),
      w:Math.abs(drawingNew.x0-x),h:Math.abs(drawingNew.y0-y)};
    drawGrid();
    return;
  }
  if(groupDrag&&boardWs){
    // move every selected item by the same delta, keeping the group
    // spacing fixed and clamping each item inside the board
    const p=svgToBoard(ev);
    const dx=p[0]-groupDrag.bx,dy=p[1]-groupDrag.by;
    for(const it of groupDrag.items){
      it.o.x=Math.max(0,Math.min(Math.round(it.x+dx),
        Math.max(0,boardWs.x_max-it.w)));
      it.o.y=Math.max(0,Math.min(Math.round(it.y+dy),
        Math.max(0,boardWs.y_max-it.h)));}
    drawGrid();
    return;
  }
  if(resizing&&boardWs){
    const p=svgToBoard(ev);
    const fx=resizing.fx,fy=resizing.fy;
    const x=Math.max(0,Math.min(p[0],boardWs.x_max));
    const y=Math.max(0,Math.min(p[1],boardWs.y_max));
    let nx=Math.min(fx,x),ny=Math.min(fy,y);
    let nw=Math.max(1,Math.abs(fx-x)),nh=Math.max(1,Math.abs(fy-y));
    if(nx<0){nw=Math.max(1,nw+nx);nx=0;}
    if(ny<0){nh=Math.max(1,nh+ny);ny=0;}
    if(nx+nw>boardWs.x_max)nw=Math.max(1,boardWs.x_max-nx);
    if(ny+nh>boardWs.y_max)nh=Math.max(1,boardWs.y_max-ny);
    piece.x=Math.round(nx);piece.y=Math.round(ny);
    piece.w=Math.round(nw);piece.h=Math.round(nh);
    syncPieceInputs();drawGrid();
    return;
  }
});
window.addEventListener('pointerup',()=>{
  if(dragUndoSnap){
    if(dragUndoSnap!==snapState())pushUndo(dragUndoSnap);
    dragUndoSnap=null;}
  if(groupDrag){
    groupDrag=null;
    if(imgName&&selI.size){syncImgInputs();refreshImgPreview();}
    savePieces();
  }
  if(drawingNew){
    const d=drawingNew;drawingNew=null;
    if(d.w>=2&&d.h>=2){
      pushUndoNow();
      const nsh=($('pieceShape')&&$('pieceShape').value)||'rect';
      let nw=Math.round(d.w),nh=Math.round(d.h);
      if(nsh==='circle'){const m=Math.max(nw,nh);nw=m;nh=m;}
      const nrr=Math.max(0.5,parseFloat($('pieceR').value)||5);
      pieces.push({x:Math.round(d.x),y:Math.round(d.y),
        w:nw,h:nh,shape:nsh,
        r:nsh==='rrect'?Math.min(nrr,Math.min(nw,nh)/2):0});
      // one piece per press: fall back to the selection tool
      drawMode=false;
      $('btnDrawPiece').textContent='Draw piece';
      $('btnDrawPiece').className='';
      setAct(pieces.length-1);
      return;}
    drawGrid();
  }
  dragging=false;resizing=null;
});
// draw mode: press on empty board and drag diagonally, Word-style.
// Pressing on empty board without draw mode clears the selection.
$('gridSvg').addEventListener('pointerdown',ev=>{
  if(!boardWs)return;
  if(drawMode){
    const p=svgToBoard(ev);
    drawingNew={x0:p[0],y0:p[1],x:p[0],y:p[1],w:0,h:0};
    ev.preventDefault();
  }else if(selP.size||selI.size){
    selP.clear();selI.clear();drawGrid();}
});
window.addEventListener('keydown',ev=>{
  const tag=(ev.target&&ev.target.tagName)||'';
  if(tag==='INPUT'||tag==='TEXTAREA'||tag==='SELECT')return;
  if(ev.key==='Escape'){
    drawMode=false;drawingNew=null;
    $('btnDrawPiece').textContent='Draw piece';
    $('btnDrawPiece').className='';
    drawGrid();return;}
  if(ev.key==='Delete'||ev.key==='Backspace'){
    if(selP.size||selI.size||pieces.length){
      deleteSelection();ev.preventDefault();}
    return;}
  if(ev.ctrlKey||ev.metaKey){
    if(ev.key==='c'||ev.key==='C')copySelection();
    if((ev.key==='v'||ev.key==='V')&&pieceClip){
      const p=lastBoardPt||(piece?[piece.x+piece.w+5,piece.y]:[0,0]);
      pasteClipAt(p[0],p[1]);}
    if(ev.key==='z'||ev.key==='Z'){
      if(ev.shiftKey)doRedo();else doUndo();
      ev.preventDefault();}
    if(ev.key==='y'||ev.key==='Y'){doRedo();ev.preventDefault();}
  }
});
on('btnApplyOffset',async()=>{
  pushUndoNow();
  const p=readPieceInputs();piece=p;syncPieceInputs();drawGrid();
  try{
    await api('offset',{x:p.x,y:p.y});
    await api('piece',p);
    syncImgInputs(); // copies stay put on the board; re-base the inputs
    log('piece offset applied — g-code (0,0) is now the piece corner at ('+
      p.x+', '+p.y+')');
  }catch(e){log('offset error: '+e.message);}
});
on('btnClearOffset',async()=>{
  try{await api('offset',{clear:true});
    log('offset cleared — jobs start at board home again');}
  catch(e){log('offset error: '+e.message);}
});
on('btnDrawPiece',()=>{
  drawMode=!drawMode;drawingNew=null;
  $('btnDrawPiece').textContent=drawMode?'Drawing… (Esc stops)':'Draw piece';
  $('btnDrawPiece').className=drawMode?'primary':'';
  drawGrid();
});
on('btnCopyPiece',()=>{copySelection();});
on('btnPastePiece',()=>{
  const p=lastBoardPt||(piece?[piece.x+piece.w+5,piece.y]:[0,0]);
  pasteClipAt(p[0],p[1]);});
function deleteSelection(){
  // delete the whole selected group (pieces and/or image copies)
  if(selP.size||selI.size||pieces.length)pushUndoNow();
  let did=false;
  for(const i of [...selI].sort((a,b)=>b-a)){imgCopies.splice(i,1);did=true;}
  if(selI.size){imgSel=0;syncImgInputs();}
  if(selP.size){
    for(const i of [...selP].sort((a,b)=>b-a))pieces.splice(i,1);
    did=true;}
  if(!did){ // nothing selected: delete the active piece
    if(!pieces.length)return;
    pieces.splice(actIdx,1);did=true;}
  selP.clear();selI.clear();
  if(!pieces.length){piece=null;actIdx=-1;}
  else{actIdx=Math.max(0,Math.min(actIdx,pieces.length-1));
    piece=pieces[actIdx];}
  syncPieceInputs();updPiecesInfo();drawGrid();savePieces();}
on('btnDelPiece',()=>{deleteSelection();});
// Cut the selected piece's outline (works for every shape) using the
// SVG cut power/feed/passes — material cut settings preload those.
on('btnCutPiece',async()=>{
  if(!piece){log('select a piece first');return;}
  const ox=offsetActive?piece.x:0,oy=offsetActive?piece.y:0;
  const params={piece:{shape:piece.shape||'rect',r:piece.r||0,
    x:Math.round((piece.x-ox)*10)/10,
    y:Math.round((piece.y-oy)*10)/10,w:piece.w,h:piece.h},
    power:parseFloat($('svgPower').value)||80,
    feed:parseFloat($('svgFeed').value)||300,
    passes:Math.max(1,parseInt($('svgPasses').value)||1)};
  const ovr=piece.ovr;
  if(ovr){if(ovr.cp!=null)params.power=ovr.cp;
    if(ovr.cf!=null)params.feed=ovr.cf;
    if(ovr.cn!=null)params.passes=ovr.cn;}
  const shp=params.piece.shape;
  if(!confirm('Cut the piece outline ('+(shp==='rrect'?
    'rounded '+Math.round(piece.w)+'×'+Math.round(piece.h):shp)+
    ') at '+params.power+'% / '+params.feed+' mm/min, '+
    params.passes+' pass(es)? Material and focus first.'))return;
  try{const j=await api('piece/cut',params);
    log('piece outline cut started — about '+j.est_minutes+' min ('+
      j.lines+' lines)');}
  catch(e){log('piece outline cut error: '+e.message);}
});
// ---- multi-select align / flip (selection lives in selP) ----
function selPieceIdxs(){return [...selP].filter(i=>i>=0&&i<pieces.length);}
function selBBox(ix){
  let minx=1e9,maxx=-1e9,miny=1e9,maxy=-1e9;
  ix.forEach(i=>{const p=pieces[i];
    minx=Math.min(minx,p.x);maxx=Math.max(maxx,p.x+p.w);
    miny=Math.min(miny,p.y);maxy=Math.max(maxy,p.y+p.h);});
  return{minx,maxx,miny,maxy};}
function afterSelEdit(){
  syncPieceInputs();updPiecesInfo();drawGrid();savePieces();renderTree();
  if(window._imgFile)drawImgPreview();}
function alignSel(mode){
  const ix=selPieceIdxs();if(ix.length<2)return;
  pushUndoNow();
  const b=selBBox(ix);
  ix.forEach(i=>{const p=pieces[i];
    if(mode==='l')p.x=b.minx;
    if(mode==='r')p.x=b.maxx-p.w;
    if(mode==='t')p.y=b.maxy-p.h;
    if(mode==='b')p.y=b.miny;});
  afterSelEdit();}
// Flip mirrors the SELECTED IMAGE COPIES (the artwork that gets
// burned), not the workpieces: a rectangle looks the same mirrored,
// but a logo or text does not. Each copy carries its own mx/my flags
// which the etch server applies when sampling the image.
function flipSel(axis){
  const ix=[...selI].filter(j=>j>=0&&j<imgCopies.length);
  if(!ix.length)return;
  pushUndoNow();
  ix.forEach(j=>{const c=imgCopies[j];
    if(axis==='h')c.mx=!c.mx;
    else c.my=!c.my;});
  afterSelEdit();}
on('btnAlignL',()=>alignSel('l'));
on('btnAlignR',()=>alignSel('r'));
on('btnAlignT',()=>alignSel('t'));
on('btnAlignB',()=>alignSel('b'));
on('btnFlipH',()=>flipSel('h'));
on('btnFlipV',()=>flipSel('v'));
// ---- per-piece power/feed overrides ----
function ovrApply(){
  if(!piece)return;
  if(!$('ovrOn').checked){piece.ovr=null;}
  else{
    const o={};
    const ep=parseFloat($('ovrEp').value);
    const ef=parseFloat($('ovrEf').value);
    const cp=parseFloat($('ovrCp').value);
    const cf=parseFloat($('ovrCf').value);
    const cn=parseFloat($('ovrCn').value);
    if(isFinite(ep)&&ep>0)o.ep=Math.min(100,ep);
    if(isFinite(ef)&&ef>0)o.ef=ef;
    if(isFinite(cp)&&cp>0)o.cp=Math.min(100,cp);
    if(isFinite(cf)&&cf>0)o.cf=cf;
    if(isFinite(cn)&&cn>0)o.cn=Math.round(cn);
    piece.ovr=Object.keys(o).length?o:null;
  }
  renderTree();savePieces();}
['ovrOn','ovrEp','ovrEf','ovrCp','ovrCf','ovrCn'].forEach(id=>{
  const el=$(id);if(el){el.oninput=ovrApply;el.onchange=ovrApply;}});
on('btnUndo',()=>{doUndo();});
on('btnRedo',()=>{doRedo();});

// ---- canvas project save / load (like a slicer project file) ----
on('btnSaveCanvas',()=>{
  const o={};
  ['imgW','imgH','imgX','imgY','imgPower','imgFeed','imgStep',
   'imgContrast','imgBrightness','imgGamma','imgBlack','imgWhite',
   'imgInvert','imgBgRemove','imgLock'].forEach(id=>{
    const el=$(id);if(!el)return;
    o[id]=el.type==='checkbox'?!!el.checked:el.value;});
  const proj={app:'atomstack-control',version:1,
    saved:new Date().toISOString(),pieces:pieces,act:actIdx,
    imgs:imgCopies.map(c=>({x:c.x,y:c.y,mx:!!c.mx,my:!!c.my})),
    imgSel:imgSel,
    img:o,grid:{spacing:$('gridSpacing').value,
      major:$('gridMajor').value,labels:$('gridLabels').checked}};
  try{
    const blob=new Blob([JSON.stringify(proj,null,1)],
      {type:'application/json'});
    const a=document.createElement('a');
    a.href=URL.createObjectURL(blob);a.download='atomstack-canvas.json';
    a.click();setTimeout(()=>URL.revokeObjectURL(a.href),2000);
    log('canvas project saved');
  }catch(e){log('save error: '+e.message);}});
on('btnLoadCanvas',()=>{$('canvasFile').click();});
$('canvasFile').onchange=e=>{
  const f=e.target.files[0];if(!f)return;
  const r=new FileReader();
  r.onload=()=>{
    try{
      const proj=JSON.parse(String(r.result));
      if(!proj||!Array.isArray(proj.pieces)||!proj.pieces.length)
        throw new Error('no pieces in this file');
      pieces=proj.pieces.map(p=>({x:Math.round(p.x||0),y:Math.round(p.y||0),
        w:Math.max(1,Math.round(p.w||10)),h:Math.max(1,Math.round(p.h||10)),
        shape:(['rect','circle','ellipse','rrect','diamond',
        'triangle'].indexOf(p.shape)>=0)?
        p.shape:'rect',r:Math.max(0,parseFloat(p.r)||0),
        ovr:(p.ovr&&typeof p.ovr==='object')?p.ovr:null}));
      actIdx=Math.max(0,Math.min(parseInt(proj.act,10)||0,pieces.length-1));
      piece=pieces[actIdx];
      imgCopies=(Array.isArray(proj.imgs)?proj.imgs:[]).map(c=>
        ({x:Math.round(c.x||0),y:Math.round(c.y||0),
          mx:!!c.mx,my:!!c.my}));
      if(!imgCopies.length)imgCopies=[{x:0,y:0}];
      imgSel=Math.max(0,Math.min(parseInt(proj.imgSel,10)||0,
        imgCopies.length-1));
      selP.clear();selI.clear();
      const im=proj.img||{};
      Object.keys(im).forEach(id=>{
        const el=$(id);if(!el)return;
        if(el.type==='checkbox')el.checked=!!im[id];else el.value=im[id];});
      const g=proj.grid||{};
      if(g.spacing!=null)$('gridSpacing').value=g.spacing;
      if(g.major!=null)$('gridMajor').value=g.major;
      if(g.labels!=null)$('gridLabels').checked=!!g.labels;
      syncPieceInputs();syncImgInputs();updPiecesInfo();drawGrid();
      savePieces();
      log('canvas project loaded — '+pieces.length+' piece(s), '+
        imgCopies.length+' image copy(ies)');
    }catch(err){log('load error: '+err.message);}};
  r.readAsText(f);};
['pieceW','pieceH','pieceX','pieceY'].forEach(id=>{
  $(id).oninput=()=>{
    // circle pieces keep W==H: typing one dimension sets the other
    if(piece&&piece.shape==='circle'&&(id==='pieceW'||id==='pieceH')){
      const v=Math.max(1,parseFloat($(id).value)||1);
      $(id==='pieceW'?'pieceH':'pieceW').value=Math.round(v);}
    const p=readPieceInputs();piece=p;
    if(imgAspect&&$('imgLock').checked)fitImgSize();
    drawGrid();};
});
// shape selector: switching shape re-cuts the piece (circle forces a
// square bounding box; rounded rects carry a corner radius)
function applyPieceShape(){
  if(!piece)return;
  const sh=($('pieceShape')&&$('pieceShape').value)||'rect';
  pushUndoNow();
  piece.shape=sh;
  if(sh==='circle'){
    const w=Math.max(1,parseFloat($('pieceW').value)||piece.w);
    piece.w=w;piece.h=w;$('pieceH').value=Math.round(w);}
  const rr=Math.max(0.5,parseFloat($('pieceR').value)||5);
  piece.r=sh==='rrect'?Math.min(rr,Math.min(piece.w,piece.h)/2):0;
  if(sh==='rrect'&&$('pieceR'))$('pieceR').value=piece.r;
  const rl=$('pieceRLab');if(rl)rl.style.display=sh==='rrect'?'':'none';
  drawGrid();savePieces();}
on('pieceShape',applyPieceShape);
on('pieceR',applyPieceShape);
let estTimer=null;
function updateGridEst(){
  if(!boardWs||!boardWs.x_max){$('gridEst').textContent='';return;}
  clearTimeout(estTimer);
  estTimer=setTimeout(async()=>{
    try{const j=await api('grid/preview',gridParams());
      $('gridEst').textContent='≈ '+j.est_minutes+' min, '+j.lines+' lines';}
    catch(e){$('gridEst').textContent='';}
  },250);
}
['gridSpacing','gridPower','gridFeed','gridMajor','gridLabels'].forEach(id=>{
  $(id).oninput=()=>{updateGridEst();drawGrid();};
});
on('btnGrid',async()=>{
  if(!confirm('Etch the reference grid onto the board? The head will start from board home.'))return;
  try{const j=await api('grid/etch',gridParams());
    log('grid etch started — about '+j.est_minutes+' min ('+j.lines+' lines)');}
  catch(e){log('grid error: '+e.message);}
});
on('btnDry',async()=>{
  const p=gridParams();p.dry=true;p.labels=false;
  // Path check only: run at 3x the burn feed (capped) — each G1 is a long
  // straight line from a stop, so this is gentle on the machine.
  p.feed=Math.min(p.feed*3,6000);
  if(!confirm('Dry run: trace the grid path with the laser off at '+Math.round(p.feed)+' mm/min? Each line is traced once (no double passes, no numbers).'))return;
  try{const j=await api('grid/etch',p);
    log('dry run started — tracing the grid with the laser off (about '+j.est_minutes+' min, '+j.lines+' lines). Use Cancel job to stop.');}
  catch(e){log('dry run error: '+e.message);}
});
on('btnTestPatch',async()=>{
  const p=gridParams();p.test=true;
  try{const j=await api('grid/etch',p);
    log('test patch started (near the front-left corner)');}
  catch(e){log('grid error: '+e.message);}
});

// ---------- image etch ----------
let imgName=null,imgAspect=null;
window._imgFile=null;
// Piece outline the given image copy sits on, converted to work
// coordinates, so raster etches clip to non-rectangular pieces.
// null when the copy is off every piece (then nothing is clipped).
function pieceClipGeom(c){
  const c0=c||imgCopies[imgSel]||{x:0,y:0};
  let pi=-1;
  for(let i=0;i<pieces.length;i++){const p=pieces[i];
    if(c0.x>=p.x-1&&c0.x<=p.x+p.w+1&&
       c0.y>=p.y-1&&c0.y<=p.y+p.h+1){pi=i;break;}}
  if(pi<0)return null;
  const p=pieces[pi];
  const ox=offsetActive&&piece?piece.x:0,
        oy=offsetActive&&piece?piece.y:0;
  return{shape:p.shape||'rect',r:p.r||0,
    x:Math.round((p.x-ox)*10)/10,y:Math.round((p.y-oy)*10)/10,
    w:p.w,h:p.h};}
function updImgPropsVis(){const el=$('imgPropsCard');
  if(el)el.style.display=imgName?'':'none';}
// a fresh upload never inherits a mirror left over from a previous image
function resetImgMirrors(){imgCopies.forEach(c=>{c.mx=false;c.my=false;});}
function imgParams(){const p={name:imgName,
  width:parseFloat($('imgW').value)||120,height:parseFloat($('imgH').value)||90,
  invert:$('imgInvert').checked,power_pct:parseFloat($('imgPower').value)||85,
  feed:parseFloat($('imgFeed').value)||1500,step:parseFloat($('imgStep').value)||0.1,
  contrast:parseFloat($('imgContrast').value)||0,
  brightness:parseFloat($('imgBrightness').value)||0,
  gamma:Math.max(0.2,Math.min(4,parseFloat($('imgGamma').value)||1)),
  black_pct:parseFloat($('imgBlack').value)||0,
  white_pct:parseFloat($('imgWhite').value)||100,
  x:parseFloat($('imgX').value)||0,y:parseFloat($('imgY').value)||0,
  bg_remove:$('imgBgRemove').checked,bg_tol:parseFloat($('imgBgTol').value)||0,
  mask:imgMaskData(),
  mirror_x:!!((imgCopies[imgSel]||{}).mx),
  mirror_y:!!((imgCopies[imgSel]||{}).my),
  rotary_axis:($('rotOn').checked?$('rotAxis').value:'x')};
  const o=piece&&piece.ovr;
  if(o){if(o.ep!=null)p.power_pct=o.ep;
    if(o.ef!=null)p.feed=o.ef;}
  return p;}
// Image placement rectangle in work coordinates (mm), from the inputs.
function imgRectGeom(){
  return{x:parseFloat($('imgX').value)||0,y:parseFloat($('imgY').value)||0,
    w:parseFloat($('imgW').value)||0,h:parseFloat($('imgH').value)||0};}
// Fit the image's aspect ratio inside the piece rectangle (mm).
function fitImgSize(){
  if(!imgAspect)return;
  const pw=parseFloat($('pieceW').value)||120,ph=parseFloat($('pieceH').value)||90;
  let w=pw,h=w/imgAspect;
  if(h>ph){h=ph;w=h*imgAspect;}
  $('imgW').value=Math.max(5,Math.round(w*10)/10);
  $('imgH').value=Math.max(5,Math.round(h*10)/10);
}
// Mirror of the server-side tone pipeline (see load_etch_matrix):
// invert, contrast, brightness, black/white-point levels, gamma.
// The 256-entry LUT is applied per pixel so the thumbnail shows
// exactly what will burn, including clipping from the black point.
function toneLut(){
  const inv=$('imgInvert').checked;
  const con=1+(Math.max(0,Math.min(200,parseFloat($('imgContrast').value)||0)))/100;
  const bri=Math.max(0,Math.min(60,parseFloat($('imgBrightness').value)||0));
  const gam=Math.max(0.2,Math.min(4,parseFloat($('imgGamma').value)||1));
  const bp=Math.max(0,Math.min(90,parseFloat($('imgBlack').value)||0))/100;
  const wp=Math.max(bp+0.01,Math.min(1,(parseFloat($('imgWhite').value)||100)/100));
  const lut=new Uint8ClampedArray(256);
  for(let v=0;v<256;v++){
    let t=v;if(inv)t=255-t;
    t=(t-128)*con+128+bri;
    t=(t/255-bp)/(wp-bp);
    t=t<0?0:t>1?1:t;
    lut[v]=Math.round(Math.pow(t,gam)*255);
  }
  return lut;
}
function applyTonePreview(ctx,w,h){
  const img=ctx.getImageData(0,0,w,h),d=img.data,lut=toneLut();
  // Mirror of the server's background removal: the background tone is
  // the median of the border band; cells within tolerance of it never
  // burn (shown as 0 here). Comparison uses pre-LUT brightness, which
  // is invert-independent, exactly like the server.
  const bgRemove=$('imgBgRemove').checked;
  const tol=parseFloat($('imgBgTol').value)||0;
  let bgAdj=0, flooded=null;
  if(bgRemove){
    const n=w*h, lum=new Uint8Array(n);
    for(let p=0;p<n;p++){const i=p*4;
      lum[p]=Math.round((0.299*d[i]+0.587*d[i+1]+0.114*d[i+2])*(d[i+3]/255));}
    const s=[];
    for(let x=0;x<w;x+=2){s.push(lum[x]);s.push(lum[(h-1)*w+x]);}
    for(let y=0;y<h;y+=2){s.push(lum[y*w]);s.push(lum[y*w+w-1]);}
    s.sort((a,b)=>a-b);bgAdj=s[s.length>>1];
    // Flood fill from the border (within tolerance): only background
    // connected to the image edge is removed, matching the server.
    flooded=new Uint8Array(n);
    const stack=[];
    const seed=i=>{if(!flooded[i]&&Math.abs(lum[i]-bgAdj)<=tol){flooded[i]=1;stack.push(i);}};
    for(let x=0;x<w;x++){seed(x);seed((h-1)*w+x);}
    for(let y=0;y<h;y++){seed(y*w);seed(y*w+w-1);}
    while(stack.length){
      const i=stack.pop(),x=i%w,y=(i/w)|0;
      if(x>0  &&!flooded[i-1]&&Math.abs(lum[i-1]-bgAdj)<=tol){flooded[i-1]=1;stack.push(i-1);}
      if(x<w-1&&!flooded[i+1]&&Math.abs(lum[i+1]-bgAdj)<=tol){flooded[i+1]=1;stack.push(i+1);}
      if(y>0  &&!flooded[i-w]&&Math.abs(lum[i-w]-bgAdj)<=tol){flooded[i-w]=1;stack.push(i-w);}
      if(y<h-1&&!flooded[i+w]&&Math.abs(lum[i+w]-bgAdj)<=tol){flooded[i+w]=1;stack.push(i+w);}
    }
  }
  // Mirror of the erase mask (black = erased), sampled at display size.
  let md=null;
  if(imgMaskDirty&&imgMaskCv){
    const t=document.createElement('canvas');t.width=w;t.height=h;
    const tc=t.getContext('2d');tc.drawImage(imgMaskCv,0,0,w,h);
    md=tc.getImageData(0,0,w,h).data;
  }
  for(let i=0;i<d.length;i+=4){
    const a=d[i+3]/255; // composite onto black, like the server does
    const y=Math.round((0.299*d[i]+0.587*d[i+1]+0.114*d[i+2])*a);
    let v=lut[y];
    const erased=!!md&&md[i]<128;
    if(flooded&&flooded[i>>2])v=0;
    if(erased)v=0;
    d[i]=d[i+1]=d[i+2]=v;d[i+3]=255;
    // hand-erased cells get a red tint so strokes stay visible even
    // where background removal already blanked the same area out
    if(erased){d[i]=205;d[i+1]=45;d[i+2]=75;}
  }
  ctx.putImageData(img,0,0);
}
// ---------- erase mask (manual background removal) ----------
// Painted at SOURCE resolution: white = keep, black = erased. Sent to
// the server as a PNG data URL; the server zeroes those cells.
let imgMaskCv=null,imgMaskDirty=false,imgEraseMode=false;
function imgMaskInit(w,h){
  imgMaskCv=document.createElement('canvas');
  imgMaskCv.width=w;imgMaskCv.height=h;
  const mc=imgMaskCv.getContext('2d');
  mc.fillStyle='#fff';mc.fillRect(0,0,w,h);
  imgMaskDirty=false;imgEraseMode=false;
  $('btnImgErase').textContent='Erase tool: off';
  $('btnImgErase').classList.remove('primary');
  $('imgPrev').style.cursor='default';
  updateMaskInfo();
}
function updateMaskInfo(){
  $('imgMaskInfo').textContent=imgMaskDirty?'erase active':'turn on the erase tool and drag on the picture to remove areas';
}
function imgMaskData(){return imgMaskDirty?imgMaskCv.toDataURL('image/png'):null;}
on('btnImgErase',()=>{
  if(!imgMaskCv){log('load an image first');return;}
  imgEraseMode=!imgEraseMode;
  $('btnImgErase').textContent='Erase tool: '+(imgEraseMode?'ON — drag on the picture':'off');
  $('btnImgErase').classList.toggle('primary',imgEraseMode);
  $('imgPrev').style.cursor=imgEraseMode?'crosshair':'default';
});
$('imgBrush').oninput=()=>{$('imgBrushVal').textContent=$('imgBrush').value;};
on('btnImgMaskClear',()=>{
  if(!imgMaskCv)return;
  const mc=imgMaskCv.getContext('2d');
  mc.fillStyle='#fff';mc.fillRect(0,0,imgMaskCv.width,imgMaskCv.height);
  imgMaskDirty=false;updateMaskInfo();drawImgPreview();updateImgEst();
});
$('imgBgRemove').onchange=()=>{drawImgPreview();updateImgEst();};
$('imgBgTol').oninput=()=>{$('imgBgTolVal').textContent=$('imgBgTol').value;
  drawImgPreview();updateImgEst();};
(function(){
  // Paint strokes on the thumbnail canvas while the erase tool is on.
  const c=$('imgPrev');
  let painting=false,lastP=null;
  function pos(e){
    const r=c.getBoundingClientRect();
    return{x:(e.clientX-r.left)*imgMaskCv.width/r.width,
           y:(e.clientY-r.top)*imgMaskCv.height/r.height};
  }
  function strokeTo(p){
    const mc=imgMaskCv.getContext('2d');
    const r=c.getBoundingClientRect();
    const rad=Math.max(1,(parseFloat($('imgBrush').value)||24)*
      (imgMaskCv.width/Math.max(1,r.width))/2);
    mc.strokeStyle='#000';mc.fillStyle='#000';
    mc.lineCap='round';mc.lineJoin='round';mc.lineWidth=rad*2;
    if(lastP){mc.beginPath();mc.moveTo(lastP.x,lastP.y);
      mc.lineTo(p.x,p.y);mc.stroke();}
    else{mc.beginPath();mc.arc(p.x,p.y,rad,0,7);mc.fill();}
    lastP=p;imgMaskDirty=true;
  }
  c.addEventListener('pointerdown',e=>{
    if(!imgEraseMode||!imgMaskCv)return;
    e.preventDefault();painting=true;lastP=null;
    if(c.setPointerCapture)c.setPointerCapture(e.pointerId);
    strokeTo(pos(e));drawImgPreview();
  });
  c.addEventListener('pointermove',e=>{
    if(!painting)return;strokeTo(pos(e));drawImgPreview();
  });
  const end=()=>{if(!painting)return;painting=false;lastP=null;
    updateMaskInfo();updateImgEst();};
  c.addEventListener('pointerup',end);
  c.addEventListener('pointercancel',end);
})();
// Instant WYSIWYG thumbnail.
function drawImgPreview(){
  const f=window._imgFile;if(!f)return;
  const c=$('imgPrev'),ctx=c.getContext('2d');
  const im=new Image();
  im.onload=()=>{
    const sc=Math.min(440/im.width,330/im.height,1);
    c.width=Math.max(1,Math.round(im.width*sc));
    c.height=Math.max(1,Math.round(im.height*sc));
    ctx.filter='none';
    const cp=imgCopies[imgSel]||{};
    ctx.save();
    if(cp.mx||cp.my){ctx.translate(cp.mx?c.width:0,cp.my?c.height:0);
      ctx.scale(cp.mx?-1:1,cp.my?-1:1);}
    ctx.drawImage(im,0,0,c.width,c.height);
    applyTonePreview(ctx,c.width,c.height);
    ctx.restore();
  };
  im.src=URL.createObjectURL(f);
}
$('imgFile').onchange=async e=>{
  const f=e.target.files[0];if(!f)return;
  window._imgFile=f;
  try{
    const r=await fetch('/api/image/upload',{method:'POST',
      headers:{'X-File-Name':encodeURIComponent(f.name)},body:f});
    const j=await r.json();
    if(j.error)throw new Error(j.error);
    imgName=j.name;imgAspect=j.width/j.height;
    imgMaskInit(j.width,j.height);
    // first upload seeds one image copy at the current placement;
    // later uploads keep existing copies and just re-align the inputs
    if(!imgCopies.length)imgCopies=[{x:0,y:0}];
    imgSel=Math.max(0,Math.min(imgSel,imgCopies.length-1));
    resetImgMirrors();savePieces();
    if(imgCopies.length===1)writeImgInputsToSel();
    syncImgInputs();
    $('imgInfo').textContent=j.name+' — '+j.width+'×'+j.height+' px '+j.format;
    drawImgPreview();fitImgSize();updateImgEst();drawGrid();
    updImgPropsVis();
    setDis('btnImgEtch',false);
    log('image loaded: '+j.name+' ('+j.width+'×'+j.height+', '+j.format+')');
  }catch(err){log('image upload error: '+err.message);}
};
$('imgInvert').onchange=()=>{drawImgPreview();updateImgEst();};
let imgEstTimer=null;
function updateImgEst(){
  if(!imgName){$('imgEst').textContent='';return;}
  clearTimeout(imgEstTimer);
  imgEstTimer=setTimeout(async()=>{
    try{const p=imgParams();p.stats_only=true;
      p.clip=pieceClipGeom();
      const j=await api('image/gcode',p);
      $('imgEst').textContent='≈ '+j.est_minutes+' min, '+j.lines+' lines, '+
        j.stats.burn_pct+'% burned';}
    catch(e){$('imgEst').textContent='';}
  },300);
}
// Keep the etch the same shape as the source image: while the lock is
// on, editing one dimension rescales the other to the image's aspect.
function keepImgAspect(which){
  if(!$('imgLock').checked||!imgAspect)return;
  const w=parseFloat($('imgW').value)||0,h=parseFloat($('imgH').value)||0;
  if(which==='w')$('imgH').value=Math.max(5,Math.round(w/imgAspect*10)/10);
  else $('imgW').value=Math.max(5,Math.round(h*imgAspect*10)/10);
}
['imgW','imgH','imgPower','imgFeed','imgStep'].forEach(id=>{
  $(id).oninput=()=>{
    if(id==='imgW'||id==='imgH')keepImgAspect(id);
    updateImgEst();drawGrid();};});
['imgContrast','imgBrightness','imgBlack','imgWhite'].forEach(id=>{
  $(id).oninput=()=>{$(id+'Val').textContent=$(id).value;
    drawImgPreview();updateImgEst();};});
$('imgGamma').oninput=()=>{drawImgPreview();updateImgEst();};
['imgX','imgY'].forEach(id=>{
  $(id).oninput=()=>{writeImgInputsToSel();updateImgEst();drawGrid();};});
// ---- material presets: pick a material to preload power/feed/detail ----
let matList={builtin:[],custom:[]};
function matFind(val){
  const i=val.indexOf(':');
  if(i<0)return null;
  const src=val.slice(0,i)==='b'?matList.builtin:matList.custom;
  const name=val.slice(i+1);
  for(const m of src)if(m.name===name)return m;
  return null;
}
function matApply(m){
  if(!m){$('matReadout').textContent='no material selected';return;}
  const e=m.etch||{},c=m.cut||null;
  $('matReadout').textContent=m.name+' — etch '+(e.power!=null?e.power:'?')+
    ' % / '+(e.feed!=null?e.feed:'?')+' mm/min / step '+
    (e.step!=null?e.step:'?')+(c?' · cut '+c.power+' % / '+c.feed+
    ' mm/min ×'+(c.passes||1):' · mark only')+(m.note?' — '+m.note:'');
  $('imgPower').value=String(e.power!=null?e.power:85);
  $('imgFeed').value=String(e.feed!=null?e.feed:1500);
  const st=String(e.step!=null?e.step:0.25);const sel=$('imgStep');
  let have=false;
  for(const o of (sel.options||[]))if(o.value===st)have=true;
  if(!have){const o=document.createElement('option');o.value=st;
    o.textContent=st+' mm';sel.appendChild(o);}
  sel.value=st;
  // the material's cut settings preload the vector cut controls too
  if(c){
    $('svgPower').value=String(c.power);
    $('svgFeed').value=String(c.feed);
    $('svgPasses').value=String(c.passes||1);
  }
  $('matInfo').textContent=m.note||'';
  drawImgPreview();updateImgEst();
  if(imgName)refreshImgPreview();
}
function matFill(){
  const sel=$('imgMaterial');
  sel.innerHTML='';
  const ph=document.createElement('option');
  ph.value='';ph.textContent='— choose a material —';sel.appendChild(ph);
  const add=(m,grp)=>{const o=document.createElement('option');
    o.value=grp+':'+m.name;o.textContent=m.name;
    o.title=m.note||'';sel.appendChild(o);};
  (matList.builtin||[]).forEach(m=>add(m,'b'));
  (matList.custom||[]).forEach(m=>add(m,'c'));
  const co=document.createElement('option');
  co.value='custom-new';co.textContent='＋ New custom material…';
  sel.appendChild(co);
}
async function matLoad(){
  try{matList=await api('materials');matFill();}catch(e){}
}
function matEditorLoad(m,mode){
  // mode: 'new' | 'builtin' | 'custom'
  const ed=$('matEditor');
  ed.style.display='';
  $('matEditorTitle').textContent=
    mode==='new'?'New custom material':
    mode==='builtin'?
    'Material settings (built-in original — saving creates a new material)':
    'Custom material';
  const e=(m&&m.etch)||null,c=(m&&m.cut)||null;
  $('matName').value=mode==='new'?'':(m?m.name:'');
  $('matPower').value=String(e?e.power:50);
  $('matFeed').value=String(e?e.feed:1500);
  $('matStep').value=String(e?e.step:0.25);
  $('matCutPower').value=c?String(c.power):(mode==='new'?'80':'');
  $('matCutFeed').value=c?String(c.feed):(mode==='new'?'300':'');
  $('matCutPasses').value=c?String(c.passes||1):(mode==='new'?'2':'');
  $('matNote').value=m&&m.note?m.note:'';
  $('matDelete').style.display=mode==='custom'?'':'none';
  $('matSave').textContent=mode==='custom'?'Save':'Save as new material';
  $('matInfo').textContent=
    mode==='builtin'?'built-in: the original stays untouched':'';
}
$('imgMaterial').onchange=()=>{
  const v=$('imgMaterial').value;
  if(!v){$('matEditor').style.display='none';matApply(null);return;}
  if(v==='custom-new'){matEditorLoad(null,'new');return;}
  const m=matFind(v);
  if(!m){$('matEditor').style.display='none';matApply(null);return;}
  matEditorLoad(m,v.indexOf('b:')===0?'builtin':'custom');
  matApply(m);
};
// Live-apply editor tweaks to the etch/cut inputs so the next job uses
// whatever the user currently sees, without needing to press Save.
function matEditorApply(){
  const v=$('imgMaterial').value;
  if(!v||v==='custom-new')return;
  const p=parseFloat($('matPower').value);
  const f=parseFloat($('matFeed').value);
  const st=parseFloat($('matStep').value);
  if(p>0)$('imgPower').value=String(p);
  if(f>0)$('imgFeed').value=String(f);
  if(st>0){
    const sel=$('imgStep');const sv=String(st);let have=false;
    for(const o of (sel.options||[]))if(o.value===sv)have=true;
    if(!have){const o=document.createElement('option');o.value=sv;
      o.textContent=sv+' mm';sel.appendChild(o);}
    sel.value=sv;
  }
  const cp=parseFloat($('matCutPower').value);
  const cf=parseFloat($('matCutFeed').value);
  const cx=parseInt($('matCutPasses').value,10);
  if(cp>0)$('svgPower').value=String(cp);
  if(cf>0)$('svgFeed').value=String(cf);
  if(cx>0)$('svgPasses').value=String(cx);
  updateImgEst();
}
['matPower','matFeed','matStep','matCutPower','matCutFeed',
 'matCutPasses'].forEach(id=>{
  const el=$(id);
  if(el&&el.addEventListener)el.addEventListener('input',matEditorApply);
});
on('matSave',async()=>{
  const mat={name:$('matName').value.trim(),
    note:$('matNote').value.trim(),
    etch:{power:parseFloat($('matPower').value)||50,
      feed:parseFloat($('matFeed').value)||1500,
      step:parseFloat($('matStep').value)||0.25}};
  const cp=parseFloat($('matCutPower').value);
  const cf=parseFloat($('matCutFeed').value);
  const cx=parseInt($('matCutPasses').value,10);
  if(cp>0&&cf>0)mat.cut={power:cp,feed:cf,passes:cx>0?cx:1};
  if(!mat.name){$('matInfo').textContent='give it a name first';return;}
  const cur=$('imgMaterial').value;
  const wasBuiltin=cur.indexOf('b:')===0;
  try{await api('materials',{action:'save',mat:mat});
    await matLoad();
    const sel=$('imgMaterial');
    for(const o of (sel.options||[]))
      if(o.value==='c:'+mat.name)sel.value=o.value;
    const saved=matFind('c:'+mat.name);
    matEditorLoad(saved,'custom');
    matApply(saved);
    log(wasBuiltin?
      'saved as new material: '+mat.name+' (built-in kept)':
      'material saved: '+mat.name);
  }catch(e){$('matInfo').textContent='save failed: '+e.message;}
});
on('matDelete',async()=>{
  const m=matFind($('imgMaterial').value);
  if(!m)return;
  try{await api('materials',{action:'delete',name:m.name});
    await matLoad();log('material deleted: '+m.name);
  }catch(e){log('delete failed: '+e.message);}
});
matLoad();
// ---- file menu (hamburger): save / open project ----
$('btnFileMenu').onclick=()=>{const m=$('fileMenu');m.hidden=!m.hidden;};
window.addEventListener('click',ev=>{
  const m=$('fileMenu');
  if(m&&!m.hidden&&ev.target.id!=='btnFileMenu')m.hidden=true;
});
// Regenerate the full path preview (also called after dragging the
// placement rectangle so the preview follows the new position).
async function refreshImgPreview(){
  if(!imgName)return;
  try{
    const j=await api('image/gcode',imgParams());
    loadToolpath(j.gcode);
    $('imgEst').textContent='≈ '+j.est_minutes+' min, '+j.lines+' lines';
    log('image path: '+j.lines+' lines, ≈'+j.est_minutes+' min ('+
      j.stats.cols+'×'+j.stats.rows+' cells, '+j.stats.burn_pct+'% burned)');
  }catch(e){log('image preview error: '+e.message);}
}
on('btnImgPreview',()=>{
  if(!imgName){log('load an image first');return;}
  refreshImgPreview();});
// Restore every conversion control to its shipped default. Size and
// placement (W/H/X/Y) are left alone — they're where the etch goes,
// not how it looks.
function resetImgDefaults(){
  $('imgContrast').value='25';$('imgBrightness').value='15';
  $('imgGamma').value='1.0';$('imgBlack').value='10';
  $('imgWhite').value='100';$('imgPower').value='85';
  $('imgFeed').value='1500';$('imgStep').value='0.1';
  $('imgInvert').checked=true;$('imgLock').checked=true;
  $('imgContrastVal').textContent='25';
  $('imgBrightnessVal').textContent='15';
  $('imgBlackVal').textContent='10';
  $('imgWhiteVal').textContent='100';
  drawImgPreview();updateImgEst();
  if(imgName)refreshImgPreview();
  log('image settings reset to defaults');
}
on('btnImgReset',resetImgDefaults);
on('btnImgEtch',async()=>{
  if(!imgName)return;
  // the etch is placed at the selected copy's board position, converted
  // to work coordinates; "etch every copy" repeats it at each copy
  const c=imgCopies[imgSel]||{x:0,y:0};
  const wb=workFromBoard(c.x,c.y);
  const where=offsetActive?'the piece corner':'the board home corner';
  const batch=($('imgBatch')&&$('imgBatch').checked&&imgCopies.length>1)?
    {pieces:imgCopies.map(q=>({x:q.x,y:q.y,mx:!!q.mx,my:!!q.my})),
      active:imgSel}:{};
  const what='Etch this image'+(batch.pieces?
    ' at all '+batch.pieces.length+' copies':' at ('+
    Math.round(c.x)+', '+Math.round(c.y)+')')+
    ' — '+wb[0]+', '+wb[1]+' from '+where+'? Make sure the material is '+
    'placed and the head is clear.';
  if(!confirm(what))return;
  try{const j=await api('image/etch',
    Object.assign(imgParams(),{x:wb[0],y:wb[1]},batch,
      {clip:pieceClipGeom(c)}));
    log('image etch started — about '+j.est_minutes+' min ('+j.lines+' lines)');}
  catch(e){log('image etch error: '+e.message);}
});
// ---- SVG vector cut -------------------------------------------------
async function svgLoad(f){
  const txt=await f.text();
  const r=await fetch('/api/svg/upload',{method:'POST',
    headers:{'X-File-Name':encodeURIComponent(f.name)},body:txt});
  const j=await r.json();
  if(j.error)throw new Error(j.error);
  svgDoc=j;
  $('svgInfo').textContent=j.name+' — '+j.shapes+' shapes, '+
    j.w_mm+'×'+j.h_mm+' mm native';
  $('svgW').value=j.w_mm||100;
  setDis('btnSvgCut',false);
  svgPreview();
}
let svgPrevT=null;
function svgPreview(){
  if(!svgDoc)return;
  clearTimeout(svgPrevT);
  svgPrevT=setTimeout(async()=>{
    try{
      const j=await api('svg/preview',{name:svgDoc.name,
        width_mm:parseFloat($('svgW').value)||svgDoc.w_mm,
        x:parseFloat($('svgX').value)||0,
        y:parseFloat($('svgY').value)||0});
      svgLoops=j.loops||[];
      drawGrid();
    }catch(e){}
  },250);
}
on('btnSvgLoad',()=>$('svgFile').click());
$('svgFile').onchange=e=>{const f=e.target.files[0];
  if(f)svgLoad(f).catch(err=>log('svg: '+err.message));};
['svgW','svgX','svgY'].forEach(id=>{$(id).oninput=svgPreview;});
on('btnSvgCut',async()=>{
  if(!svgDoc)return;
  const batch=($('imgBatch')&&$('imgBatch').checked&&imgCopies.length>1)?
    {pieces:imgCopies.map(q=>({x:q.x,y:q.y,mx:!!q.mx,my:!!q.my})),
      active:imgSel}:{};
  const params={name:svgDoc.name,
    width_mm:parseFloat($('svgW').value)||svgDoc.w_mm,
    x:parseFloat($('svgX').value)||0,
    y:parseFloat($('svgY').value)||0,
    passes:parseInt($('svgPasses').value,10)||1,
    feed:parseFloat($('svgFeed').value)||300,
    power:parseFloat($('svgPower').value)||80,
    kerf:$('svgKerfDir').value==='none'?0:(parseFloat($('svgKerf').value)||0),
    kerf_dir:$('svgKerfDir').value};
  const where=offsetActive?'the piece corner':'the board home corner';
  if(!confirm('Cut the SVG'+(batch.pieces?' at all '+batch.pieces.length+
    ' copies':' at ('+params.x+', '+params.y+') from '+where)+
    ' with '+params.passes+' pass(es)? Material and focus first.')
  )return;
  try{const j=await api('svg/cut',Object.assign(params,batch));
    log('svg cut started — about '+j.est_minutes+' min ('+j.lines+' lines)');}
  catch(e){log('svg cut error: '+e.message);}
});
// ---- text tool ----------------------------------------------------
function txtParams(){return{
  text:String($('txtText').value||''),
  size_mm:parseFloat($('txtSize').value)||20,
  font:$('txtFont').value||'sans',
  x:parseFloat($('txtX').value)||0,
  y:parseFloat($('txtY').value)||0};}
on('btnTxtPreview',async()=>{
  if(!String($('txtText').value).trim()){log('type some text first');
    return;}
  try{
    const j=await api('text/preview',txtParams());
    svgLoops=j.loops||[];drawGrid();
    $('txtInfo').textContent=svgLoops.length+
      ' contours on the canvas';
  }catch(e){log('text preview error: '+e.message);}});
on('btnTxtCut',async()=>{
  const p=txtParams();
  if(!p.text.trim()){log('type some text first');return;}
  const power=Math.max(1,parseFloat($('txtPower').value)||80);
  const feed=Math.max(1,parseFloat($('txtFeed').value)||300);
  const passes=Math.max(1,parseInt($('txtPasses').value)||1);
  if(!confirm('Cut the text "'+p.text+'" at '+p.size_mm+' mm — '+
    power+'% / '+feed+' mm/min, '+passes+' pass(es)? Material and '+
    'focus first.'))return;
  try{
    const j=await api('text/cut',Object.assign(p,{power,feed,passes}));
    log('text cut started — about '+j.est_minutes+' min ('+
      j.lines+' lines)');
  }catch(e){log('text cut error: '+e.message);}});
async function loadPiece(){
  try{const j=await api('pieces');
    if(j&&j.pieces&&j.pieces.length){
      pieces=j.pieces.map(q=>({x:q.x,y:q.y,w:q.w,h:q.h,
        shape:q.shape||'rect',r:q.r||0,ovr:q.ovr||null}));actIdx=0;
      piece=pieces[0];
      if(j.imgCopies&&j.imgCopies.length){
        imgCopies=j.imgCopies.map(c=>({x:c.x,y:c.y,mx:!!c.mx,my:!!c.my}));
        imgSel=0;syncImgInputs();}
      syncPieceInputs();updPiecesInfo();drawGrid();return;}
  }catch(e){}
  try{const j=await api('piece');
    if(j&&j.x!=null&&j.w!=null){
      pieces=[{x:j.x,y:j.y,w:j.w,h:j.h,shape:j.shape||'rect',
        r:j.r||0}];actIdx=0;piece=pieces[0];
      syncPieceInputs();drawGrid();}
  }catch(e){}
}

// ---------- workspace setup wizard ----------
const PROBE_JUMP=400, JUMP_FEED=1500, COARSE_MM=10, FINE_MM=5, PROBE_FEED=600;
let setupAxis=null, setupLast=null, setupLimits={};
let setupStepMm=null, setupJumpUncertain=false;
function setupOpen(){$('setupOverlay').style.display='flex';setupIntro();}
function setupClose(){$('setupOverlay').style.display='none';}
function setupRender(html,buttons){
  $('setupBody').innerHTML=html;
  const bb=$('setupBtns');bb.innerHTML='';
  buttons.forEach(([label,cls,fn])=>{const b=document.createElement('button');
    b.textContent=label;if(cls)b.className=cls;b.onclick=()=>tap(b,fn);bb.appendChild(b);});
}
function fmt1(v){return (Math.round(v*10)/10).toString();}
async function loadWorkspace(){
  try{const j=await api('workspace');
    if(j&&j.x_max!=null&&j.y_max!=null){
      $('wsInfo').textContent='Usable area: '+fmt1(j.x_max)+' × '+fmt1(j.y_max)+' mm';
      $('wsInfo').dataset.set='1';
      boardWs=j;
    }else{$('wsInfo').textContent='Workspace not measured yet — run Workspace setup.';
      delete $('wsInfo').dataset.set;boardWs=null;}
    drawGrid();updateGridEst();
  }catch(e){}
}
function setupIntro(){
  setupRender(
    '<p>This finds the machine&rsquo;s real travel limits. There are no endstops, '+
    'so we probe and you tell us when it starts grinding.</p>'+
    '<p><b>Step 1:</b> move the head by hand to the front-left corner and set home.</p>'+
    '<p><b>Steps 2&ndash;3:</b> for each axis the head first jumps near the end '+
    '(we know roughly how far it travels), then creeps forward in small steps. '+
    'Click <i>Grinding / blocked</i> when you hear it stall.</p>'+
    '<p>Already know the sizes? Type them instead:</p>'+
    '<div class="row">X <input type="number" id="manX" min="1" style="width:100px" placeholder="mm"> '+
    'Y <input type="number" id="manY" min="1" style="width:100px" placeholder="mm"></div>',
    [['Start guided setup','primary',setupHomeStep],
     ['Save typed sizes','',setupManualSave]]);
}
async function setupHomeStep(){
  setupRender(
    '<p>Move the laser head <b>by hand</b> to the <b>front-left corner</b> '+
    '(closest to you, on the left; gently against the frame if you can).</p>'+
    '<p>Then click <i>This is home</i>. The app will mark this spot as work (0,&nbsp;0).</p>',
    [['This is home','primary',async()=>{
      try{await api('setup/home');log('home set at current position (setup)');setupAxisStep('x');}
      catch(e){log('setup error: '+e.message);}}]]);
}
function probeHtml(){
  const dir=setupAxis==='x'?'X (left → right)':'Y (front → back)';
  return '<p><b>Find the '+setupAxis.toUpperCase()+' limit</b> — moving '+dir+
    ', '+setupStepMm+' mm per step.</p>'+
    '<p>Watch the head and listen. Click <i>Step</i> to move another '+setupStepMm+
    ' mm, or <i>Grinding / blocked</i> when it stalls or hits the frame.</p>'+
    '<p class="pos">Work position: <span id="setupPos">-</span></p>';
}
function probeArm(extra){
  setupRender(probeHtml()+(extra?'<p>'+extra+'</p>':''),
    [['Step +'+setupStepMm+' mm','primary',probeStep],
     ['Grinding / blocked','',probeGrinding]]);
  updateSetupPos();
}
function setupAxisStep(axis){
  setupAxis=axis;setupLast=null;setupStepMm=null;setupJumpUncertain=false;
  setupRender(
    '<p><b>Find the '+axis.toUpperCase()+' limit.</b></p>'+
    '<p>We know roughly how far it travels, so the fast way is to jump near '+
    'the end, then creep forward until it grinds.</p>'+
    '<p class="pos">Work position: <span id="setupPos">-</span></p>',
    [['Jump near the limit ('+PROBE_JUMP+' mm)','primary',probeJump],
     ['Creep from home ('+COARSE_MM+' mm steps)','',()=>{
        setupStepMm=COARSE_MM;
        probeArm('Creeping from home. Each click moves '+COARSE_MM+' mm; '+
          'click <i>Grinding / blocked</i> when it stalls.');
     }]]);
  updateSetupPos();
}
async function updateSetupPos(){
  try{const j=await api('status');
    if(j.wpos&&$('setupPos'))$('setupPos').textContent=j.wpos.map(v=>fmt1(v)).join(', ');}
  catch(e){}
}
async function probeJump(){
  setupStepMm=FINE_MM;
  try{
    const j=await api('setup/jump',{axis:setupAxis,to:PROBE_JUMP,feed:JUMP_FEED});
    const idx=setupAxis==='x'?0:1;
    if(j.wpos)setupLast=j.wpos[idx];
    setupJumpUncertain=true;
    setupRender(probeHtml()+
      '<p>Jumped to about '+PROBE_JUMP+' mm. <b>Did it move freely, or did you '+
      'hear grinding during the jump?</b></p>',
      [['It moved freely','primary',()=>{
          setupJumpUncertain=false;
          probeArm('Creeping now: '+FINE_MM+' mm per click.');
        }],
       ['Grinding / blocked','',probeGrinding]]);
    updateSetupPos();
  }catch(e){log('jump error: '+e.message);}
}
async function probeStep(){
  const idx=setupAxis==='x'?0:1;
  try{
    const j=await api('setup/probe',{axis:setupAxis,mm:setupStepMm,feed:PROBE_FEED});
    if(j.wpos)setupLast=j.wpos[idx];
    if(setupLast!=null&&setupLast>600){
      setupRender('<p>Position passed 600 mm — something is off. Close this and check the position.</p>',
        [['Close','',setupClose]]);
      return;
    }
    probeArm('At '+fmt1(setupLast)+' mm. Another step, or did it grind?');
  }catch(e){log('probe error: '+e.message);}
}
async function probeGrinding(){
  if(setupLast==null){probeArm();return;}
  if(setupJumpUncertain){await probeRecover();return;}
  const limit=setupLast-setupStepMm;
  setupLimits[setupAxis]=limit;
  try{await api('setup/probe',{axis:setupAxis,mm:-setupStepMm,feed:PROBE_FEED});}catch(e){}
  if(setupAxis==='x'){
    setupRender('<p>Stopped and backed off. <b>X limit ≈ '+fmt1(limit)+
      ' mm</b> from home (kept a little conservative for safety).</p>'+
      '<p>Now the same for Y.</p>',
      [['Find the Y limit','primary',()=>setupAxisStep('y')]]);
  }else{
    setupRender('<p>Stopped and backed off. <b>Y limit ≈ '+fmt1(limit)+
      ' mm</b> from home.</p>',[['Finish','primary',setupDoneStep]]);
  }
}
async function probeRecover(){
  setupRender('<p>It stalled before reaching '+PROBE_JUMP+' mm, so the real limit '+
    'is closer than that and the position counter can no longer be trusted.</p>'+
    '<p>Sending it back home (it will bump gently into the corner), re-syncing, '+
    'then we creep from home in '+COARSE_MM+' mm steps.</p>',[]);
  try{
    await api('command',{gcode:'G90 G1 X0 Y0 F'+JUMP_FEED});
    for(let i=0;i<120;i++){
      await new Promise(r=>setTimeout(r,1000));
      const j=await api('status');
      if(j.connected&&j.state==='Idle')break;
    }
    await api('setup/home');
    log('re-synced at home after jump stall');
    setupStepMm=COARSE_MM;setupJumpUncertain=false;setupLast=null;
    probeArm('Back home and re-synced. Creeping in '+COARSE_MM+' mm steps.');
  }catch(e){log('recovery error: '+e.message);}
}
function setupDoneStep(){
  const x=setupLimits.x!=null?fmt1(setupLimits.x):'?';
  const y=setupLimits.y!=null?fmt1(setupLimits.y):'?';
  setupRender('<p><b>Setup complete.</b> Usable area: <b>'+x+' × '+y+' mm</b> '+
    'from your front-left home.</p>'+
    '<p>Save it? The app will remember it and update the controller&rsquo;s '+
    'max-travel settings.</p>',
    [['Save workspace','primary',async()=>{
      try{const j=await api('setup/save',{x_max:setupLimits.x,y_max:setupLimits.y});
        log('workspace saved: '+fmt1(j.workspace.x_max)+' × '+fmt1(j.workspace.y_max)+' mm');
        await loadWorkspace();setupClose();}
      catch(e){log('setup error: '+e.message);}}],
     ['Skip saving','',setupClose]]);
}
function setupManualSave(){
  const x=parseFloat($('manX').value),y=parseFloat($('manY').value);
  if(!(x>0&&y>0)){log('enter X and Y sizes first');return;}
  api('setup/save',{x_max:x,y_max:y}).then(j=>{
    log('workspace saved (manual): '+fmt1(j.workspace.x_max)+' × '+fmt1(j.workspace.y_max)+' mm');
    loadWorkspace();setupClose();}).catch(e=>log(e.message));
}
on('btnSetup',setupOpen);
on('btnSetupClose',setupClose);

// ---------- tabs ----------
function showTab(name){
  document.querySelectorAll('.tabbtn').forEach(b=>
    b.classList.toggle('active',b.dataset.tab===name));
  ['design','jobs','machine','text','materials','setup'].forEach(n=>{
    const el=$('tab-'+n);
    if(el)el.style.display=n===name?'grid':'none';});
  try{localStorage.setItem('atomstack-tab',name);}catch(e){}
}
document.querySelectorAll('.tabbtn').forEach(b=>{
  b.onclick=()=>showTab(b.dataset.tab);});
try{const t=localStorage.getItem('atomstack-tab');
  const m={prepare:'design',settings:'machine'},n=m[t]||t;
  if(['design','jobs','machine','text','materials','setup'].indexOf(n)>=0)
    showTab(n);}catch(e){}
// keep Setup pinned to the bottom of the rail, whatever the markup order
try{const sb=document.querySelector('.rail [data-tab="setup"]');
  if(sb&&sb.parentNode)sb.parentNode.appendChild(sb);}catch(e){}

// ---------- job tabs (G-code job / Image etching share one card) ----------
function showJobTab(name){
  document.querySelectorAll('.subtabbtn').forEach(b=>
    b.classList.toggle('active',b.dataset.jobtab===name));
  $('jobtab-gcode').style.display=name==='gcode'?'block':'none';
  $('jobtab-image').style.display=name==='image'?'block':'none';
  $('jobtab-svg').style.display=name==='svg'?'block':'none';
  try{localStorage.setItem('atomstack-jobtab',name);}catch(e){}
}
document.querySelectorAll('.subtabbtn').forEach(b=>{
  b.onclick=()=>showJobTab(b.dataset.jobtab);});
try{const jt=localStorage.getItem('atomstack-jobtab');
  if(jt==='image'||jt==='svg')showJobTab(jt);}catch(e){}

// ---------- zoom + global start ----------
function syncZoom(){$('zoomPct').textContent=Math.round(viewZoom*100)+'%';
  drawGrid();}
on('zoomIn',()=>{viewZoom=Math.min(16,viewZoom*1.25);syncZoom();});
on('zoomOut',()=>{viewZoom=Math.max(0.25,viewZoom/1.25);syncZoom();});
on('zoomFit',()=>{viewZoom=1;syncZoom();});
on('btnGo',()=>{
  const vis=['gcode','image','svg'].filter(n=>
    $('jobtab-'+n).style.display!=='none')[0]||'gcode';
  const b=vis==='image'?$('btnImgEtch'):vis==='svg'?$('btnSvgCut'):
    $('btnStart');
  if(b&&!b.disabled)b.click();});

// ---------- saved settings backup ----------
async function loadSavedSettings(){
  let j;try{j=await api('settings');}catch(e){return;}
  const g=j.grid;
  if(g){
    if(g.spacing!=null)$('gridSpacing').value=g.spacing;
    if(g.power!=null)$('gridPower').value=g.power;
    if(g.feed!=null)$('gridFeed').value=g.feed;
    if(g.major!=null)$('gridMajor').value=g.major;
    if(g.labels!=null)$('gridLabels').checked=!!g.labels;
    drawGrid();updateGridEst();
  }
  const rt=j.rotary;
  if(rt){
    if(rt.axis)$('rotAxis').value=rt.axis;
    if(rt.roller_d!=null)$('rotRollerD').value=rt.roller_d;
    if(rt.steps_rev!=null)$('rotStepsRev').value=rt.steps_rev;
    if(rt.cup_d!=null)$('rotCupD').value=rt.cup_d;
    if(rt.overlap!=null)$('rotOverlap').value=rt.overlap;
    if(rt.on)$('rotOn').checked=true;
    $('rotStatus').textContent=rt.on&&rt.steps_mm?
      rt.steps_mm+' steps/mm on '+String(rt.axis||'x').toUpperCase():'';
  }
  let txt='';
  if(j.work_origin)txt+='saved home: ('+fmt1(j.work_origin[0])+', '+
    fmt1(j.work_origin[1])+')';
  if(j.piece_offset)txt+=(txt?' &middot; ':'')+'piece offset ('+
    fmt1(j.piece_offset[0])+', '+fmt1(j.piece_offset[1])+')';
  const n=j.grbl?Object.keys(j.grbl).length:0;
  if(n)txt+=(txt?' &middot; ':'')+'board backup: '+(j.grbl_saved_at||'saved')+
    ' ('+n+' settings)';
  $('backupInfo').innerHTML=txt||'no settings backup yet';
  updateOffsetState(j.piece_offset);
}
function saveGridPrefs(){
  api('settings/grid',{spacing:parseFloat($('gridSpacing').value)||10,
    power:parseFloat($('gridPower').value)||20,
    feed:parseFloat($('gridFeed').value)||1500,
    major:parseFloat($('gridMajor').value)||0,
    labels:$('gridLabels').checked?1:0}).catch(()=>{});
}
['gridSpacing','gridPower','gridFeed','gridMajor','gridLabels'].forEach(id=>{
  $(id).onchange=saveGridPrefs;
});
// ---------- rotary (mug) attachment ----------
function rotWrapMM(){return Math.PI*(parseFloat($('rotCupD').value)||80)+
  (parseFloat($('rotOverlap').value)||0);}
function applyWrapWidth(){
  // Unrolled wrap: the image width becomes circumference + overlap so the
  // seam lines up; the height stays whatever was set.
  $('imgW').value=Math.round(rotWrapMM()*10)/10;
  updateImgEst();drawGrid();}
function rotSave(){
  api('rotary',{on:$('rotOn').checked,axis:$('rotAxis').value,
    roller_d:parseFloat($('rotRollerD').value)||20,
    steps_rev:parseFloat($('rotStepsRev').value)||3200,
    cup_d:parseFloat($('rotCupD').value)||80,
    overlap:parseFloat($('rotOverlap').value)||0}).then(j=>{
      log('rotary: '+j.msg);
      $('rotStatus').textContent=(j.rotary.steps_mm?
        j.rotary.steps_mm+' steps/mm on '+
        String(j.rotary.axis||'x').toUpperCase()+'':'')+
        (j.rotary.on&&!j.connected?' (applies on connect)':'');
      if(j.rotary.on)applyWrapWidth();
    }).catch(e=>log('rotary error: '+e.message));}
function rotPrefs(){return{on:$('rotOn').checked,axis:$('rotAxis').value,
    roller_d:parseFloat($('rotRollerD').value)||20,
    steps_rev:parseFloat($('rotStepsRev').value)||3200,
    cup_d:parseFloat($('rotCupD').value)||80,
    overlap:parseFloat($('rotOverlap').value)||0};}
['rotAxis','rotRollerD','rotStepsRev','rotCupD','rotOverlap'].forEach(id=>{
  $(id).onchange=()=>{if($('rotOn').checked)return rotSave();
    const p=rotPrefs();
    api('rotary',Object.assign(p,{on:false})).catch(()=>{});};});
$('rotOn').onchange=rotSave;
on('btnRotApply',rotSave);
on('btnRotTest',async()=>{try{const j=await api('rotary/test',{});
  log('rotary test: '+j.msg);}catch(e){log('rotary test error: '+e.message);}});
on('btnRotCal',()=>{
  const m=parseFloat($('rotCal').value)||0;
  if(m<=0)return log('enter the measured length of the 50 mm test line');
  const sr=Math.max(1,Math.round(
    (parseFloat($('rotStepsRev').value)||3200)*(50/m)));
  $('rotStepsRev').value=sr;
  rotSave();
  log('calibrated: steps per rev rescaled to '+sr+
    ' (measured '+m+' mm for a 50 mm line)');});
on('btnRestoreSettings',async()=>{
  if(!confirm('Apply the saved board settings backup ($$) to the machine?'))return;
  try{const j=await api('settings/restore');
    log('board settings restored ('+j.applied+' applied, '+
      (j.already_same||0)+' already correct)'+
      (j.bad&&j.bad.length?' — problems: '+j.bad.join('; '):''));}
  catch(e){log('restore error: '+e.message);}
});

setInterval(refreshPorts,3000);refreshPorts();poll();loadWorkspace();loadPiece();
loadSavedSettings();
</script></body></html>
"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def handle_error(self, request, client_address):
        # Clients (browsers, the status monitor) hang up all the time;
        # BrokenPipe/ConnectionReset noise in the log is harmless.
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError, ConnectionResetError, TimeoutError)):
            return
        super().handle_error(request, client_address)

    def _send(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/" or self.path.startswith("/index"):
            body = HTML_PAGE.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            # the whole app is one inline HTML/JS page; without this a
            # phone browser can keep running yesterday's JS for days
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/v2":
            # layout experiment: a second page, served from disk so edits
            # show up without a restart; the main page above is untouched
            try:
                with open(os.path.join(
                        os.path.dirname(os.path.abspath(__file__)),
                        "v2.html"), "rb") as f:
                    body = f.read()
            except OSError:
                body = b"<h1>v2.html missing</h1>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/api/ports":
            ports = [
                {"device": p.device, "description": p.description or ""}
                for p in list_ports.comports()
                if re.match(r"/dev/(tty(ACM|USB)|ttyAMA)\d*", p.device)
            ]
            self._send({"ports": ports})
        elif self.path == "/api/status":
            if GRBL.connected:
                try:
                    st = GRBL.status()
                except Exception as e:
                    # USB serial glitches (e.g. I/O error) should recover
                    # on their own instead of staying disconnected.
                    GRBL.try_reconnect()
                    self._send({"connected": GRBL.connected, "error": str(e)})
                    return
                if st is not None:
                    st["connected"] = True
                    st["piece_offset"] = GRBL.piece_offset
                    self._send(st)
                    return
                # Device stopped responding (powered off / unplugged).
                if not GRBL.job_running:
                    try:
                        GRBL.disconnect()
                    except Exception:
                        pass
            # Not connected (or lost the device): keep trying, so powering
            # the laser back on recovers without a restart. No-op while the
            # port is absent or a job is streaming.
            GRBL.try_reconnect()
            self._send({"connected": GRBL.connected})
        elif self.path == "/api/progress":
            self._send(GRBL.job_progress())
        elif self.path == "/api/workspace":
            self._send(load_workspace() or {})
        elif self.path == "/api/piece":
            self._send(load_piece())
        elif self.path == "/api/pieces":
            self._send({"pieces": load_settings().get("pieces") or [],
                        "imgCopies": load_settings().get("imgCopies") or []})
        elif self.path == "/api/settings":
            self._send(load_settings())
        elif self.path == "/api/materials":
            self._send({"builtin": SEED_MATERIALS,
                        "custom": [_norm_mat(x) for x in
                                   load_settings().get("materials", [])]})
        else:
            self._send({"error": "not found"}, 404)

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        path = self.path
        # Image upload arrives as raw bytes (not JSON), with the file name
        # in the X-File-Name header (URL-encoded by the browser).
        if path == "/api/image/upload":
            try:
                data = self.rfile.read(length)
                name = unquote(self.headers.get("X-File-Name") or "")
                base, w, h, fmt = save_upload(name, data)
                self._send({"ok": True, "name": base, "width": w,
                            "height": h, "format": fmt, "bytes": len(data)})
            except Exception as e:
                self._send({"error": str(e)}, 500)
            return
        if path == "/api/svg/upload":
            try:
                data = self.rfile.read(length)
                name = unquote(self.headers.get("X-File-Name") or "art.svg")
                name = re.sub(r"[^A-Za-z0-9._-]", "_", name)
                if not name.lower().endswith(".svg"):
                    name += ".svg"
                doc = svg_parse(data.decode("utf-8", "replace"))
            except Exception as e:
                self._send({"error": "SVG parse failed: %s" % e}, 400)
                return
            _SVG_DOCS[name] = doc
            try:
                os.makedirs(UPLOAD_DIR, exist_ok=True)
                with open(os.path.join(UPLOAD_DIR, name), "wb") as f:
                    f.write(data)
            except OSError:
                pass
            self._send({"ok": True, "name": name,
                        "shapes": len(doc["shapes"]),
                        "w_mm": round(doc["w_mm"], 1),
                        "h_mm": round(doc["h_mm"], 1)})
            return
        try:
            payload = json.loads(self.rfile.read(length) or b"{}")
        except json.JSONDecodeError:
            payload = {}
        try:
            if path == "/api/connect":
                GRBL.connect(payload.get("port", "/dev/ttyACM0"))
                self._send({"ok": True})
            elif path == "/api/disconnect":
                GRBL.disconnect()
                self._send({"ok": True})
            elif path == "/api/jog":
                step = float(payload.get("step", 1))
                feed = float(payload.get("feed", 1000))
                dx = float(payload.get("x", 0)) * step
                dy = float(payload.get("y", 0)) * step
                if dx or dy:
                    parts = []
                    if dx:
                        parts.append(f"X{dx:.3f}")
                    if dy:
                        parts.append(f"Y{dy:.3f}")
                    GRBL.command(f"G91 G1 {' '.join(parts)} F{feed:.0f}")
                    GRBL.command("G90")
                self._send({"ok": True})
            elif path == "/api/zero":
                GRBL.command("G10 L20 P1 X0 Y0")
                # Remember where work (0,0) is so we can show work position
                # even when the firmware's status report omits WCO.
                st = GRBL.status() or {}
                if st.get("mpos"):
                    GRBL.work_origin = st["mpos"]
                    GRBL.board_origin = st["mpos"]
                GRBL.piece_offset = None
                update_settings(work_origin=GRBL.work_origin,
                                board_origin=GRBL.board_origin,
                                piece_offset=None)
                self._send({"ok": True})
            elif path == "/api/gotohome":
                GRBL.command("M5")           # laser off
                GRBL.command("G90")          # absolute coordinates
                GRBL.command("G0 X0 Y0")
                self._send({"ok": True})
            elif path == "/api/unlock":
                self._send({"result": GRBL.unlock()})
            elif path == "/api/reset":
                GRBL.soft_reset()
                self._send({"ok": True})
            elif path == "/api/cancel":
                GRBL.cancel_job()
                self._send({"ok": True})
            elif path == "/api/pause":
                GRBL.pause_job()
                self._send({"ok": True})
            elif path == "/api/resume":
                GRBL.resume_job()
                self._send({"ok": True})
            elif path == "/api/start":
                GRBL.last_error = ""
                GRBL.start_job(payload.get("gcode", ""))
                self._send({"ok": True})

            elif path == "/api/materials":
                action = payload.get("action")
                mats = load_settings().get("materials", [])
                if action == "save":
                    m = payload.get("mat") or {}
                    name = str(m.get("name", "")).strip()
                    if not name:
                        raise ValueError("material needs a name")
                    etch_in = m.get("etch") or {}
                    if not etch_in and "power" in m:
                        etch_in = m          # legacy flat shape
                    etch = {"power": max(5.0, min(100.0,
                                                  float(etch_in.get("power", 50)))),
                            "feed": max(1.0, float(etch_in.get("feed", 1500))),
                            "step": max(0.05, min(1.0,
                                                  float(etch_in.get("step", 0.25))))}
                    mat = {"name": name[:60], "etch": etch,
                           "note": str(m.get("note", ""))[:120]}
                    cut_in = m.get("cut")
                    if cut_in is None and m.get("cut_feed") not in (None, ""):
                        cut_in = {"power": etch["power"],
                                  "feed": m["cut_feed"], "passes": 1}
                    if isinstance(cut_in, dict) and cut_in.get("feed"):
                        mat["cut"] = {
                            "power": max(5.0, min(100.0,
                                                  float(cut_in.get("power", 80)))),
                            "feed": max(1.0, float(cut_in["feed"])),
                            "passes": max(1, min(20, int(cut_in.get("passes", 1))))}
                    mats = [x for x in mats if x.get("name") != name]
                    mats.append(mat)
                elif action == "delete":
                    mats = [x for x in mats
                            if x.get("name") != payload.get("name")]
                else:
                    raise ValueError("unknown action")
                update_settings(materials=mats)
                self._send({"ok": True})
            elif path == "/api/command":
                self._send({"result": GRBL.command(payload.get("gcode", ""))})
            elif path == "/api/setup/home":
                GRBL.command("G90")
                GRBL.command("G10 L20 P1 X0 Y0")
                st = GRBL.status() or {}
                if st.get("mpos"):
                    GRBL.work_origin = st["mpos"]
                    GRBL.board_origin = st["mpos"]
                GRBL.piece_offset = None
                update_settings(work_origin=GRBL.work_origin,
                                board_origin=GRBL.board_origin,
                                piece_offset=None)
                self._send({"ok": True, "mpos": st.get("mpos")})
            elif path == "/api/setup/probe":
                axis = str(payload.get("axis", "x")).lower()
                if axis not in ("x", "y"):
                    raise ValueError("axis must be x or y")
                mm = float(payload.get("mm", 10))
                feed = float(payload.get("feed", 600))
                GRBL.command(f"G21 G91 G1 {axis.upper()}{mm:.3f} F{feed:.0f}")
                GRBL.command("G90")
                st = GRBL.wait_idle() or {}
                self._send({"ok": True, "wpos": st.get("wpos"), "mpos": st.get("mpos")})
            elif path == "/api/setup/jump":
                axis = str(payload.get("axis", "x")).lower()
                if axis not in ("x", "y"):
                    raise ValueError("axis must be x or y")
                to = float(payload.get("to", 400))
                feed = float(payload.get("feed", 1500))
                GRBL.command(f"G21 G90 G1 {axis.upper()}{to:.3f} F{feed:.0f}")
                st = GRBL.wait_idle() or {}
                self._send({"ok": True, "wpos": st.get("wpos"), "mpos": st.get("mpos"),
                            "state": st.get("state")})
            elif path == "/api/setup/save":
                # Canonical saved data is the TRAVEL DISTANCE from home
                # (x_max / y_max, in mm), not absolute corner coordinates.
                # That way a home reset or recalibration never invalidates
                # the setup: the far-corner coordinates are always
                # recomputable as  corner = home + travel.
                ws = {
                    "x_max": float(payload.get("x_max", 0)),
                    "y_max": float(payload.get("y_max", 0)),
                }
                # Record where home was when these distances were measured,
                # so the file is self-describing and the corners can be
                # derived even after an app restart.
                if GRBL.work_origin:
                    ws["home_x"] = GRBL.work_origin[0]
                    ws["home_y"] = GRBL.work_origin[1]
                ws = save_workspace(ws)
                try:
                    GRBL.command(f"$130={ws['x_max']:.3f}")
                    GRBL.command(f"$131={ws['y_max']:.3f}")
                except Exception:
                    pass
                self._send({"ok": True, "workspace": ws})
            elif path == "/api/piece":
                ws = load_workspace() or {}
                piece = {
                    "x": float(payload.get("x", 0)),
                    "y": float(payload.get("y", 0)),
                    "w": max(1.0, float(payload.get("w", 10))),
                    "h": max(1.0, float(payload.get("h", 10))),
                    "shape": (payload.get("shape")
                              if payload.get("shape")
                              in ("rect", "circle", "ellipse", "rrect",
                                  "diamond", "triangle")
                              else "rect"),
                    "r": max(0.0, min(float(payload.get("r") or 0),
                                      min(float(payload.get("w", 10)),
                                          float(payload.get("h", 10))) / 2)),
                }
                if piece["w"] > 0 and ws.get("x_max"):
                    piece["w"] = min(piece["w"], float(ws["x_max"]))
                    piece["h"] = min(piece["h"], float(ws["y_max"]))
                    piece["x"] = max(0.0, min(piece["x"], float(ws["x_max"]) - 1))
                    piece["y"] = max(0.0, min(piece["y"], float(ws["y_max"]) - 1))
                self._send({"ok": True, "piece": save_piece(piece)})
            elif path == "/api/pieces":
                items = []
                for it in (payload.get("pieces") or [])[:50]:
                    try:
                        w = max(1.0, float(it.get("w", 10)))
                        h = max(1.0, float(it.get("h", 10)))
                        sh = it.get("shape")
                        if sh not in ("rect", "circle", "ellipse", "rrect",
                                      "diamond", "triangle"):
                            sh = "rect"
                        ovr = None
                        io = it.get("ovr")
                        if isinstance(io, dict):
                            ovr = {}
                            for k in ("ep", "ef", "cp", "cf", "cn"):
                                v = io.get(k)
                                if v is None:
                                    continue
                                try:
                                    v = float(v)
                                except (TypeError, ValueError):
                                    continue
                                if v > 0:
                                    ovr[k] = v
                            ovr = ovr or None
                        items.append({
                            "x": float(it.get("x", 0)),
                            "y": float(it.get("y", 0)),
                            "w": w, "h": h, "shape": sh,
                            "r": (max(0.0, min(float(it.get("r") or 0),
                                               min(w, h) / 2.0))
                                  if sh == "rrect" else 0.0),
                            "ovr": ovr})
                    except (TypeError, ValueError, AttributeError):
                        pass
                icopies = []
                for it in (payload.get("imgCopies") or [])[:50]:
                    try:
                        icopies.append({"x": float(it.get("x", 0)),
                                        "y": float(it.get("y", 0)),
                                        "mx": bool(it.get("mx")),
                                        "my": bool(it.get("my"))})
                    except (TypeError, ValueError, AttributeError):
                        pass
                st = load_settings()
                st["pieces"] = items
                st["imgCopies"] = icopies
                save_settings(st)
                self._send({"ok": True, "pieces": items,
                            "imgCopies": icopies})
            elif path == "/api/offset":
                if not GRBL.connected:
                    raise RuntimeError("not connected")
                bo = GRBL.board_origin or GRBL.work_origin
                if not bo:
                    raise RuntimeError("set home first (Manual control → Set home here)")
                clear = bool(payload.get("clear"))
                gx = 0.0 if clear else float(payload.get("x", 0))
                gy = 0.0 if clear else float(payload.get("y", 0))
                # Shift the G54 work offset so g-code (0,0) lands on the
                # piece corner. Machine coords don't move; only the
                # reported/used work origin does.
                GRBL.command("G90")
                GRBL.command(f"G10 L2 P1 X{bo[0] + gx:.3f} Y{bo[1] + gy:.3f}")
                GRBL.work_origin = [bo[0] + gx, bo[1] + gy, 0.0]
                GRBL.piece_offset = None if clear else [gx, gy, 0.0]
                update_settings(work_origin=GRBL.work_origin,
                                board_origin=GRBL.board_origin,
                                piece_offset=GRBL.piece_offset)
                self._send({"ok": True, "piece_offset": GRBL.piece_offset})
            elif path == "/api/settings/grid":
                grid = {k: payload[k] for k in
                        ("spacing", "power", "feed", "major", "labels")
                        if k in payload}
                s = load_settings()
                g = s.get("grid") or {}
                g.update(grid)
                s["grid"] = g
                save_settings(s)
                self._send({"ok": True, "grid": g})
            elif path == "/api/rotary":
                s = load_settings()
                r = s.get("rotary") or {}
                for k in ("axis", "roller_d", "steps_rev", "cup_d", "overlap"):
                    if payload.get(k) is not None:
                        r[k] = payload[k]
                r["axis"] = "y" if str(r.get("axis")) == "y" else "x"
                on = bool(payload.get("on"))
                r["on"] = on
                msg = "not connected — applied on next connect"
                if GRBL.connected:
                    if on:
                        cur = GRBL.dump_settings()
                        if not r.get("saved"):
                            r["saved"] = {k: cur.get(k) for k in
                                          ("$100", "$101") if cur.get(k)}
                        r["steps_mm"] = round(
                            float(r.get("steps_rev", 3200)) /
                            (math.pi * float(r.get("roller_d", 20))), 4)
                        key = "$100" if r["axis"] == "x" else "$101"
                        resp = GRBL.command(f"{key}={r['steps_mm']:.4f}") or ""
                        if "error" in str(resp).lower():
                            raise RuntimeError(f"board refused {key}: {resp}")
                        msg = f"rotary on: {key}={r['steps_mm']:.4f} applied"
                    else:
                        for k, v in (r.get("saved") or {}).items():
                            GRBL.command(f"{k}={v}")
                        msg = "rotary off: original steps/mm restored"
                s["rotary"] = r
                save_settings(s)
                self._send({"ok": True, "rotary": r, "msg": msg,
                            "connected": GRBL.connected})
            elif path == "/api/rotary/test":
                if not GRBL.connected:
                    raise RuntimeError("not connected")
                r = load_settings().get("rotary") or {}
                circ = math.pi * float(r.get("cup_d", 80)) + \
                    float(r.get("overlap", 0))
                ax = "Y" if str(r.get("axis")) == "y" else "X"
                GRBL.command("M5")
                GRBL.command(f"G21")
                GRBL.command(f"G90")
                GRBL.command(f"G1 {ax}{circ:.3f} F600")
                GRBL.command(f"G1 {ax}0.000 F600")
                self._send({"ok": True,
                            "msg": f"one wrap of {circ:.1f} mm sent"})
            elif path == "/api/settings/restore":
                if GRBL.job_running:
                    raise RuntimeError("cancel the job before restoring")
                dump = (load_settings().get("grbl")) or {}
                if not dump:
                    raise RuntimeError("no board-settings backup saved yet")
                # Only rewrite settings that actually differ — re-sending
                # all 47 identical values takes about a minute.
                cur = GRBL.dump_settings()
                applied, bad, same = 0, [], 0
                for k, v in dump.items():
                    if cur.get(k) == v:
                        same += 1
                        continue
                    r = GRBL.command(f"{k}={v}") or ""
                    if "error" in str(r).lower():
                        bad.append(f"{k}={v}: {r}")
                    else:
                        applied += 1
                if applied:
                    GRBL.soft_reset()
                self._send({"ok": True, "applied": applied,
                            "already_same": same, "bad": bad})
            elif path in ("/api/grid/preview", "/api/grid/etch"):
                ws = load_workspace() or {}
                txt, n, est = build_grid_gcode(
                    ws,
                    spacing=payload.get("spacing", 10.0),
                    power_pct=payload.get("power_pct", 20.0),
                    feed=payload.get("feed", 1500.0),
                    major_every=payload.get("major_every", 50.0),
                    labels=bool(payload.get("labels", True)),
                    test=bool(payload.get("test", False)),
                    dry=bool(payload.get("dry", False)),
                )
                if path == "/api/grid/preview":
                    self._send({"ok": True, "lines": n,
                                "est_minutes": round(est, 1)})
                else:
                    if not GRBL.connected:
                        raise RuntimeError("not connected")
                    bo = GRBL.board_origin or GRBL.work_origin
                    if not bo:
                        raise RuntimeError("set home first (Manual control → Set home here)")
                    # The grid is always etched in board coordinates, so
                    # restore the board origin and drop any piece offset.
                    GRBL.command("G90")
                    GRBL.command(f"G10 L2 P1 X{bo[0]:.3f} Y{bo[1]:.3f}")
                    GRBL.work_origin = [bo[0], bo[1], 0.0]
                    GRBL.piece_offset = None
                    GRBL.last_error = ""
                    GRBL.start_job(txt)
                    self._send({"ok": True, "lines": n,
                                "est_minutes": round(est, 1)})
            elif path == "/api/piece/cut":
                pc_in = payload.get("piece") or {}
                txt, n, est = build_piece_outline_gcode(
                    pc_in,
                    power_pct=float(payload.get("power", 80.0)),
                    feed=float(payload.get("feed", 300.0)),
                    passes=int(payload.get("passes", 1)))
                if payload.get("preview"):
                    self._send({"ok": True, "lines": n,
                                "est_minutes": round(est, 1),
                                "gcode": txt})
                    return
                if not GRBL.connected:
                    raise RuntimeError("not connected")
                bo = GRBL.board_origin or GRBL.work_origin
                if not bo:
                    raise RuntimeError("set home first "
                                       "(Manual control → Set home here)")
                # Same origin logic as the image etch: with a piece
                # offset active, work (0,0) is already the piece corner;
                # otherwise anchor at board home.
                if not GRBL.piece_offset:
                    GRBL.command("G90")
                    GRBL.command(f"G10 L2 P1 X{bo[0]:.3f} Y{bo[1]:.3f}")
                    GRBL.work_origin = [bo[0], bo[1], 0.0]
                GRBL.last_error = ""
                GRBL.start_job(txt)
                self._send({"ok": True, "lines": n,
                            "est_minutes": round(est, 1)})
            elif path in ("/api/image/gcode", "/api/image/etch"):
                params = {
                    "name": payload.get("name", ""),
                    "width_mm": float(payload.get("width", 120.0)),
                    "height_mm": float(payload.get("height", 90.0)),
                    "invert": bool(payload.get("invert", True)),
                    "power_pct": float(payload.get("power_pct", 85.0)),
                    "feed": float(payload.get("feed", 1500.0)),
                    "step": float(payload.get("step", 0.25)),
                    "contrast": float(payload.get("contrast", 25.0)),
                    "brightness": float(payload.get("brightness", 15.0)),
                    "gamma": float(payload.get("gamma", 1.0)),
                    "black_pct": float(payload.get("black_pct", 10.0)),
                    "white_pct": float(payload.get("white_pct", 100.0)),
                    "x_mm": float(payload.get("x", 0.0)),
                    "y_mm": float(payload.get("y", 0.0)),
                    "bg_remove": bool(payload.get("bg_remove", False)),
                    "bg_tol": float(payload.get("bg_tol", 25.0)),
                    "mask_b64": payload.get("mask") or None,
                    "mirror_x": bool(payload.get("mirror_x", False)),
                    "mirror_y": bool(payload.get("mirror_y", False)),
                    "rotary_axis": payload.get("rotary_axis") or "x",
                }
                # Optional piece-shape clip: rows are cut off at the
                # workpiece outline. Batch mode clips against the active
                # piece and shifts the geometry for the other copies,
                # which is exact while the pieces share a shape size.
                cl = payload.get("clip")
                if isinstance(cl, dict):
                    params["clip"] = {
                        "shape": cl.get("shape") or "rect",
                        "x": float(cl.get("x", 0)),
                        "y": float(cl.get("y", 0)),
                        "w": max(0.0, float(cl.get("w", 0))),
                        "h": max(0.0, float(cl.get("h", 0))),
                        "r": max(0.0, float(cl.get("r") or 0)),
                    }
                txt, n, est, stats = build_image_gcode(**params)
                # Batch mode: repeat the same etch on every piece. The
                # base text carries the placement for the active piece;
                # each other piece gets a copy shifted by the delta
                # between piece corners, laser off between chunks.
                batch = payload.get("pieces") or []
                if len(batch) > 1:
                    act = max(0, min(len(batch) - 1,
                                     int(payload.get("active", 0))))
                    ax = float(batch[act].get("x", 0))
                    ay = float(batch[act].get("y", 0))
                    chunks = [txt]
                    for i2, pc in enumerate(batch):
                        if i2 == act:
                            continue
                        pmx = bool(pc.get("mx"))
                        pmy = bool(pc.get("my"))
                        if pmx != bool(params.get("mirror_x")) or \
                           pmy != bool(params.get("mirror_y")):
                            # this copy is mirrored differently: rebuild
                            r2 = build_image_gcode(**{
                                **params, "mirror_x": pmx, "mirror_y": pmy})
                            base = r2[0]
                        else:
                            base = txt
                        chunks.append(shift_gcode(
                            base,
                            float(pc.get("x", 0)) - ax,
                            float(pc.get("y", 0)) - ay))
                    txt = "\nM5\n".join(chunks)
                    n = len(txt.splitlines())
                    est = est * len(chunks)
                if path == "/api/image/gcode":
                    resp = {"ok": True, "lines": n,
                            "est_minutes": round(est, 1), "stats": stats}
                    if not payload.get("stats_only"):
                        resp["gcode"] = txt
                    self._send(resp)
                else:
                    if not GRBL.connected:
                        raise RuntimeError("not connected")
                    bo = GRBL.board_origin or GRBL.work_origin
                    if not bo:
                        raise RuntimeError("set home first (Manual control → Set home here)")
                    # The image is generated in work coordinates, already
                    # carrying its x/y placement. With a piece offset
                    # active, work (0,0) is already the piece corner, so
                    # the image lands on the piece at the placed offset.
                    # Without one, anchor at board home like grid etch.
                    if not GRBL.piece_offset:
                        GRBL.command("G90")
                        GRBL.command(f"G10 L2 P1 X{bo[0]:.3f} Y{bo[1]:.3f}")
                        GRBL.work_origin = [bo[0], bo[1], 0.0]
                    GRBL.last_error = ""
                    GRBL.start_job(txt)
                    self._send({"ok": True, "lines": n,
                                "est_minutes": round(est, 1)})
            elif path in ("/api/text/preview", "/api/text/cut"):
                doc = text_to_doc(str(payload.get("text", "")),
                                  float(payload.get("size_mm", 20) or 20),
                                  str(payload.get("font", "sans")))
                x_mm = float(payload.get("x", 0.0))
                y_mm = float(payload.get("y", 0.0))
                if path == "/api/text/preview":
                    loops = [{"pts": [[round(a, 3), round(b, 3)]
                                      for a, b in pts],
                              "closed": c}
                             for pts, c in svg_work_loops(doc, 1.0,
                                                          x_mm, y_mm)]
                    self._send({"ok": True, "loops": loops})
                else:
                    if not doc["shapes"]:
                        raise RuntimeError("nothing to cut — type "
                                           "some text first")
                    txt, n, est = build_svg_gcode(
                        doc, 1.0, x_mm, y_mm,
                        int(payload.get("passes", 1)),
                        float(payload.get("feed", 300.0)),
                        float(payload.get("power", 80.0)), 0.0, "in")
                    if not GRBL.connected:
                        raise RuntimeError("not connected")
                    bo = GRBL.board_origin or GRBL.work_origin
                    if not bo:
                        raise RuntimeError(
                            "set home first "
                            "(Manual control → Set home here)")
                    if not GRBL.piece_offset:
                        GRBL.command("G90")
                        GRBL.command(
                            f"G10 L2 P1 X{bo[0]:.3f} Y{bo[1]:.3f}")
                        GRBL.work_origin = [bo[0], bo[1], 0.0]
                    GRBL.last_error = ""
                    GRBL.start_job(txt)
                    self._send({"ok": True, "lines": n,
                                "est_minutes": round(est, 1)})
            elif path in ("/api/svg/preview", "/api/svg/cut"):
                doc = _SVG_DOCS.get(payload.get("name"))
                if not doc:
                    raise RuntimeError("no SVG loaded — open one first")
                width = float(payload.get("width_mm") or 0)
                if width <= 0:
                    width = doc["w_mm"] or 100.0
                scale = width / doc["w_mm"] if doc["w_mm"] > 0 else 1.0
                x_mm = float(payload.get("x", 0.0))
                y_mm = float(payload.get("y", 0.0))
                if path == "/api/svg/preview":
                    loops = [{"pts": [[round(a, 3), round(b, 3)]
                                      for a, b in pts],
                              "closed": c}
                             for pts, c in svg_work_loops(doc, scale,
                                                          x_mm, y_mm)]
                    self._send({"ok": True, "loops": loops})
                else:
                    txt, n, est = build_svg_gcode(
                        doc, scale, x_mm, y_mm,
                        int(payload.get("passes", 1)),
                        float(payload.get("feed", 300.0)),
                        float(payload.get("power", 80.0)),
                        float(payload.get("kerf", 0.0)),
                        payload.get("kerf_dir", "in"))
                    # Batch mode: cut the same artwork on every piece,
                    # shifted by the delta between piece corners.
                    batch = payload.get("pieces") or []
                    if len(batch) > 1:
                        act = max(0, min(len(batch) - 1,
                                         int(payload.get("active", 0))))
                        ax = float(batch[act].get("x", 0))
                        ay = float(batch[act].get("y", 0))
                        chunks = [txt]
                        for i2, pc in enumerate(batch):
                            if i2 == act:
                                continue
                            chunks.append(shift_gcode(
                                txt,
                                float(pc.get("x", 0)) - ax,
                                float(pc.get("y", 0)) - ay))
                        txt = "\nM5\n".join(chunks)
                        n = len(txt.splitlines())
                        est = est * len(chunks)
                    if not GRBL.connected:
                        raise RuntimeError("not connected")
                    bo = GRBL.board_origin or GRBL.work_origin
                    if not bo:
                        raise RuntimeError(
                            "set home first (Manual control → Set home)")
                    if not GRBL.piece_offset:
                        GRBL.command("G90")
                        GRBL.command(
                            f"G10 L2 P1 X{bo[0]:.3f} Y{bo[1]:.3f}")
                        GRBL.work_origin = [bo[0], bo[1], 0.0]
                    GRBL.last_error = ""
                    GRBL.start_job(txt)
                    self._send({"ok": True, "lines": n,
                                "est_minutes": round(est, 1)})
            else:
                self._send({"error": "not found"}, 404)
        except Exception as e:
            self._send({"error": str(e)}, 500)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8765)
    args = ap.parse_args()
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    print(f"Atomstack controller running at http://127.0.0.1:{args.port}")
    print("Available serial ports:")
    for p in list_ports.comports():
        if re.match(r"/dev/(tty(ACM|USB)|ttyAMA)\d*", p.device):
            print(f"  {p.device}  {p.description}")
    # Auto-connect at startup so restarts recover without manual clicks.
    # USB enumeration can lag behind boot, so retry in the background
    # instead of blocking the HTTP server on a single attempt.
    def _refresh_board_settings():
        if not GRBL.connected:
            return
        try:
            dump = GRBL.dump_settings()
            if dump:
                update_settings(grbl=dump,
                                grbl_saved_at=time.strftime("%Y-%m-%d %H:%M:%S"))
                print(f"Board settings backup refreshed ({len(dump)} settings)")
        except Exception as e:
            print(f"Could not refresh board settings backup: {e}")

    def _autoconnect():
        for _ in range(12):
            if GRBL.try_reconnect():
                print(f"Connected to {GRBL.last_port}")
                _refresh_board_settings()
                return
            time.sleep(2.5)
    threading.Thread(target=_autoconnect, daemon=True).start()
    # Restore remembered origins/offsets/prefs, and refresh the board
    # settings ($$) backup whenever the machine is reachable.
    saved = load_settings()
    if saved.get("work_origin"):
        GRBL.work_origin = saved["work_origin"]
    if saved.get("board_origin"):
        GRBL.board_origin = saved["board_origin"]
    if saved.get("piece_offset"):
        GRBL.piece_offset = saved["piece_offset"]
    _refresh_board_settings()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()