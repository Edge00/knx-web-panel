#!/usr/bin/env python3
"""
KNX 本地智能家居网页控制面板服务端
零第三方依赖，使用 Python 3 标准库连接 KanonBUS / eibd (TCP 6720) 网关。
"""
import json
import os
import queue
import socket
import struct
import sys
import threading
import time
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "devices.json")
STATIC_DIR = os.path.join(BASE_DIR, "static")


def ga_encode(ga_s: str) -> int:
    m, mid, s = [int(x) for x in ga_s.strip().split("/")]
    return ((m & 0x1F) << 11) | ((mid & 0x07) << 8) | (s & 0xFF)


def ga_str(ga: int) -> str:
    return f"{(ga >> 11) & 0x1F}/{(ga >> 8) & 0x07}/{ga & 0xFF}"


def ia_str(ia: int) -> str:
    return f"{(ia >> 12) & 0x0F}.{(ia >> 8) & 0x0F}.{ia & 0xFF}"


def decode_dpt9(data: bytes):
    if len(data) != 2:
        return None
    raw = (data[0] << 8) | data[1]
    sign = (raw >> 15) & 0x01
    exp = (raw >> 11) & 0x0F
    mant = raw & 0x07FF
    if sign:
        mant = -(2048 - mant)
    val = (0.01 * mant) * (1 << exp)
    return round(val, 2)


def encode_dpt9(val: float) -> bytes:
    # Encode float to KNX DPT 9.001 (2-byte float)
    v = float(val) * 100.0
    exp = 0
    while v < -2048.0 or v > 2047.0:
        v /= 2.0
        exp += 1
    mant = int(round(v))
    sign = 1 if mant < 0 else 0
    if mant < 0:
        mant = (2048 + mant) & 0x07FF
    raw = (sign << 15) | ((exp & 0x0F) << 11) | (mant & 0x07FF)
    return struct.pack("!H", raw)


def eib_recv(sock: socket.socket):
    hdr = b""
    while len(hdr) < 2:
        chunk = sock.recv(2 - len(hdr))
        if not chunk:
            return None
        hdr += chunk
    length = struct.unpack("!H", hdr)[0]
    body = b""
    while len(body) < length:
        chunk = sock.recv(length - len(body))
        if not chunk:
            return None
        body += chunk
    return body


def eib_send(sock: socket.socket, body: bytes):
    sock.sendall(struct.pack("!H", len(body)) + body)


class KNXManager:
    def __init__(self, config_path: str):
        self.config_path = config_path
        self.lock = threading.RLock()
        self.send_lock = threading.Lock()
        self.config = self._load_config()
        self.sock = None
        self.connected = False
        self.states = {}          # ga -> 0 or 1 (1-bit)
        self.values = {}          # ga -> numeric value (1-byte or 2-byte)
        self.sensors = {}         # ga -> { value, raw, ts }
        self.recent_events = deque(maxlen=120)
        self._last_event_key = None
        self._last_event_ts = 0.0
        self.sse_clients = set()
        self.sse_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)

    def _load_config(self):
        with open(self.config_path, "r", encoding="utf-8") as f:
            return json.load(f)

    def _save_config(self):
        tmp = self.config_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.config, f, ensure_ascii=False, indent=2)
        os.replace(tmp, self.config_path)

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        self._close_sock()

    def _close_sock(self):
        with self.send_lock:
            if self.sock:
                try:
                    self.sock.close()
                except Exception:
                    pass
                self.sock = None
        if self.connected:
            self.connected = False
            self.broadcast("connection", {"connected": False})

    def broadcast(self, event_type: str, payload: dict):
        msg = f"event: {event_type}\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"
        with self.sse_lock:
            dead = []
            for q in self.sse_clients:
                try:
                    q.put_nowait(msg)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                self.sse_clients.discard(q)

    def add_sse_client(self) -> queue.Queue:
        q = queue.Queue(maxsize=100)
        with self.sse_lock:
            self.sse_clients.add(q)
        return q

    def remove_sse_client(self, q: queue.Queue):
        with self.sse_lock:
            self.sse_clients.discard(q)

    def _run_loop(self):
        while not self._stop.is_set():
            gw = self.config.get("gateway", {})
            host = gw.get("host", "192.168.0.123")
            port = int(gw.get("port", 6720))
            try:
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.settimeout(5.0)
                s.connect((host, port))
                eib_send(s, struct.pack("!HHB", 0x0026, 0, 0))
                resp = eib_recv(s)
                if not resp or resp[:2] != b"\x00\x26":
                    raise RuntimeError(f"Unexpected eibd handshake: {resp}")
                s.settimeout(1.5)
                with self.send_lock:
                    self.sock = s
                self.connected = True
                print(f"[KNX] Connected to {host}:{port}", flush=True)
                self.broadcast("connection", {"connected": True})

                # Sync initial states in a separate thread
                threading.Thread(target=self.refresh_all_states, daemon=True).start()

                while not self._stop.is_set():
                    try:
                        pkt = eib_recv(s)
                        if pkt is None:
                            raise ConnectionError("Gateway closed connection")
                        self._handle_packet(pkt)
                    except socket.timeout:
                        continue
            except Exception as e:
                print(f"[KNX] Connection error: {e}; retrying in 3s...", flush=True)
                self._close_sock()
                time.sleep(3.0)

    def _handle_packet(self, pkt: bytes):
        if len(pkt) < 8 or pkt[:2] != b"\x00\x27":
            return
        src, dst = struct.unpack("!HH", pkt[2:6])
        apdu = pkt[6:]
        apci = ((apdu[0] & 0x03) << 2) | ((apdu[1] & 0xC0) >> 6)
        kind = {0: "READ", 1: "RESP", 2: "WRITE"}.get(apci, f"APCI({apci})")
        if kind == "READ":
            return

        dst_s = ga_str(dst)
        src_s = ia_str(src)
        now = time.time()

        if len(apdu) == 2:
            # 1-bit / 6-bit short value (DPT 1 switch / curtain move/stop)
            val = apdu[1] & 0x3F
            if val in (0, 1):
                prev = self.states.get(dst_s)
                self.states[dst_s] = val
                if prev != val:
                    self.broadcast("state", {"ga": dst_s, "value": val, "src": src_s})
            if not dst_s.startswith("0/4/"):
                ev_key = (src_s, dst_s, kind, val)
                if not (ev_key == self._last_event_key and (now - self._last_event_ts) < 0.4):
                    self._last_event_key = ev_key
                    self._last_event_ts = now
                    ev = {
                        "ts": time.strftime("%H:%M:%S"),
                        "src": src_s,
                        "ga": dst_s,
                        "kind": kind,
                        "value": val,
                        "dpt": "1-bit",
                        "raw": apdu.hex(),
                    }
                    self.recent_events.appendleft(ev)
                    self.broadcast("event", ev)
        elif len(apdu) == 3:
            # 1-byte value (curtain % 0..255, fan speed, HVAC mode, scene)
            raw_byte = apdu[2]
            prev = self.values.get(dst_s)
            self.values[dst_s] = raw_byte
            if prev != raw_byte:
                self.broadcast("value", {"ga": dst_s, "value": raw_byte, "dpt": "1-byte", "src": src_s})
            pct = round(raw_byte * 100 / 255)
            ev_key = (src_s, dst_s, kind, raw_byte)
            if not (ev_key == self._last_event_key and (now - self._last_event_ts) < 0.4):
                self._last_event_key = ev_key
                self._last_event_ts = now
                ev = {
                    "ts": time.strftime("%H:%M:%S"),
                    "src": src_s,
                    "ga": dst_s,
                    "kind": kind,
                    "value": f"{raw_byte} ({pct}%)",
                    "dpt": "1-byte",
                    "raw": apdu.hex(),
                }
                self.recent_events.appendleft(ev)
                self.broadcast("event", ev)
        elif len(apdu) == 4:
            # 2-byte float (DPT 9: temperature / humidity / sensor)
            val = decode_dpt9(apdu[2:4])
            prev = self.values.get(dst_s)
            self.values[dst_s] = val
            if prev != val:
                self.broadcast("value", {"ga": dst_s, "value": val, "dpt": "2-byte", "src": src_s})
            sensor_info = {"ga": dst_s, "value": val, "raw": apdu[2:4].hex(), "ts": time.strftime("%H:%M:%S")}
            old = self.sensors.get(dst_s)
            self.sensors[dst_s] = sensor_info
            if not old or old.get("value") != val:
                self.broadcast("sensor", sensor_info)
            if not dst_s.startswith("0/4/"):
                ev_key = (src_s, dst_s, kind, val)
                if not (ev_key == self._last_event_key and (now - self._last_event_ts) < 0.4):
                    self._last_event_key = ev_key
                    self._last_event_ts = now
                    ev = {
                        "ts": time.strftime("%H:%M:%S"),
                        "src": src_s,
                        "ga": dst_s,
                        "kind": kind,
                        "value": val,
                        "dpt": "2-byte",
                        "raw": apdu.hex(),
                    }
                    self.recent_events.appendleft(ev)
                    self.broadcast("event", ev)

    def write_bool(self, ga_s: str, value: int) -> bool:
        val = 1 if int(value) else 0
        ga = ga_encode(ga_s)
        pkt = struct.pack("!HHBB", 0x0027, ga, 0x00, 0x80 | val)
        with self.send_lock:
            if not self.sock:
                return False
            eib_send(self.sock, pkt)
        # Optimistically update ctrl_ga state
        self.states[ga_s] = val
        self.broadcast("state", {"ga": ga_s, "value": val, "src": "web"})
        return True

    def write_byte(self, ga_s: str, value: int) -> bool:
        val = max(0, min(255, int(value)))
        ga = ga_encode(ga_s)
        pkt = struct.pack("!HHBBB", 0x0027, ga, 0x00, 0x80, val)
        with self.send_lock:
            if not self.sock:
                return False
            eib_send(self.sock, pkt)
        self.values[ga_s] = val
        self.broadcast("value", {"ga": ga_s, "value": val, "dpt": "1-byte", "src": "web"})
        return True

    def write_dpt9(self, ga_s: str, value: float) -> bool:
        val = round(float(value), 1)
        ga = ga_encode(ga_s)
        encoded = encode_dpt9(val)
        pkt = struct.pack("!HHBB", 0x0027, ga, 0x00, 0x80) + encoded
        with self.send_lock:
            if not self.sock:
                return False
            eib_send(self.sock, pkt)
        self.values[ga_s] = val
        self.broadcast("value", {"ga": ga_s, "value": val, "dpt": "2-byte", "src": "web"})
        return True

    def read_ga(self, ga_s: str) -> bool:
        ga = ga_encode(ga_s)
        pkt = struct.pack("!HHBB", 0x0027, ga, 0x00, 0x00)
        with self.send_lock:
            if not self.sock:
                return False
            eib_send(self.sock, pkt)
        return True

    def refresh_all_states(self):
        with self.lock:
            gas = [d["status_ga"] for d in self.config.get("devices", []) if d.get("status_ga")]
        for ga_s in gas:
            if not self.connected:
                break
            try:
                self.read_ga(ga_s)
            except Exception:
                break
            time.sleep(0.06)

    def pulse(self, ctrl_ga: str, duration: float = 3.0):
        def _worker():
            self.write_bool(ctrl_ga, 1)
            time.sleep(max(0.5, min(duration, 15.0)))
            self.write_bool(ctrl_ga, 0)
        threading.Thread(target=_worker, daemon=True).start()

    def get_snapshot(self):
        with self.lock:
            return {
                "connected": self.connected,
                "gateway": self.config.get("gateway", {}),
                "devices": self.config.get("devices", []),
                "states": dict(self.states),
                "values": dict(self.values),
                "sensors": dict(self.sensors),
                "recent_events": list(self.recent_events),
            }

    def add_device(self, data: dict):
        with self.lock:
            dev = {
                "id": data.get("id") or f"dev_{uuid.uuid4().hex[:8]}",
                "type": (data.get("type") or "light").strip(),
                "name": (data.get("name") or "未命名设备").strip(),
                "room": (data.get("room") or "未分组").strip(),
                "ctrl_ga": data["ctrl_ga"].strip(),
                "status_ga": (data.get("status_ga") or "").strip(),
                "identified": bool(data.get("identified", True)),
            }
            for extra in (
                "mode_ga", "mode_status_ga", "fan_ga", "fan_status_ga",
                "temp_ga", "temp_status_ga", "room_temp_ga",
                "sheer_ctrl_ga", "sheer_status_ga", "pos_ga", "pos_status_ga",
            ):
                if data.get(extra):
                    dev[extra] = str(data[extra]).strip()
            self.config.setdefault("devices", []).append(dev)
            self._save_config()
            devices = list(self.config["devices"])
        self.broadcast("devices", {"devices": devices})
        if dev["status_ga"]:
            threading.Thread(target=self.read_ga, args=(dev["status_ga"],), daemon=True).start()
        return dev

    def update_device(self, dev_id: str, data: dict):
        with self.lock:
            target = None
            for d in self.config.get("devices", []):
                if d["id"] == dev_id:
                    target = d
                    break
            if not target:
                return None
            for k in ("name", "room", "ctrl_ga", "status_ga"):
                if k in data and data[k] is not None:
                    target[k] = str(data[k]).strip()
            if "identified" in data:
                target["identified"] = bool(data["identified"])
            self._save_config()
            devices = list(self.config["devices"])
        self.broadcast("devices", {"devices": devices})
        return target

    def delete_device(self, dev_id: str) -> bool:
        with self.lock:
            devs = self.config.get("devices", [])
            new_devs = [d for d in devs if d["id"] != dev_id]
            if len(new_devs) == len(devs):
                return False
            self.config["devices"] = new_devs
            self._save_config()
        self.broadcast("devices", {"devices": new_devs})
        return True


def make_handler(knx: KNXManager):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass  # keep stdout clean

        def _send_json(self, obj, code=200):
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self):
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            return json.loads(raw.decode("utf-8"))

        def do_GET(self):
            parsed = urlparse(self.path)
            path = parsed.path

            if path == "/" or path == "/index.html":
                index_path = os.path.join(STATIC_DIR, "index.html")
                with open(index_path, "rb") as f:
                    data = f.read()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return

            if path == "/api/state":
                self._send_json(knx.get_snapshot())
                return

            if path == "/api/events":
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()
                q = knx.add_sse_client()
                try:
                    # Send initial heartbeat
                    self.wfile.write(b": connected\n\n")
                    self.wfile.flush()
                    while True:
                        try:
                            msg = q.get(timeout=15)
                            self.wfile.write(msg.encode("utf-8"))
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except Exception:
                    pass
                finally:
                    knx.remove_sse_client(q)
                return

            self.send_error(404, "Not Found")

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                body = self._read_json()
            except Exception as e:
                self._send_json({"error": str(e)}, 400)
                return

            if path == "/api/switch":
                ctrl_ga = body.get("ctrl_ga")
                value = body.get("value")
                if not ctrl_ga or value is None:
                    self._send_json({"error": "ctrl_ga and value required"}, 400)
                    return
                ok = knx.write_bool(ctrl_ga, value)
                self._send_json({"ok": ok}, 200 if ok else 503)
                return

            if path == "/api/write_byte":
                ga = body.get("ga")
                value = body.get("value")
                if not ga or value is None:
                    self._send_json({"error": "ga and value required"}, 400)
                    return
                ok = knx.write_byte(ga, value)
                self._send_json({"ok": ok}, 200 if ok else 503)
                return

            if path == "/api/write_temp":
                ga = body.get("ga")
                value = body.get("value")
                if not ga or value is None:
                    self._send_json({"error": "ga and value required"}, 400)
                    return
                ok = knx.write_dpt9(ga, value)
                self._send_json({"ok": ok}, 200 if ok else 503)
                return

            if path == "/api/pulse":
                ctrl_ga = body.get("ctrl_ga")
                duration = float(body.get("duration", 3.0))
                if not ctrl_ga:
                    self._send_json({"error": "ctrl_ga required"}, 400)
                    return
                if not knx.connected:
                    self._send_json({"error": "Gateway not connected"}, 503)
                    return
                knx.pulse(ctrl_ga, duration)
                self._send_json({"ok": True})
                return

            if path == "/api/refresh":
                threading.Thread(target=knx.refresh_all_states, daemon=True).start()
                self._send_json({"ok": True})
                return

            if path == "/api/devices":
                if not body.get("ctrl_ga"):
                    self._send_json({"error": "ctrl_ga required"}, 400)
                    return
                dev = knx.add_device(body)
                self._send_json({"ok": True, "device": dev})
                return

            self.send_error(404, "Not Found")

        def do_PUT(self):
            path = urlparse(self.path).path
            if path.startswith("/api/devices/"):
                dev_id = path[len("/api/devices/"):]
                try:
                    body = self._read_json()
                except Exception as e:
                    self._send_json({"error": str(e)}, 400)
                    return
                dev = knx.update_device(dev_id, body)
                if not dev:
                    self._send_json({"error": "Not found"}, 404)
                    return
                self._send_json({"ok": True, "device": dev})
                return
            self.send_error(404, "Not Found")

        def do_DELETE(self):
            path = urlparse(self.path).path
            if path.startswith("/api/devices/"):
                dev_id = path[len("/api/devices/"):]
                ok = knx.delete_device(dev_id)
                self._send_json({"ok": ok}, 200 if ok else 404)
                return
            self.send_error(404, "Not Found")

    return Handler


def get_lan_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("192.168.0.1", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def main():
    port = int(os.environ.get("PORT", sys.argv[1] if len(sys.argv) > 1 else 8090))
    knx = KNXManager(CONFIG_PATH)
    knx.start()

    server = ThreadingHTTPServer(("0.0.0.0", port), make_handler(knx))
    lan_ip = get_lan_ip()
    print(f"========================================", flush=True)
    print(f"  KNX 智能家居网页面板已启动", flush=True)
    print(f"  本机访问: http://localhost:{port}", flush=True)
    print(f"  手机访问: http://{lan_ip}:{port}", flush=True)
    print(f"========================================", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n正在关闭服务...")
    finally:
        knx.stop()
        server.server_close()


if __name__ == "__main__":
    main()
