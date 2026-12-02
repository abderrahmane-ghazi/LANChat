#!/usr/bin/env python3

import json
import os
import queue
import random
import secrets
import shutil
import socket
import tempfile
import threading
import time
import sys
import uuid
import customtkinter as ctk
from tkinter import filedialog

TCP_PORT = 5000
UDP_PORT = 5001
MAX_LEN = 2000
MAX_FILE = 500 * 1024 * 1024   # largest file a user may share (500 MB)
CHUNK = 64 * 1024              # transfer block size
COLORS = ["#ef4444", "#f97316", "#eab308", "#22c55e", "#14b8a6",
          "#3b82f6", "#8b5cf6", "#ec4899", "#06b6d4", "#84cc16"]


def local_ip():
    """Best-effort local LAN IP (no packets are actually sent)."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except OSError:
        try:
            return socket.gethostbyname(socket.gethostname())
        except OSError:
            return "127.0.0.1"


def pack(obj):
    return (json.dumps(obj) + "\n").encode("utf-8")  # newline-delimited JSON


def read_json(f):
    """Read one JSON line from a binary file object."""
    line = f.readline()
    if not line:
        raise ConnectionError("connection closed")
    return json.loads(line)


def fmt_size(n):
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


# SERVER

class Server:
    def __init__(self, room, host_name):
        self.room, self.host_name = room, host_name
        self.clients = {}          # socket -> {"nick":..., "color":...}
        self.lock = threading.Lock()
        self.running = False
        self.sock = None
        self.files = {}            # file id -> {"path","name","size"}
        self.tmpdir = None

    def start(self):
        self.tmpdir = tempfile.mkdtemp(prefix="lanchat_")
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind(("", TCP_PORT))  # raises OSError if port is taken
        self.sock.listen(20)
        self.running = True
        threading.Thread(target=self._accept_loop, daemon=True).start()
        threading.Thread(target=self._advertise_loop, daemon=True).start()

    def stop(self):
        self.running = False
        with self.lock:
            for c in list(self.clients):
                try:
                    c.close()
                except OSError:
                    pass
            self.clients.clear()
        try:
            self.sock.close()
        except OSError:
            pass
        self.files.clear()
        if self.tmpdir:            # shared files only live while the room is open
            shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _advertise_loop(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        data = pack({"type": "advertise", "room": self.room,
                     "host": self.host_name, "port": TCP_PORT})
        while self.running:
            try:
                s.sendto(data, ("255.255.255.255", UDP_PORT))
            except OSError:
                pass
            time.sleep(2)
        s.close()

    def _accept_loop(self):
        while self.running:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                break
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _send(self, conn, obj):
        try:
            conn.sendall(pack(obj))
            return True
        except OSError:
            return False

    def _broadcast(self, obj):
        with self.lock:
            targets = list(self.clients)
        for c in targets:
            if not self._send(c, obj):
                self._drop(c)

    def _users(self):
        with self.lock:
            return [{"nick": v["nick"], "color": v["color"]} for v in self.clients.values()]

    def _drop(self, conn):
        with self.lock:
            info = self.clients.pop(conn, None)
        try:
            conn.close()
        except OSError:
            pass
        if info and self.running:
            self._broadcast({"type": "system", "text": f"{info['nick']} left",
                             "ts": time.time()})
            self._broadcast({"type": "users", "users": self._users()})

    def _handle(self, conn):
        try:
            f = conn.makefile("rb")
            first = json.loads(f.readline())
            kind = first.get("type")
            if kind == "upload":
                self._handle_upload(conn, f, first)
                return
            if kind == "download":
                self._handle_download(conn, first)
                return
            if kind != "join":
                conn.close()
                return
            nick = (str(first.get("nick", "")).strip() or "Guest")[:20]
            with self.lock:
                taken = {v["nick"].lower() for v in self.clients.values()}
                base, n = nick, 2
                while nick.lower() in taken:
                    nick, n = f"{base}{n}", n + 1
                used = {v["color"] for v in self.clients.values()}
                free = [c for c in COLORS if c not in used] or COLORS
                color = random.choice(free)
                token = secrets.token_hex(8)   # authorises this user's file transfers
                self.clients[conn] = {"nick": nick, "color": color, "token": token}
            self._send(conn, {"type": "welcome", "nick": nick, "color": color,
                              "room": self.room, "token": token})
            self._broadcast({"type": "system", "text": f"{nick} joined",
                             "ts": time.time()})
            self._broadcast({"type": "users", "users": self._users()})
            for line in f:
                try:
                    msg = json.loads(line)
                except ValueError:
                    continue
                text = str(msg.get("text", "")).strip()[:MAX_LEN]
                if msg.get("type") == "message" and text:
                    self._broadcast({"type": "message", "sender": nick,
                                     "color": color, "text": text,
                                     "ts": time.time()})
        except (OSError, ValueError):
            pass
        finally:
            self._drop(conn)

    # ----- file transfer (each runs on its own short-lived connection)
    def _client_by_token(self, token):
        with self.lock:
            for v in self.clients.values():
                if v.get("token") == token:
                    return v
        return None

    def _handle_upload(self, conn, f, hdr):
        info = self._client_by_token(hdr.get("token"))
        if not info:
            self._send(conn, {"ok": False, "error": "Not authorised"})
            return
        name = os.path.basename(str(hdr.get("name", "")).replace("\\", "/")).strip()
        name = (name or "file")[:120]
        try:
            size = int(hdr.get("size", -1))
        except (TypeError, ValueError):
            size = -1
        if size < 0:
            self._send(conn, {"ok": False, "error": "Bad file size"})
            return
        if size > MAX_FILE:
            self._send(conn, {"ok": False,
                              "error": f"File too large (max {fmt_size(MAX_FILE)})"})
            return
        conn.settimeout(30)
        fid = uuid.uuid4().hex
        path = os.path.join(self.tmpdir, fid)   # stored under a random id, never the user's name
        self._send(conn, {"ok": True})
        left = size
        try:
            with open(path, "wb") as out:
                while left > 0:
                    chunk = f.read(min(CHUNK, left))
                    if not chunk:
                        raise OSError("upload interrupted")
                    out.write(chunk)
                    left -= len(chunk)
        except OSError:
            try:
                os.remove(path)
            except OSError:
                pass
            return
        with self.lock:
            self.files[fid] = {"path": path, "name": name, "size": size}
        self._send(conn, {"ok": True, "done": True})
        self._broadcast({"type": "file", "id": fid, "sender": info["nick"],
                         "color": info["color"], "name": name, "size": size,
                         "ts": time.time()})

    def _handle_download(self, conn, hdr):
        with self.lock:
            meta = self.files.get(str(hdr.get("id")))
        if not self._client_by_token(hdr.get("token")) or not meta:
            self._send(conn, {"ok": False, "error": "File is no longer available"})
            return
        conn.settimeout(30)
        try:
            with open(meta["path"], "rb") as src:
                conn.sendall(pack({"ok": True, "size": meta["size"]}))
                while True:
                    chunk = src.read(CHUNK)
                    if not chunk:
                        break
                    conn.sendall(chunk)
        except OSError:
            pass


# CLIENT

class Client:
    def __init__(self):
        self.sock = None
        self.inbox = queue.Queue()   # thread-safe hand-off to the GUI
        self.nick = ""
        self.color = "#3b82f6"
        self.room = ""
        self.ip = ""
        self.token = ""

    def connect(self, ip, nick):
        self.ip = ip
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.settimeout(5)
        self.sock.connect((ip, TCP_PORT))
        self.sock.sendall(pack({"type": "join", "nick": nick}))
        f = self.sock.makefile("r", encoding="utf-8", newline="\n")
        welcome = json.loads(f.readline())
        self.sock.settimeout(None)
        self.nick, self.color = welcome["nick"], welcome["color"]
        self.room = welcome["room"]
        self.token = welcome["token"]
        threading.Thread(target=self._recv_loop, args=(f,), daemon=True).start()

    def _recv_loop(self, f):
        try:
            for line in f:
                try:
                    self.inbox.put(json.loads(line))
                except ValueError:
                    pass
        except (OSError, ValueError):
            pass
        self.inbox.put({"type": "disconnected"})

    def send(self, text):
        try:
            self.sock.sendall(pack({"type": "message", "text": text}))
            return True
        except OSError:
            return False

    # ----- file transfer (worker threads report back through the inbox)
    def send_file(self, path):
        threading.Thread(target=self._upload, args=(path,), daemon=True).start()

    def download(self, fid, name, dest):
        threading.Thread(target=self._download, args=(fid, name, dest),
                         daemon=True).start()

    def _progress(self, label, done, total, state):
        """Queue a progress event, at most ~10 per second."""
        now = time.time()
        if done >= total or now - state["t"] >= 0.1:
            state["t"] = now
            self.inbox.put({"type": "progress", "label": label,
                            "done": done, "total": total})

    def _upload(self, path):
        name = os.path.basename(path)
        state = {"t": 0}
        try:
            size = os.path.getsize(path)
            with socket.create_connection((self.ip, TCP_PORT), timeout=15) as s, \
                    open(path, "rb") as src:
                s.sendall(pack({"type": "upload", "token": self.token,
                                "name": name, "size": size}))
                f = s.makefile("rb")
                reply = read_json(f)
                if not reply.get("ok"):
                    raise OSError(reply.get("error", "Upload refused"))
                sent = 0
                self._progress(f"Uploading {name}", 0, size, state)
                while True:
                    chunk = src.read(CHUNK)
                    if not chunk:
                        break
                    s.sendall(chunk)
                    sent += len(chunk)
                    self._progress(f"Uploading {name}", sent, size, state)
                if not read_json(f).get("done"):
                    raise OSError("host did not confirm the upload")
            self.inbox.put({"type": "transfer_done", "text": f"You shared {name}"})
        except (OSError, ValueError) as e:
            self.inbox.put({"type": "transfer_done", "text": f"Upload failed: {e}",
                            "error": True})

    def _download(self, fid, name, dest):
        state = {"t": 0}
        try:
            with socket.create_connection((self.ip, TCP_PORT), timeout=15) as s:
                s.sendall(pack({"type": "download", "token": self.token, "id": fid}))
                f = s.makefile("rb")
                hdr = read_json(f)
                if not hdr.get("ok"):
                    raise OSError(hdr.get("error", "Download refused"))
                size = int(hdr["size"])
                got = 0
                self._progress(f"Downloading {name}", 0, size, state)
                with open(dest, "wb") as out:
                    while got < size:
                        chunk = f.read(min(CHUNK, size - got))
                        if not chunk:
                            raise OSError("connection lost")
                        out.write(chunk)
                        got += len(chunk)
                        self._progress(f"Downloading {name}", got, size, state)
            self.inbox.put({"type": "transfer_done", "text": f"Saved {name} to {dest}"})
        except (OSError, ValueError, KeyError) as e:
            try:
                os.remove(dest)       # don't leave a half-written file behind
            except OSError:
                pass
            self.inbox.put({"type": "transfer_done", "text": f"Download failed: {e}",
                            "error": True})

    def close(self):
        try:
            self.sock.close()
        except (OSError, AttributeError):
            pass


# --------------------------------------------------------------------------
# DISCOVERY (finds hosts via UDP broadcast)
# --------------------------------------------------------------------------
class Discovery:
    def __init__(self):
        self.hosts = {}   # ip -> {"room","host","seen"}
        self.running = False

    def start(self):
        self.running = True
        threading.Thread(target=self._listen, daemon=True).start()

    def stop(self):
        self.running = False

    def _listen(self):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("", UDP_PORT))
            s.settimeout(1)
        except OSError:
            return
        while self.running:
            try:
                data, addr = s.recvfrom(2048)
                msg = json.loads(data.decode("utf-8"))
                if msg.get("type") == "advertise":
                    self.hosts[addr[0]] = {"room": msg["room"], "host": msg["host"],
                                           "seen": time.time()}
            except (socket.timeout, ValueError, KeyError):
                continue
            except OSError:
                break
        s.close()

    def active(self):
        now = time.time()
        return {ip: h for ip, h in self.hosts.items() if now - h["seen"] < 7}


# --------------------------------------------------------------------------
# GUI
# --------------------------------------------------------------------------
class App(ctk.CTk):
    def __init__(self):
        super().__init__()
        ctk.set_appearance_mode("dark")
        ctk.set_default_color_theme("blue")
        self.title("LAN Chat")
        self.geometry("880x620")
        self.minsize(640, 480)
        self.protocol("WM_DELETE_WINDOW", self.on_close)

        self.server = None
        self.client = None
        self.discovery = Discovery()
        self.muted = False
        self.transfers = 0          # uploads/downloads currently running
        self.nickname = ""
        self.container = None
        self.show_start()

    # ----- helpers
    def clear(self):
        if self.container:
            self.container.destroy()
        self.container = ctk.CTkFrame(self, fg_color="transparent")
        self.container.pack(fill="both", expand=True)

    def toggle_theme(self):
        ctk.set_appearance_mode("light" if ctk.get_appearance_mode() == "Dark" else "dark")

    def shutdown_network(self):
        self.discovery.stop()
        if self.client:
            self.client.close()
            self.client = None
        if self.server:
            self.server.stop()
            self.server = None

    # ----- start screen
    def show_start(self, error=""):
        self.shutdown_network()
        self.clear()
        card = ctk.CTkFrame(self.container, corner_radius=20)
        card.place(relx=0.5, rely=0.5, anchor="center")
        ctk.CTkLabel(card, text="💬 LAN Chat", font=("Segoe UI", 34, "bold")
                     ).pack(padx=60, pady=(36, 4))
        ctk.CTkLabel(card, text="Chat with devices on your Wi-Fi",
                     text_color="gray").pack(pady=(0, 20))
        self.nick_entry = ctk.CTkEntry(card, width=280, height=42, corner_radius=12,
                                       placeholder_text="Your nickname")
        self.nick_entry.pack(pady=8)
        self.nick_entry.insert(0, self.nickname)
        self.err_label = ctk.CTkLabel(card, text=error, text_color="#ef4444",
                                      wraplength=280)
        self.err_label.pack()
        ctk.CTkButton(card, text="Host a chat room", width=280, height=44,
                      corner_radius=12, command=self.host_clicked).pack(pady=8)
        ctk.CTkButton(card, text="Join a chat room", width=280, height=44,
                      corner_radius=12, fg_color="transparent", border_width=2,
                      command=self.join_clicked).pack(pady=8)
        ctk.CTkSwitch(card, text="Dark mode", command=self.toggle_theme
                      ).pack(pady=(14, 28))
        self.nick_entry.focus()

    def get_nick(self):
        nick = self.nick_entry.get().strip()
        if not nick:
            self.err_label.configure(text="Please enter a nickname first.")
            return None
        self.nickname = nick[:20]
        return self.nickname

    # ----- host
    def host_clicked(self):
        nick = self.get_nick()
        if not nick:
            return
        self.server = Server(f"{nick}'s room", nick)
        try:
            self.server.start()
        except OSError:
            self.server = None
            self.err_label.configure(
                text="Couldn't start the room. Is another chat already running on this device?")
            return
        self.connect_to("127.0.0.1", nick, host_ip=local_ip())

    # ----- join screen
    def join_clicked(self):
        nick = self.get_nick()
        if not nick:
            return
        self.clear()
        self.discovery.start()
        ctk.CTkLabel(self.container, text="Join a chat room",
                     font=("Segoe UI", 26, "bold")).pack(pady=(30, 4))
        ctk.CTkLabel(self.container, text="Searching your network...",
                     text_color="gray").pack()
        self.host_list = ctk.CTkScrollableFrame(self.container, width=460, height=220,
                                                corner_radius=14)
        self.host_list.pack(pady=16)
        row = ctk.CTkFrame(self.container, fg_color="transparent")
        row.pack()
        self.ip_entry = ctk.CTkEntry(row, width=240, height=40, corner_radius=12,
                                     placeholder_text="Or type host IP, e.g. 192.168.1.5")
        self.ip_entry.pack(side="left", padx=6)
        ctk.CTkButton(row, text="Connect", width=100, height=40, corner_radius=12,
                      command=lambda: self.manual_connect()).pack(side="left")
        self.join_err = ctk.CTkLabel(self.container, text="", text_color="#ef4444",
                                     wraplength=460)
        self.join_err.pack(pady=8)
        ctk.CTkButton(self.container, text="← Back", width=100, fg_color="transparent",
                      border_width=2, command=self.show_start).pack()
        self._last_hosts = None
        self.refresh_hosts()

    def refresh_hosts(self):
        if not self.discovery.running or not self.host_list.winfo_exists():
            return
        hosts = self.discovery.active()
        key = sorted(hosts)
        if key != self._last_hosts:
            self._last_hosts = key
            for w in self.host_list.winfo_children():
                w.destroy()
            if not hosts:
                ctk.CTkLabel(self.host_list, text="No rooms found yet...",
                             text_color="gray").pack(pady=30)
            for ip, h in hosts.items():
                ctk.CTkButton(
                    self.host_list, height=46, corner_radius=12, anchor="w",
                    text=f"  🟢  {h['room']}   ·   {ip}",
                    command=lambda ip=ip: self.connect_to(ip, self.nickname)
                ).pack(fill="x", pady=4)
        self.after(1000, self.refresh_hosts)

    def manual_connect(self):
        ip = self.ip_entry.get().strip()
        if ip:
            self.connect_to(ip, self.nickname)

    # ----- connect
    def connect_to(self, ip, nick, host_ip=None):
        self.client = Client()
        try:
            self.client.connect(ip, nick)
        except (OSError, ValueError, KeyError):
            self.client = None
            msg = "Host not found. Check the IP and that you're on the same network."
            if self.server:
                self.show_start(msg)
            elif hasattr(self, "join_err") and self.join_err.winfo_exists():
                self.join_err.configure(text=msg)
            return
        self.discovery.stop()
        self.show_chat(host_ip)

    # ----- chat screen
    def show_chat(self, host_ip=None):
        self.clear()
        c = self.client
        header = ctk.CTkFrame(self.container, corner_radius=0, height=60)
        header.pack(fill="x")
        title = c.room + (f"   ·   share this IP: {host_ip}" if host_ip else "")
        ctk.CTkLabel(header, text=f"💬 {title}", font=("Segoe UI", 16, "bold")
                     ).pack(side="left", padx=16, pady=14)
        ctk.CTkButton(header, text="Leave", width=70, fg_color="#ef4444",
                      hover_color="#b91c1c", command=self.show_start
                      ).pack(side="right", padx=12)
        self.count_label = ctk.CTkLabel(header, text="👥 1")
        self.count_label.pack(side="right", padx=8)
        ctk.CTkSwitch(header, text="Dark", command=self.toggle_theme, width=60
                      ).pack(side="right", padx=8)
        self.mute_switch = ctk.CTkSwitch(header, text="Mute", width=60,
                                         command=lambda: setattr(
                                             self, "muted", bool(self.mute_switch.get())))
        self.mute_switch.pack(side="right", padx=8)

        body = ctk.CTkFrame(self.container, fg_color="transparent")
        body.pack(fill="both", expand=True, padx=10, pady=10)
        side = ctk.CTkFrame(body, width=170, corner_radius=14)
        side.pack(side="right", fill="y", padx=(10, 0))
        side.pack_propagate(False)
        ctk.CTkLabel(side, text="Online", font=("Segoe UI", 14, "bold")).pack(pady=10)
        self.users_frame = ctk.CTkScrollableFrame(side, fg_color="transparent")
        self.users_frame.pack(fill="both", expand=True)
        self.msgs = ctk.CTkScrollableFrame(body, corner_radius=14)
        self.msgs.pack(side="left", fill="both", expand=True)

        # transfer progress strip (only packed while a transfer is running)
        self.transfer_frame = ctk.CTkFrame(self.container, fg_color="transparent")
        self.transfer_label = ctk.CTkLabel(self.transfer_frame, text="", anchor="w",
                                           font=("Segoe UI", 11))
        self.transfer_label.pack(fill="x")
        self.transfer_bar = ctk.CTkProgressBar(self.transfer_frame, height=8)
        self.transfer_bar.pack(fill="x", pady=(2, 0))

        bar = self.input_bar = ctk.CTkFrame(self.container, fg_color="transparent")
        bar.pack(fill="x", padx=10, pady=(0, 10))
        ctk.CTkButton(bar, text="📎", width=46, height=46, corner_radius=14,
                      fg_color=("#e5e7eb", "#374151"), hover_color=("#d1d5db", "#4b5563"),
                      text_color=("black", "white"), font=("Segoe UI", 18),
                      command=self.pick_file).pack(side="left", padx=(0, 8))
        self.input = ctk.CTkTextbox(bar, height=46, corner_radius=14, wrap="word")
        self.input.pack(side="left", fill="x", expand=True)
        self.input.bind("<Return>", self.on_enter)
        ctk.CTkButton(bar, text="Send ➤", width=90, height=46, corner_radius=14,
                      command=self.send).pack(side="left", padx=(8, 0))
        self.input.focus()
        self.poll()

    def on_enter(self, event):
        if event.state & 0x1:      # Shift held -> normal newline
            return None
        self.send()
        return "break"

    def send(self):
        text = self.input.get("1.0", "end").strip()
        if not text:
            return
        self.input.delete("1.0", "end")
        if not self.client or not self.client.send(text):
            self.add_system("Connection lost.")

    # ----- file sharing
    def pick_file(self):
        if not self.client:
            return
        path = filedialog.askopenfilename(title="Choose a file to share")
        if not path:
            return
        try:
            size = os.path.getsize(path)
        except OSError:
            self.add_system("Couldn't read that file.")
            return
        if size > MAX_FILE:
            self.add_system(f"File too large (max {fmt_size(MAX_FILE)}).")
        elif self.transfers:
            self.add_system("Please wait for the current transfer to finish.")
        else:
            self.transfers += 1
            self.client.send_file(path)

    def download_file(self, file):
        if not self.client:
            return
        if self.transfers:
            self.add_system("Please wait for the current transfer to finish.")
            return
        dest = filedialog.asksaveasfilename(title="Save file as",
                                            initialfile=file["name"])
        if dest:
            self.transfers += 1
            self.client.download(file["id"], file["name"], dest)

    def show_progress(self, label, done, total):
        if not self.transfer_frame.winfo_ismapped():
            self.transfer_frame.pack(fill="x", padx=16, pady=(0, 6),
                                     before=self.input_bar)
        frac = done / total if total else 1
        self.transfer_label.configure(
            text=f"{label}  ·  {int(frac * 100)}%  ({fmt_size(done)} / {fmt_size(total)})")
        self.transfer_bar.set(frac)

    def poll(self):
        """Pull network events onto the GUI thread."""
        if not self.client:
            return
        try:
            while True:
                m = self.client.inbox.get_nowait()
                t = m.get("type")
                if t == "message":
                    mine = m["sender"] == self.client.nick
                    self.add_bubble(m["sender"], m["text"], m["ts"], m["color"], mine)
                    if not mine and not self.muted:
                        self.beep()
                elif t == "file":
                    mine = m["sender"] == self.client.nick
                    self.add_bubble(m["sender"], "", m["ts"], m["color"], mine, file=m)
                    if not mine and not self.muted:
                        self.beep()
                elif t == "progress":
                    self.show_progress(m["label"], m["done"], m["total"])
                elif t == "transfer_done":
                    self.transfers = max(0, self.transfers - 1)
                    self.transfer_frame.pack_forget()
                    self.add_system(m["text"])
                elif t == "system":
                    self.add_system(m["text"])
                elif t == "users":
                    self.update_users(m["users"])
                elif t == "disconnected":
                    self.show_start("Connection lost. The host may have left the room.")
                    return
        except queue.Empty:
            pass
        self.after(100, self.poll)

    def update_users(self, users):
        for w in self.users_frame.winfo_children():
            w.destroy()
        for u in users:
            you = " (you)" if u["nick"] == self.client.nick else ""
            ctk.CTkLabel(self.users_frame, text=f"● {u['nick']}{you}",
                         text_color=u["color"], anchor="w").pack(fill="x", padx=6, pady=2)
        self.count_label.configure(text=f"👥 {len(users)}")

    def add_system(self, text):
        ctk.CTkLabel(self.msgs, text=text, text_color="gray",
                     font=("Segoe UI", 11, "italic")).pack(pady=4)
        self.scroll_down()

    def add_bubble(self, sender, text, ts, color, mine, file=None):
        row = ctk.CTkFrame(self.msgs, fg_color="transparent")
        row.pack(fill="x", pady=3)
        bubble = ctk.CTkFrame(row, corner_radius=16,
                              fg_color="#2563eb" if mine else ("#e5e7eb", "#374151"))
        bubble.pack(side="right" if mine else "left", padx=6)
        stamp = time.strftime("%H:%M", time.localtime(ts))
        if not mine:
            ctk.CTkLabel(bubble, text=sender, text_color=color,
                         font=("Segoe UI", 11, "bold")
                         ).pack(anchor="w", padx=12, pady=(6, 0))
        fg = "white" if mine else ("black", "white")
        if file:
            ctk.CTkLabel(bubble, text=f"📄 {file['name']}", wraplength=300,
                         justify="left", font=("Segoe UI", 13, "bold"), text_color=fg
                         ).pack(anchor="w", padx=12, pady=(4 if mine else 0, 0))
            ctk.CTkLabel(bubble, text=fmt_size(file["size"]), font=("Segoe UI", 11),
                         text_color=("#dbeafe" if mine else "gray")
                         ).pack(anchor="w", padx=12)
            if not mine:
                ctk.CTkButton(bubble, text="⬇ Download", width=110, height=28,
                              corner_radius=10,
                              command=lambda: self.download_file(file)
                              ).pack(anchor="w", padx=12, pady=(4, 0))
        else:
            ctk.CTkLabel(bubble, text=text, wraplength=340, justify="left",
                         text_color=fg
                         ).pack(anchor="w", padx=12, pady=(4 if mine else 0, 0))
        ctk.CTkLabel(bubble, text=stamp, font=("Segoe UI", 9),
                     text_color=("#dbeafe" if mine else "gray")
                     ).pack(anchor="e", padx=12, pady=(0, 5))
        self.scroll_down()

    def scroll_down(self):
        self.update_idletasks()
        self.msgs._parent_canvas.yview_moveto(1.0)

    def beep(self):
        try:
            if sys.platform.startswith("win"):
                import winsound
                winsound.MessageBeep()
            else:
                self.bell()
        except Exception:
            pass

    def on_close(self):
        self.shutdown_network()
        self.destroy()


if __name__ == "__main__":
    App().mainloop()