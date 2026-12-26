"""SyncPlay for PC. Run:  python app.py"""
import threading
import tkinter as tk
from tkinter import filedialog, messagebox, scrolledtext

from core import Node
from media import AUDIO_OK, VIDEO_EXT, FakePlayer, MpvPlayer, find_tool
from origin import prepare_origin

APP_NAME = "echo"  # the name shown in the window title, header and pop-ups

MPV = find_tool("mpv")
FFMPEG = find_tool("ffmpeg")


def player_factory(node, x):
    return MpvPlayer(node, x, MPV) if MPV else FakePlayer(node, x)


class App:
    def __init__(self, root):
        self.root = root
        self.node = None
        self.busy_text = ""
        root.title(APP_NAME)
        root.geometry("640x760")
        f = tk.Frame(root, padx=12, pady=10)
        f.pack(fill="both", expand=True)

        tk.Label(f, text=APP_NAME, font=("Segoe UI", 20, "bold"), fg="#2563EB").pack(anchor="w")
        tools = "mpv: %s    ffmpeg: %s" % ("found" if MPV else "MISSING (cannot play)", "found" if FFMPEG else "MISSING (cannot extract audio from videos)")
        tk.Label(f, text=tools, fg="#B91C1C" if not (MPV and FFMPEG) else "#047857").pack(anchor="w")

        row = tk.Frame(f); row.pack(fill="x", pady=4)
        tk.Label(row, text="Your name").pack(side="left")
        self.name = tk.Entry(row, width=16); self.name.insert(0, "PC"); self.name.pack(side="left", padx=6)
        self.start_btn = tk.Button(row, text="Start session", command=self.toggle); self.start_btn.pack(side="left")

        self.addr = tk.Label(f, text="", fg="#4B5563"); self.addr.pack(anchor="w")
        row = tk.Frame(f); row.pack(fill="x", pady=4)
        tk.Label(row, text="Connect by address").pack(side="left")
        self.conn = tk.Entry(row, width=22); self.conn.pack(side="left", padx=6)
        tk.Button(row, text="Connect", command=self.connect).pack(side="left")
        tk.Label(f, text="(devices on the same Wi-Fi/LAN find each other automatically; use this only if they do not)",
                 fg="#6B7280", font=("Segoe UI", 8)).pack(anchor="w")

        row = tk.Frame(f); row.pack(fill="x", pady=8)
        self.send_btn = tk.Button(row, text="Send a video or audio file...", command=self.send_file); self.send_btn.pack(side="left")
        self.force_btn = tk.Button(row, text="Start without waiting", command=lambda: self.call(lambda n: n.force_start())); self.force_btn.pack(side="left", padx=6)
        tk.Button(row, text="Stop / cancel", command=lambda: self.call(lambda n: n.stop_current_everywhere())).pack(side="left")

        row = tk.Frame(f); row.pack(fill="x")
        tk.Label(row, text="Start this PC earlier by (ms)").pack(side="left")
        self.offset = tk.Spinbox(row, from_=-1000, to=1000, increment=10, width=6, command=self.set_offset)
        self.offset.delete(0, "end"); self.offset.insert(0, "0"); self.offset.pack(side="left", padx=6)
        self.offset.bind("<FocusOut>", lambda e: self.set_offset())
        tk.Label(row, text="(tune if this PC is heard late/early)", fg="#6B7280", font=("Segoe UI", 8)).pack(side="left")

        self.status = tk.Label(f, text="Not running", font=("Segoe UI", 11, "bold"), anchor="w"); self.status.pack(fill="x", pady=(10, 0))
        tk.Label(f, text="Linked devices", font=("Segoe UI", 9, "bold")).pack(anchor="w")
        self.links = tk.Label(f, text="", justify="left", anchor="w"); self.links.pack(fill="x")
        tk.Label(f, text="Audio", font=("Segoe UI", 9, "bold")).pack(anchor="w", pady=(6, 0))
        self.xfer = tk.Label(f, text="", justify="left", anchor="w"); self.xfer.pack(fill="x")
        self.logbox = scrolledtext.ScrolledText(f, height=18, font=("Consolas", 8)); self.logbox.pack(fill="both", expand=True, pady=6)
        self.refresh()

    def call(self, fn):
        if self.node:
            self.node.post(lambda: fn(self.node))

    def toggle(self):
        if self.node:
            self.node.stop(); self.node = None
            self.start_btn.config(text="Start session"); self.name.config(state="normal")
            return
        self.node = Node(self.name.get() or "PC", player_factory)
        self.node.start()
        self.set_offset()
        self.start_btn.config(text="Stop session"); self.name.config(state="disabled")
        self.addr.config(text="This PC: %s : %d" % (self.node.lan.local_ip(), self.node.lan.port))

    def connect(self):
        if not self.node:
            return messagebox.showinfo(APP_NAME, "Start the session first.")
        try:
            host, port = self.conn.get().strip().rsplit(":", 1)
            self.node.connect_to(host.strip(), int(port))
        except ValueError:
            messagebox.showerror(APP_NAME, "Type the address as  192.168.1.20:45000")

    def set_offset(self):
        try:
            if self.node:
                self.node.play_offset_ms = int(self.offset.get())
        except ValueError:
            pass

    def send_file(self):
        if not self.node or not self.node.links:
            return messagebox.showinfo(APP_NAME, "Start the session and link at least one device first.")
        exts = " ".join("*" + e for e in sorted(VIDEO_EXT | AUDIO_OK))
        path = filedialog.askopenfilename(filetypes=[("Video or audio", exts), ("All files", "*.*")])
        if not path:
            return
        self.send_btn.config(state="disabled")

        def work():
            try:
                self.busy_text = "Preparing the audio..."
                prepare_origin(self.node, path, progress=lambda p: setattr(self, "busy_text", "Extracting the audio from the video: %d%%" % p))
            except Exception as e:
                msg = str(e)
                self.root.after(0, lambda: messagebox.showerror(APP_NAME, msg))
            self.busy_text = ""
            self.root.after(0, lambda: self.send_btn.config(state="normal"))
        threading.Thread(target=work, daemon=True).start()

    def refresh(self):
        n = self.node
        if n:
            self.status.config(text="%d link(s)  -  group %s" % (len(n.links), n.group))
            self.links.config(text=n.describe_links())
            self.xfer.config(text=(self.busy_text + "\n" if self.busy_text else "") + n.describe())
            x = n.current
            show = bool(x and x.parent is None and x.have and not x.ack_sent and not x.finished)
            self.force_btn.config(state="normal" if show else "disabled")
            text = "\n".join(n.log_lines[-80:])
            if text != getattr(self, "_last_log", None):
                self._last_log = text
                self.logbox.delete("1.0", "end"); self.logbox.insert("end", text); self.logbox.see("end")
        else:
            self.status.config(text="Not running")
        self.root.after(250, self.refresh)


if __name__ == "__main__":
    root = tk.Tk()
    App(root)
    root.mainloop()
