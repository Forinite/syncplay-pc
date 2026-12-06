"""Playback (mpv) and audio extraction (ffmpeg) for SyncPlay PC."""
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
VIDEO_EXT = {".mp4", ".mkv", ".avi", ".mov", ".webm", ".wmv", ".flv", ".m4v", ".mpg", ".mpeg", ".ts", ".3gp"}
AUDIO_OK = {".mp3", ".ogg", ".oga", ".flac", ".wav", ".m4a", ".aac", ".opus"}   # sent as they are


IS_WIN = sys.platform.startswith("win")
NOWIN = {"creationflags": 0x08000000} if IS_WIN else {}        # no flashing console window for ffmpeg/ffprobe


def _tool_dirs():
    """Where a packaged build keeps mpv and ffmpeg: <app folder>/tools/<name>/ (also next to the app)."""
    base = os.path.dirname(sys.executable) if getattr(sys, "frozen", False) else HERE
    dirs = [base, getattr(sys, "_MEIPASS", base), HERE]
    tools = os.path.join(base, "tools")
    if os.path.isdir(tools):
        dirs.append(tools)
        for d in sorted(os.listdir(tools)):
            dirs += [os.path.join(tools, d), os.path.join(tools, d, "bin")]
    return dirs


def find_tool(name):
    exe = name + (".exe" if IS_WIN else "")
    for d in _tool_dirs():
        f = os.path.join(d, exe)
        if os.path.isfile(f):
            return f
    return shutil.which(name)


# --------------------------------------------------------------------------------------
# ffmpeg
# --------------------------------------------------------------------------------------

def probe_duration_ms(path):
    ffprobe = find_tool("ffprobe")
    if not ffprobe:
        return 0
    try:
        out = subprocess.run([ffprobe, "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", path],
                             capture_output=True, text=True, timeout=30, **NOWIN).stdout.strip()
        return int(float(out) * 1000)
    except Exception:
        return 0


def extract_audio(video_path, out_path, bitrate_k=96, progress=None):
    """Video -> MP3 (the format every phone can stream). Raises RuntimeError if ffmpeg is missing or fails."""
    ffmpeg = find_tool("ffmpeg")
    if not ffmpeg:
        raise RuntimeError("ffmpeg not found. Install it (Windows: winget install ffmpeg) or put ffmpeg.exe next to the app.")
    total = probe_duration_ms(video_path)
    cmd = [ffmpeg, "-y", "-nostdin", "-i", video_path, "-vn", "-sn", "-dn", "-c:a", "libmp3lame",
           "-b:a", "%dk" % bitrate_k, "-ar", "44100", "-ac", "2", "-nostats", "-progress", "pipe:1", out_path]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True, **NOWIN)
    for line in proc.stdout:
        if line.startswith("out_time_us=") and total and progress:
            try:
                progress(min(99, int(int(line.split("=")[1]) / 1000 * 100 / total)))
            except ValueError:
                pass
    if proc.wait() != 0 or not os.path.exists(out_path):
        raise RuntimeError("ffmpeg could not extract the audio (does the video have an audio track?)")
    if progress:
        progress(100)


# --------------------------------------------------------------------------------------
# Players
# --------------------------------------------------------------------------------------

class Player:
    """Base: prepare early, then start at an exact moment on this node's clock."""

    def __init__(self, node, x):
        self.node = node
        self.x = x
        self.ready = threading.Event()
        self.stopped = False

    def prepare(self):
        raise NotImplementedError

    def _go(self, late_ms):
        raise NotImplementedError

    def stop(self):
        self.stopped = True

    def start_at(self, at_ms, report):
        def run():
            clock = self.node.clock_ns
            target = at_ms * 1_000_000
            while True:                                   # sleep, then spin the last ~25 ms
                rem = target - clock()
                if rem <= 0:
                    break
                if rem > 30_000_000:
                    time.sleep((rem - 25_000_000) / 1e9)
            while not self.ready.is_set() and not self.stopped:   # not loaded yet: join as soon as it is
                self.ready.wait(0.05)
            if self.stopped:
                return
            late = (clock() - target) / 1e6
            self._go(late)
            report(late)
        threading.Thread(target=run, daemon=True).start()


class FakePlayer(Player):
    """For tests without mpv: records the real moment playback would start."""

    def prepare(self):
        self.ready.set()

    def _go(self, late_ms):
        self.node.played[self.x.id] = time.monotonic()


class MpvPlayer(Player):
    """mpv started paused, then un-paused over its JSON IPC at the exact moment.
    kind 'file'  : plays a local file (the video or audio this PC is sending)
    kind 'stdin' : plays audio that is still arriving, fed from the growing file"""

    def __init__(self, node, x, mpv_path):
        super().__init__(node, x)
        self.mpv = mpv_path
        self.proc = None
        self.ipc = None
        self.is_win = sys.platform.startswith("win")
        self.path = (r"\\.\pipe\syncplay-%d-%s" % (os.getpid(), x.id)) if self.is_win else "/tmp/syncplay-%d-%s.sock" % (os.getpid(), x.id)

    def prepare(self):
        threading.Thread(target=self._prepare, daemon=True).start()

    def _prepare(self):
        x = self.x
        args = [self.mpv, "--no-config", "--pause", "--idle=no", "--no-terminal", "--keep-open=yes",
                "--input-ipc-server=" + self.path]
        if x.local_media:
            if x.local_video:
                args += ["--force-window=yes", "--title=SyncPlay: " + x.name]
            else:
                args += ["--no-video", "--force-window=no"]
            args.append(x.local_media)
            self.proc = subprocess.Popen(args, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        else:
            args += ["--no-video", "--force-window=no", "--demuxer-max-bytes=64MiB", "-"]
            self.proc = subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            threading.Thread(target=self._feed, daemon=True).start()
        self._connect_ipc()
        self.ready.set()
        self.proc.wait()
        if not self.stopped:
            self.node.post(lambda: self.node.player_ended(x))

    def _connect_ipc(self):
        for _ in range(100):
            try:
                if self.is_win:
                    self.ipc = open(self.path, "r+b", buffering=0)
                else:
                    s = socket.socket(socket.AF_UNIX)
                    s.connect(self.path)
                    self.ipc = s.makefile("rwb", buffering=0)
                threading.Thread(target=self._drain, daemon=True).start()
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("cannot reach mpv")

    def _drain(self):
        try:
            while self.ipc.read(4096):
                pass
        except Exception:
            pass

    def _feed(self):
        x, pos = self.x, 0
        try:
            while pos < x.size and not self.stopped:
                data = x.read_contig(pos, 65536)
                if data is None:
                    break
                self.proc.stdin.write(data)
                self.proc.stdin.flush()
                pos += len(data)
            self.proc.stdin.close()
        except Exception:
            pass

    def _cmd(self, *cmd):
        try:
            self.ipc.write((json.dumps({"command": list(cmd)}) + "\n").encode())
        except Exception:
            pass

    def _go(self, late_ms):
        if late_ms > 100 and self.x.local_media:
            self._cmd("seek", late_ms / 1000.0, "absolute")
        self._cmd("set_property", "pause", False)

    def stop(self):
        super().stop()
        try:
            self._cmd("quit")
            if self.proc:
                self.proc.terminate()
        except Exception:
            pass
        if not self.is_win:
            try:
                os.unlink(self.path)
            except OSError:
                pass
