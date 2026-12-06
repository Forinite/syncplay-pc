"""LAN transport for SyncPlay PC: framed TCP links + UDP broadcast discovery.

Frame = 4-byte big-endian length + payload. The payload bytes are exactly what the Android app
sends as a Nearby payload (text control packets "TYPE|a|b", or a binary audio chunk starting 0x00).
"""
import socket
import struct
import threading
import queue
import time

BEACON_PORT = 47878
MAGIC = "SPL1"
MAX_FRAME = 1 << 20


class Link:
    def __init__(self, sock, clock_ns, on_frame, on_down, peer_addr=""):
        self.sock = sock
        self.clock_ns = clock_ns
        self.on_frame = on_frame
        self.on_down = on_down
        self.peer_addr = peer_addr
        self.id = None                      # peer device id, set once its ID frame is accepted
        self.q = queue.Queue()
        self.wlock = threading.Lock()
        self.alive = True
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

    def start(self):
        threading.Thread(target=self._reader, daemon=True).start()
        threading.Thread(target=self._writer, daemon=True).start()

    def send(self, data, done=None):
        if self.alive:
            self.q.put((data, done))

    def _write(self, data):
        with self.wlock:
            self.sock.sendall(struct.pack(">I", len(data)) + data)

    def _recv_exact(self, n):
        buf = bytearray()
        while len(buf) < n:
            part = self.sock.recv(n - len(buf))
            if not part:
                raise ConnectionError("closed")
            buf += part
        return bytes(buf)

    def _reader(self):
        try:
            while self.alive:
                n = struct.unpack(">I", self._recv_exact(4))[0]
                if n > MAX_FRAME:
                    raise ConnectionError("frame too big")
                body = self._recv_exact(n)
                t1 = self.clock_ns()                      # arrival time, taken right here for accurate clock sync
                if body.startswith(b"PING|"):             # answered at once, from this thread
                    p = body.split(b"|")
                    self._write(b"PONG|%s|%s|%d|%d" % (p[1], p[2], t1, self.clock_ns()))
                else:
                    self.on_frame(self, body, t1)
        except Exception:
            pass
        self.close()

    def _writer(self):
        try:
            while self.alive:
                item = self.q.get()
                if item is None:
                    break
                data, done = item
                self._write(data)
                if done:
                    done()
        except Exception:
            pass
        self.close()

    def close(self):
        if not self.alive:
            return
        self.alive = False
        for fn in (lambda: self.sock.shutdown(socket.SHUT_RDWR), self.sock.close):
            try:
                fn()
            except Exception:
                pass
        self.q.put(None)
        self.on_down(self)


class Lan:
    """TCP server + outgoing connections + UDP beacons."""

    def __init__(self, ident, clock_ns, on_frame, on_down, on_beacon, discovery=True):
        self.ident = ident                  # () -> (id, group, name)
        self.clock_ns = clock_ns
        self.on_frame = on_frame
        self.on_down = on_down
        self.on_beacon = on_beacon
        self.discovery = discovery
        self.alive = True
        self.srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind(("0.0.0.0", 0))
        self.srv.listen(8)
        self.port = self.srv.getsockname()[1]

    def start(self):
        threading.Thread(target=self._accept, daemon=True).start()
        if self.discovery:
            threading.Thread(target=self._beacon_tx, daemon=True).start()
            threading.Thread(target=self._beacon_rx, daemon=True).start()

    def stop(self):
        self.alive = False
        try:
            self.srv.close()
        except Exception:
            pass

    def _accept(self):
        while self.alive:
            try:
                s, addr = self.srv.accept()
            except OSError:
                break
            self._make_link(s, addr[0])

    def _make_link(self, s, host):
        link = Link(s, self.clock_ns, self.on_frame, self.on_down, host)
        i, g, n = self.ident()
        link.send(("ID|%s|%s|%s|pc" % (i, g, n)).encode())     # identity goes first on every new link
        link.start()
        return link

    def connect(self, host, port, timeout=5):
        s = socket.create_connection((host, port), timeout)
        s.settimeout(None)
        return self._make_link(s, host)

    def local_ip(self):
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("10.255.255.255", 1))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return "?"

    def _broadcast_targets(self):
        out = ["255.255.255.255"]
        try:
            for ip in socket.gethostbyname_ex(socket.gethostname())[2]:
                if not ip.startswith("127."):
                    out.append(ip.rsplit(".", 1)[0] + ".255")
        except Exception:
            pass
        return out

    def _beacon_tx(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        while self.alive:
            i, g, n = self.ident()
            msg = ("%s|%s|%s|%s|%d|pc" % (MAGIC, i, g, n, self.port)).encode()
            for dst in self._broadcast_targets():
                try:
                    s.sendto(msg, (dst, BEACON_PORT))
                except OSError:
                    pass
            time.sleep(2)

    def _beacon_rx(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            try:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            except OSError:
                pass
        try:
            s.bind(("", BEACON_PORT))
        except OSError:
            return
        s.settimeout(1)
        while self.alive:
            try:
                data, addr = s.recvfrom(512)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                p = data.decode().split("|")
                if p[0] == MAGIC and len(p) >= 6:
                    self.on_beacon(p[1], p[2], p[3], addr[0], int(p[4]), p[5])
            except Exception:
                pass
