"""SyncPlay PC protocol core. Same packets and the same flow as the Android app:
   META + chunks (first part only) -> ACK up the tree -> quiet SYNC -> START (+10 s) -> resume streaming 5 s after play.
Everything here runs on ONE event-loop thread, so there are no locks in the protocol code."""
import hashlib
import heapq
import itertools
import os
import queue
import re
import struct
import tempfile
import threading
import time
import traceback
import uuid
from net import Lan

CHUNK = 28 * 1024
WINDOW = 8
START_DELAY_MS = 10_000
RESUME_AFTER_START_MS = 5_000
MAX_LINKS = 8


def clean(s):
    return re.sub(r"[|,:\r\n]", " ", s).strip() or "?"


def prefix_for(size, dur_ms):
    """10% of the file or 1 MB (smaller), but at least ~20 s of audio and at least one packet."""
    rule = min((size + 9) // 10, 1_048_576)
    floor = min(size * 20_000 // dur_ms, 4 * 1024 * 1024) if dur_ms > 0 else 0
    return min(size, max(min(CHUNK, size), rule, floor))


class Out:
    def __init__(self, ep):
        self.ep, self.next, self.inflight, self.sent_bytes, self.last_act = ep, 0, 0, 0, 0.0


class Xfer:
    def __init__(self, id, name, size, sha, origin_id, origin_name, parent, prefix, path=None, owned=False):
        self.id, self.name, self.size, self.sha = id, name, size, sha
        self.origin_id, self.origin_name, self.parent, self.prefix = origin_id, origin_name, parent, prefix
        self.n_chunks = (size + CHUNK - 1) // CHUNK
        self.path, self.owned = path, owned
        self.got = bytearray(self.n_chunks)
        self.cond = threading.Condition()
        self.contig_idx = 0
        self.contig = 0
        self.have = self.complete = self.finished = self.cancelled = self.closed = False
        self.state, self.note = "", ""
        self.ack_sent = False
        self.start_id = None
        self.start_pending = False
        self.play_at = 0
        self.player = None
        self.local_media = None          # a local file to play (set on the sending PC only)
        self.local_video = False
        self.children, self.acked, self.outs = set(), {}, {}
        self.confirmed = []
        self.send_limit = 1 << 30
        self.sync_sid = None
        self.sync_done = self.sync_reported = False
        self.sync_kids, self.synced_from = set(), set()
        self.wfh = self.rfh = None
        self.rlock = threading.Lock()

    def read_at(self, pos, n):
        with self.rlock:
            self.rfh.seek(pos)
            return self.rfh.read(n)

    def read_contig(self, pos, n):
        """For the player: waits for data that has not arrived yet. None = no more data."""
        with self.cond:
            while self.contig <= pos and not self.closed:
                if not self.cond.wait(30):
                    return None
            if self.closed:
                return None
            n = min(n, self.contig - pos)
        return self.read_at(pos, n)


class Burst:
    def __init__(self, k, force):
        self.k, self.force, self.best_rtt, self.best_off = k, force, float("inf"), 0.0


class Node:
    def __init__(self, name, player_factory, clock_skew_ms=0, discovery=True, cache_dir=None):
        self.id = uuid.uuid4().hex[:6]
        self.name = clean(name)[:12]
        self.group = self.id
        self.skew_ms = clock_skew_ms
        self.player_factory = player_factory
        self.discovery = discovery
        self.cache_dir = cache_dir or tempfile.mkdtemp(prefix="syncplay_")
        self.play_offset_ms = 0               # tune this PC: positive = start earlier
        self.q = queue.Queue()
        self.timers, self.seq = [], itertools.count()
        self.alive = False
        self.links = {}                       # peer id -> Link
        self.link_name = {}
        self.group_at_connect = {}
        self.loop_links = set()
        self.dialing = {}
        self.offsets, self.rtts, self.bursts, self.burst_counter = {}, {}, {}, 0
        self.xfers, self.current = {}, None
        self.orphans, self.seen_stops = {}, set()
        self.log_lines = []
        self.played = {}                      # test hook (FakePlayer)
        self.lan = None

    # ---------------- infrastructure ----------------
    def clock_ns(self):
        return time.monotonic_ns() + self.skew_ms * 1_000_000

    def now_ms(self):
        return self.clock_ns() // 1_000_000

    def log(self, msg):
        line = time.strftime("%H:%M:%S") + ".%03d  " % (int(time.time() * 1000) % 1000) + msg
        self.log_lines.append(line)
        if len(self.log_lines) > 500:
            del self.log_lines[0]

    def post(self, fn):
        self.q.put(fn)

    def call_later(self, ms, fn):
        h = {"cancel": False, "fn": fn}
        heapq.heappush(self.timers, (time.monotonic() + ms / 1000.0, next(self.seq), h))
        return h

    def start(self):
        self.alive = True
        self.lan = Lan(lambda: (self.id, self.group, self.name), self.clock_ns,
                       lambda link, body, t: self.post(lambda: self.on_frame(link, body, t)),
                       lambda link: self.post(lambda: self.link_down(link)),
                       lambda *a: self.post(lambda: self.on_beacon(*a)), self.discovery)
        self.lan.start()
        threading.Thread(target=self._loop, daemon=True).start()
        self.call_later(3000, self._tick)
        self.log('SESSION start: "%s"/%s, group %s, listening on port %d' % (self.name, self.id, self.group, self.lan.port))

    def stop(self):
        def do():
            for x in list(self.xfers.values()):
                self.release(x)
            for l in list(self.links.values()):
                l.close()
            self.links.clear()
            self.alive = False
            if self.lan:
                self.lan.stop()
        self.post(do)

    def _loop(self):
        while self.alive:
            timeout = 0.05
            if self.timers:
                timeout = max(0.0, min(0.05, self.timers[0][0] - time.monotonic()))
            try:
                fn = self.q.get(timeout=timeout)
            except queue.Empty:
                fn = None
            if fn:
                try:
                    fn()
                except Exception:
                    self.log("ERROR " + traceback.format_exc().splitlines()[-1])
            now = time.monotonic()
            while self.timers and self.timers[0][0] <= now:
                _, _, h = heapq.heappop(self.timers)
                if not h["cancel"]:
                    try:
                        h["fn"]()
                    except Exception:
                        self.log("ERROR " + traceback.format_exc().splitlines()[-1])

    def _tick(self):
        if not self.alive:
            return
        x = self.current
        busy = bool(x and not x.finished and (not x.complete or any(o.next < x.n_chunks for o in x.outs.values())))
        if not busy:
            for ep in list(self.links):
                self.sync_link(ep)
        for x in list(self.xfers.values()):
            for o in list(x.outs.values()):
                if o.inflight > 0 and time.monotonic() - o.last_act > 5:
                    o.inflight = 0
                    self.pump(x, o)
        self.call_later(3000, self._tick)

    # ---------------- links ----------------
    def connect_to(self, host, port):
        def dial():
            try:
                self.lan.connect(host, port)
                self.post(lambda: self.log("connected to %s:%d" % (host, port)))
            except Exception as e:
                self.post(lambda: self.log("cannot connect to %s:%d (%s)" % (host, port, e)))
        threading.Thread(target=dial, daemon=True).start()

    def on_beacon(self, pid, group, name, host, port, kind):
        if not self.alive or pid == self.id or pid in self.links or group == self.group:
            return
        if len(self.links) >= MAX_LINKS or not (self.id < pid):
            return                                        # the phone with the lower id connects
        if time.monotonic() - self.dialing.get(pid, 0) < 10:
            return
        self.dialing[pid] = time.monotonic()
        self.log("found %s/%s on the network: I connect" % (name, pid))
        self.connect_to(host, port)

    def on_frame(self, link, body, arrival_ns):
        if body[:1] == b"\x00":
            if link.id:
                self.handle_chunk(body)
            return
        p = body.decode("utf-8", "replace").split("|")
        try:
            if p[0] == "ID":
                return self.handle_identity(link, p)
            if not link.id or link.id not in self.links:
                return
            ep = link.id
            t = p[0]
            if t == "HELLO": self.handle_hello(ep, p[1])
            elif t == "GROUP":
                if p[1] != self.group:
                    self.set_group(p[1], "told by " + ep, ep)
            elif t == "PONG": self.handle_pong(ep, p, arrival_ns)
            elif t == "META": self.handle_meta(ep, p)
            elif t == "ACK":
                x = self.xfers.get(p[1])
                if x:
                    x.acked[ep] = p[2] if len(p) > 2 else ""
                    self.check_ack(x)
            elif t == "FAIL":
                x = self.xfers.get(p[1])
                if x:
                    self.log(ep + " could not use the file")
                    x.children.discard(ep)
                    self.check_ack(x)
            elif t == "SYNC": self.handle_sync(ep, p)
            elif t == "SYNCED":
                x = self.xfers.get(p[1])
                if x and x.sync_sid == p[2]:
                    x.synced_from.add(ep)
                    self.check_synced(x)
            elif t == "START": self.handle_start(ep, p)
            elif t == "STOP": self.handle_stop(ep, p)
        except Exception:
            self.log("bad packet %r: %s" % (p[0], traceback.format_exc().splitlines()[-1]))

    def handle_identity(self, link, p):
        pid, group, name, kind = p[1], p[2], p[3], p[4] if len(p) > 4 else "?"
        if pid == self.id or pid in self.links or group == self.group or len(self.links) >= MAX_LINKS:
            self.log("link from %s rejected (same group, duplicate or full)" % name)
            link.close()
            return
        link.id = pid
        self.links[pid] = link
        self.link_name[pid] = name
        self.group_at_connect[pid] = self.group
        self.log("LINKED with %s/%s (%d link(s))" % (name, pid, len(self.links)))
        self.send(pid, "HELLO|" + self.group)
        self.sync_link(pid)

    def link_down(self, link):
        pid = link.id
        if not pid or self.links.get(pid) is not link:
            return
        del self.links[pid]
        name = self.link_name.pop(pid, "?")
        for d in (self.group_at_connect, self.offsets, self.rtts, self.bursts):
            d.pop(pid, None)
        self.log("link with %s dropped (%d link(s) left)" % (name, len(self.links)))
        for x in list(self.xfers.values()):
            if pid in x.sync_kids:
                x.sync_kids.discard(pid)
                self.check_synced(x)
            if pid in x.children:
                x.children.discard(pid)
                x.outs.pop(pid, None)
                self.log("  %s: lost a branch, continuing without it" % x.name)
                self.check_ack(x)
            if x.parent == pid and not x.complete and not x.finished:
                if not x.have:
                    x.state, x.finished = "aborted: lost the phone sending the file", True
                else:
                    x.note = "Lost the link to the sender: only part of the audio arrived"
        if pid in self.loop_links:
            self.loop_links.discard(pid)
        else:
            self.set_group(self.id + "%02x" % (int(time.time() * 1000) % 256), "link dropped", None)

    def send(self, ep, s):
        l = self.links.get(ep)
        if l:
            l.send(s.encode())

    def set_group(self, g, why, except_ep):
        if g == self.group:
            return
        self.log("GROUP %s -> %s (%s)" % (self.group, g, why))
        self.group = g
        for ep in list(self.links):
            if ep != except_ep:
                self.send(ep, "GROUP|" + g)

    def handle_hello(self, ep, their):
        mine = self.group_at_connect.get(ep, self.group)
        if their == mine:
            self.loop_links.add(ep)
            self.log("LOOP: %s was already in my group. Closing that link." % ep)
            if self.id > ep:
                self.links[ep].close()
        elif their < self.group:
            self.set_group(their, "merged with " + ep, ep)

    # ---------------- clock sync ----------------
    def sync_link(self, ep, force=False):
        self.burst_counter += 1
        b = Burst(self.burst_counter, force)
        self.bursts[ep] = b
        count, gap = (10, 100) if force else (6, 120)
        for i in range(count):
            def ping(b=b):
                if ep in self.links and self.bursts.get(ep) is b:
                    self.send(ep, "PING|%d|%d" % (b.k, self.clock_ns()))
            self.call_later(i * gap, ping)

    def handle_pong(self, ep, p, t3):
        b = self.bursts.get(ep)
        if not b or int(p[1]) != b.k:
            return
        t0, t1, t2 = int(p[2]), int(p[3]), int(p[4])
        rtt = ((t3 - t0) - (t2 - t1)) / 1e6
        off = (((t1 - t0) + (t2 - t3)) / 2.0) / 1e6
        if rtt < b.best_rtt:
            b.best_rtt, b.best_off = rtt, off
            prev = self.rtts.get(ep)
            if b.force or prev is None or rtt <= prev * 2 + 20:
                self.offsets[ep], self.rtts[ep] = off, rtt

    def to_neighbour(self, ep, t_local):
        return t_local + int(round(self.offsets.get(ep, 0.0)))

    # ---------------- sending ----------------
    def begin_origin(self, x):
        if not self.links:
            self.log("No linked devices")
            return False
        self.cleanup_old()
        x.rfh = open(x.path, "rb", buffering=0)
        x.have = x.complete = True
        x.contig_idx, x.contig = x.n_chunks, x.size
        x.got[:] = b"\x01" * x.n_chunks
        x.send_limit = (x.prefix + CHUNK - 1) // CHUNK            # first part only, for now
        x.state = "Sending the first part to everyone (then streaming pauses until playback starts)"
        self.xfers[x.id] = x
        self.current = x
        self.log("ORIGIN %s %d bytes, first part %d bytes, %d packets" % (x.name, x.size, x.prefix, x.n_chunks))
        self.prepare_player(x)
        self.start_children(x)
        self.check_ack(x)
        return True

    def start_children(self, x):
        for ep in list(self.links):
            if ep == x.parent:
                continue
            x.children.add(ep)
            o = Out(ep)
            x.outs[ep] = o
            self.send(ep, "META|%s|%s|%d|%s|%s|%s|%d" % (x.id, x.name, x.size, x.sha, x.origin_id, x.origin_name, x.prefix))
            self.log("-> %s: streaming %s" % (ep, x.name))
            self.pump(x, o)

    def chunk_len(self, x, idx):
        return min(CHUNK, x.size - idx * CHUNK)

    def pump(self, x, o):
        link = self.links.get(o.ep)
        if x.cancelled or not link:
            return
        limit = min(x.n_chunks, x.send_limit)
        while o.inflight < WINDOW and o.next < limit and x.got[o.next]:
            idx = o.next
            data = x.read_at(idx * CHUNK, self.chunk_len(x, idx))
            frame = b"\x00" + x.id.encode("ascii") + struct.pack(">i", idx) + data
            o.inflight += 1
            o.next += 1
            o.sent_bytes += len(data)
            o.last_act = time.monotonic()
            link.send(frame, done=lambda x=x, o=o: self.post(lambda: self.chunk_sent(x, o)))

    def chunk_sent(self, x, o):
        o.inflight = max(0, o.inflight - 1)
        o.last_act = time.monotonic()
        self.pump(x, o)

    def pump_all(self, x):
        for o in list(x.outs.values()):
            self.pump(x, o)

    # ---------------- receiving ----------------
    def handle_meta(self, from_ep, p):
        if p[1] in self.xfers:
            return
        x = Xfer(p[1], p[2], int(p[3]), p[4], p[5], p[6], from_ep, int(p[7]))
        self.cleanup_old()
        x.path = os.path.join(self.cache_dir, "f_" + x.id)
        with open(x.path, "wb") as f:
            f.truncate(x.size)
        x.wfh = open(x.path, "r+b", buffering=0)
        x.rfh = open(x.path, "rb", buffering=0)
        x.owned = True
        self.xfers[x.id] = x
        self.current = x
        x.state = "Receiving from " + from_ep
        self.log("META %s %d bytes from %s; relaying to my other links" % (x.name, x.size, from_ep))
        self.start_children(x)
        for b in self.orphans.pop(x.id, []):
            self.store_chunk(x, struct.unpack(">i", b[9:13])[0], b)

    def handle_chunk(self, b):
        if len(b) < 14:
            return
        fid = b[1:9].decode("ascii", "replace")
        x = self.xfers.get(fid)
        if x is None:
            lst = self.orphans.setdefault(fid, [])
            if len(lst) < 300:
                lst.append(b)
            return
        self.store_chunk(x, struct.unpack(">i", b[9:13])[0], b)

    def store_chunk(self, x, idx, b):
        if x.wfh is None or not (0 <= idx < x.n_chunks) or x.got[idx]:
            return
        data = b[13:]
        if len(data) != self.chunk_len(x, idx):
            self.log("packet %d has a wrong size, ignored" % idx)
            return
        x.wfh.seek(idx * CHUNK)
        x.wfh.write(data)
        with x.cond:
            x.got[idx] = 1
            while x.contig_idx < x.n_chunks and x.got[x.contig_idx]:
                x.contig_idx += 1
            x.contig = min(x.size, x.contig_idx * CHUNK)
            x.cond.notify_all()
        if not x.have and x.contig >= x.prefix:
            x.have = True
            x.state = "Have the first part. Waiting for the start time"
            self.log("FIRST PART received (%d bytes)" % x.contig)
            self.prepare_player(x)
            self.check_ack(x)
            if x.start_pending:
                self.schedule_play(x, x.play_at)
        self.pump_all(x)
        if x.contig_idx == x.n_chunks and not x.complete:
            self.on_complete(x)

    def on_complete(self, x):
        x.complete = True
        try:
            x.wfh.close()
        except Exception:
            pass
        x.wfh = None
        self.log("FULL FILE received, checking it")

        def check():
            h = hashlib.sha256()
            with open(x.path, "rb") as f:
                for blk in iter(lambda: f.read(65536), b""):
                    h.update(blk)
            ok = h.hexdigest() == x.sha
            self.post(lambda: (setattr(x, "note", "Full file verified" if ok else "WARNING: file damaged (hash mismatch)"), self.log(x.note)))
        threading.Thread(target=check, daemon=True).start()

    # ---------------- confirmations ----------------
    def check_ack(self, x):
        if not x.have or x.ack_sent or x.finished:
            return
        if not all(c in x.acked for c in x.children):
            return
        x.ack_sent = True
        members = ["%s:%s" % (self.id, self.name)] + [x.acked[c] for c in x.children if x.acked.get(c)]
        x.confirmed = ",".join(members).split(",")
        if x.parent is not None:
            self.send(x.parent, "ACK|%s|%s" % (x.id, ",".join(members)))
            x.state = "Confirmed. Waiting for the start time (rest of the audio keeps arriving)"
        else:
            self.log("FIRST PART CONFIRMED BY ALL: " + ", ".join(m.split(":", 1)[-1] for m in x.confirmed))
            self.begin_sync(x, None)
            self.call_later(10_000, lambda: self.sync_timeout(x))

    def sync_timeout(self, x):
        if not x.finished and x.start_id is None:
            self.log("SYNC timed out, starting anyway")
            self.do_start(x)

    def force_start(self):
        x = self.current
        if not x or x.parent is not None:
            return
        x.children = {c for c in x.children if c in x.acked}
        self.log("START WITHOUT WAITING for the rest")
        self.check_ack(x)

    # ---------------- quiet sync + start ----------------
    def begin_sync(self, x, from_ep):
        sid = x.sync_sid or uuid.uuid4().hex[:6]
        x.sync_sid = sid
        x.sync_kids.clear()
        x.synced_from.clear()
        x.sync_done = x.sync_reported = False
        for ep in list(self.links):
            if ep != from_ep:
                x.sync_kids.add(ep)
                self.send(ep, "SYNC|%s|%s" % (x.id, sid))
        for ep in list(self.links):
            self.sync_link(ep, True)
        if from_ep is None:
            x.state = "All %d device(s) have the first part. Syncing clocks on quiet links..." % len(x.confirmed)

        def done():
            x.sync_done = True
            self.check_synced(x)
        self.call_later(1500, done)

    def handle_sync(self, from_ep, p):
        x = self.xfers.get(p[1])
        if not x or x.sync_sid == p[2]:
            return
        x.sync_sid = p[2]
        self.begin_sync(x, from_ep)

    def check_synced(self, x):
        if not x.sync_done or x.sync_reported or x.sync_sid is None:
            return
        if not x.synced_from.issuperset(x.sync_kids):
            return
        x.sync_reported = True
        if x.parent is not None:
            self.send(x.parent, "SYNCED|%s|%s" % (x.id, x.sync_sid))
        elif not x.finished and x.start_id is None:
            self.do_start(x)

    def do_start(self, x):
        sid = uuid.uuid4().hex[:6]
        t = self.now_ms() + START_DELAY_MS
        x.start_id = sid
        self.log("START: playing in %d s" % (START_DELAY_MS // 1000))
        self.flood_start(x, sid, t, None)
        self.schedule_play(x, t)

        def resume():
            if not x.finished:
                x.send_limit = 1 << 30
                self.log("RESUME streaming the rest of the audio")
                self.pump_all(x)
        self.call_later(START_DELAY_MS + RESUME_AFTER_START_MS, resume)

    def flood_start(self, x, sid, t_local, except_ep):
        for ep in list(self.links):
            if ep != except_ep:
                self.send(ep, "START|%s|%s|%d" % (x.id, sid, self.to_neighbour(ep, t_local)))

    def handle_start(self, from_ep, p):
        x = self.xfers.get(p[1])
        if not x:
            self.log("START for a file I do not have")
            return
        if x.start_id == p[2]:
            return
        x.start_id = p[2]
        t = int(p[3])                                     # already in MY clock
        self.flood_start(x, p[2], t, from_ep)             # pass on first, with no delay
        if x.have:
            self.schedule_play(x, t)
        else:
            x.play_at, x.start_pending = t, True
            self.log("START arrived before my first part; will join late")

    # ---------------- playback ----------------
    def prepare_player(self, x):
        if x.player is None:
            x.player = self.player_factory(self, x)
            x.player.prepare()

    def schedule_play(self, x, t):
        x.play_at, x.start_pending, x.state = t, False, "Scheduled"
        self.prepare_player(x)
        self.log("scheduled in %d ms" % (t - self.now_ms()))
        x.player.start_at(t - self.play_offset_ms, lambda late: self.post(lambda: self.started(x, late)))

    def started(self, x, late):
        if x.finished:
            return
        x.state = "Playing"
        self.log("PLAY started %.1f ms after the planned time" % late)

    def player_ended(self, x):
        if not x.finished:
            x.state, x.finished = "Finished", True
            self.log("finished")

    # ---------------- stop / cleanup ----------------
    def stop_current_everywhere(self):
        x = self.current
        if not x:
            return
        sid = uuid.uuid4().hex[:6]
        self.seen_stops.add(sid)
        for ep in list(self.links):
            self.send(ep, "STOP|%s|%s" % (x.id, sid))
        self.stop_local(x, "stopped here")

    def handle_stop(self, from_ep, p):
        if p[2] in self.seen_stops:
            return
        self.seen_stops.add(p[2])
        for ep in list(self.links):
            if ep != from_ep:
                self.send(ep, "STOP|%s|%s" % (p[1], p[2]))
        x = self.xfers.get(p[1])
        if x:
            self.stop_local(x, "stopped by " + from_ep)

    def stop_local(self, x, why):
        x.cancelled = x.closed = True
        with x.cond:
            x.cond.notify_all()
        if x.player:
            x.player.stop()
        x.player = None
        if not x.finished:
            self.log("STOP %s: %s" % (x.name, why))
        x.finished, x.state = True, "Stopped"

    def release(self, x):
        self.stop_local(x, "released") if not x.finished else None
        for fh in (x.wfh, x.rfh):
            try:
                fh and fh.close()
            except Exception:
                pass
        x.wfh = x.rfh = None
        if x.owned and x.path:
            try:
                os.unlink(x.path)
            except OSError:
                pass

    def cleanup_old(self):
        for x in [x for x in self.xfers.values() if x.finished]:
            self.release(x)
            del self.xfers[x.id]

    # ---------------- for the GUI ----------------
    def describe(self):
        x = self.current
        if not x:
            return "No file yet. Any device in the group can send one."
        s = "%s (%d KB)\nFrom: %s\nStatus: %s\n" % (x.name, x.size // 1024, x.origin_name, x.state)
        if x.parent is None:
            for o in x.outs.values():
                s += "  -> %s: sent %d%%%s\n" % (self.link_name.get(o.ep, o.ep), o.sent_bytes * 100 // max(1, x.size),
                                                  "  start confirmed" if o.ep in x.acked else "")
            if x.ack_sent:
                s += "%d device(s) confirmed (including this one)\n" % len(x.confirmed)
        else:
            s += "Received %d%%%s\n" % (x.contig * 100 // max(1, x.size), "  (enough to play)" if x.have else "")
        if x.note:
            s += x.note + "\n"
        if x.play_at and not x.finished:
            left = x.play_at - self.now_ms()
            s += "Plays in %.1f s" % (left / 1000.0) if left > 0 else "Playing"
        return s

    def describe_links(self):
        if not self.links:
            return "None yet."
        out = []
        for ep in self.links:
            off = self.offsets.get(ep)
            out.append("- %s/%s  %s" % (self.link_name.get(ep, "?"), ep,
                       "(clock not synced yet)" if off is None else "(clock offset %.1f ms, round trip %.1f ms)" % (off, self.rtts.get(ep, 0))))
        return "\n".join(out)
