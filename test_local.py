"""Headless test: three PCs in a chain A - B - C on this machine, each with a deliberately wrong clock.
Expect: C gets the audio through B, all confirm, clocks are corrected, all three 'play' at the same real moment."""
import os, subprocess, sys, time, tempfile
from core import Node
from media import FakePlayer
from origin import prepare_origin

tmp = tempfile.mkdtemp()
video = os.path.join(tmp, "clip.mp4")
subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=160x120:rate=10:duration=90",
                "-f", "lavfi", "-i", "sine=frequency=440:duration=90", "-shortest", video], check=True)
print("test video:", os.path.getsize(video) // 1024, "KB")

A = Node("A", FakePlayer, clock_skew_ms=0, discovery=False)
B = Node("B", FakePlayer, clock_skew_ms=7000, discovery=False)
C = Node("C", FakePlayer, clock_skew_ms=-4000, discovery=False)
for n in (A, B, C):
    n.start()
A.connect_to("127.0.0.1", B.lan.port)
time.sleep(1)
C.connect_to("127.0.0.1", B.lan.port)
time.sleep(4)
print("links:", {n.name: len(n.links) for n in (A, B, C)}, "groups:", {n.group for n in (A, B, C)})
assert all(len(n.links) == (2 if n is B else 1) for n in (A, B, C)), "chain not formed"

t0 = time.time()
x = prepare_origin(A, video, progress=lambda p: None)          # video -> mp3 audio via ffmpeg, then send
print("audio extracted: %d KB, first part %d KB" % (x.size // 1024, x.prefix // 1024))
deadline = time.time() + 40
while time.time() < deadline and not all(n.id and (n.current and n.current.id == x.id) and x.id in n.played for n in (A, B, C)):
    time.sleep(0.1)
time.sleep(8)                                                   # let the rest of the streaming finish
for n in (A, B, C):
    print("\n==== %s ====" % n.name)
    print("\n".join(n.log_lines[-14:]))
played = {n.name: n.played.get(x.id) for n in (A, B, C)}
print("\nplayed:", played)
assert all(played.values()), "someone never played"
spread = (max(played.values()) - min(played.values())) * 1000
print("START SPREAD between phones: %.1f ms" % spread)
for n in (B, C):
    cx = n.xfers[x.id]
    print(n.name, "complete:", cx.complete, "note:", cx.note)
    assert cx.complete and cx.note.startswith("Full file verified"), "file not complete/verified"
assert spread < 30, "not synchronized"
print("PASS")
os._exit(0)
