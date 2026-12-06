"""Turn a video or audio file picked on this PC into something that can be sent."""
import hashlib
import os
import uuid
from core import Xfer, clean, prefix_for
from media import AUDIO_OK, VIDEO_EXT, extract_audio, probe_duration_ms

MAX_BYTES = 300 * 1024 * 1024


def prepare_origin(node, path, progress=None, bitrate_k=96):
    """Runs on a worker thread. Video -> MP3 audio is extracted first (progress 0-100), then it is sent."""
    ext = os.path.splitext(path)[1].lower()
    fid = uuid.uuid4().hex[:8]
    if ext in AUDIO_OK:
        audio, owned, name = path, False, os.path.basename(path)
    else:
        audio = os.path.join(node.cache_dir, "a_%s.mp3" % fid)
        extract_audio(path, audio, bitrate_k, progress)
        owned, name = True, os.path.splitext(os.path.basename(path))[0] + ".mp3"
    size = os.path.getsize(audio)
    if size > MAX_BYTES:
        raise RuntimeError("Audio is too big (%d MB, limit %d MB). Try a lower bitrate." % (size >> 20, MAX_BYTES >> 20))
    h = hashlib.sha256()
    with open(audio, "rb") as f:
        for blk in iter(lambda: f.read(1 << 20), b""):
            h.update(blk)
    x = Xfer(fid, clean(name), size, h.hexdigest(), node.id, node.name, None,
             prefix_for(size, probe_duration_ms(audio)), path=audio, owned=owned)
    x.local_media = path
    x.local_video = ext in VIDEO_EXT
    node.post(lambda: node.begin_origin(x))
    return x
