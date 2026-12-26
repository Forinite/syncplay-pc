# SyncPlay for PC

Play a video (or audio file) on this PC. Its sound is sent to every other phone and PC in the group,
and everything starts together after a countdown, using the same steps as the phone app.
A video is shown only on the device that sends it.

## Get the app (built by GitHub, nothing to install)
1. Put this folder in a GitHub repository (the folder with `app.py` and `.github` must be the root of the repo).
2. Push it. Open the **Actions** tab, wait for "Build SyncPlay PC (Windows)" to finish (about 5 minutes).
3. Open the finished run and download **echo-windows** from "Artifacts". Unzip it anywhere and run `echo.exe`.
   (mpv and ffmpeg are packed inside the zip.)
4. Windows may say "Windows protected your PC" because the app is not signed: click **More info**, then **Run anyway**.
   It may also ask to allow the app on private networks: allow it.

To publish a download link, push a tag such as `v1.0` (`git tag v1.0 && git push --tags`): the zip (echo-windows.zip) is then
attached to a GitHub Release. The build also runs a self-test first (three simulated PCs with wrong clocks must
start within 30 ms of each other); if the test fails, no app is produced.

Running from source is still possible (`python app.py` with mpv and ffmpeg installed) but not needed.
The build bundles ffmpeg/mpv builds from their public releases; check their licences if you redistribute the zip.

## Use
1. Press **Start session** on the PC and on the phones (tick "Also link to PCs on the same Wi-Fi network").
2. Devices on the same Wi-Fi/LAN find each other by themselves. If not, type the address shown on the other
   device (for example 192.168.1.20:45000) into "Connect by address".
3. **Send a video or audio file...** On a video, the audio is first extracted to MP3 (96 kbps) with ffmpeg;
   the video then plays on this PC at the start time, and the audio plays on all other devices.
4. Audio sent by a phone or another PC plays on this PC as sound only.
5. "Start this PC earlier by (ms)": if this PC is heard late, enter a positive number (e.g. 40) and send again.

## How it works (same as the phone app)
1. Only the first part (10% or 1 MB, at least ~20 s of audio) is sent, relayed device to device through the chain.
2. Streaming pauses. Each device confirms up the chain when it and everything behind it has the first part.
3. Quiet clock sync: every device measures its clock offset to its neighbours with nothing else on the links.
4. The sender sets the start 10 s ahead; each hop converts the time into the next device's clock.
5. Everyone starts at that moment; the rest of the audio streams again 5 s after playback has started.

## Why the PC links over the network and not Bluetooth
The phones link to each other with Google's Nearby Connections, which only exists on Android. A PC cannot take part
in it. So PC links use the local network (Wi-Fi or Ethernet, no internet needed, a phone hotspot works). PC to phone
and PC to PC therefore need to be on the same network. Phone to phone still works over Bluetooth only.

## Test without any phones or players
`python test_local.py` starts three PCs in a chain on this machine with deliberately wrong clocks (+7 s and -4 s),
sends a generated video through them and checks that all three start within 30 ms of each other (needs ffmpeg).

## Not done yet
- No pause/seek while a video plays (it is one start, then it plays through).
- Whole audio extraction must finish before sending starts (a 2-hour film takes about a minute or two).
- Windows firewall may ask to allow Python on private networks: allow it.
"# syncplay-pc" 
