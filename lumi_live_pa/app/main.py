import asyncio
import base64
import json
import logging
import math
import os
import secrets
import socket
import struct
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import aiohttp
from aiohttp import web
import av
import socketio
from aiortc import RTCConfiguration, RTCIceServer, RTCPeerConnection, RTCSessionDescription
from aiortc.sdp import candidate_from_sdp

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("lumi_live_pa")

ADDON_VERSION = "1.1.3"
INGRESS_PORT = 8765
DATA_DIR = Path("/data") if Path("/data").exists() else Path("./data")
DATA_DIR.mkdir(parents=True, exist_ok=True)
STATE_FILE = DATA_DIR / "lumi_pa_state.json"
OPTIONS_FILE = DATA_DIR / "options.json"
STATIC_DIR = Path(__file__).parent / "static"

SUPERVISOR_TOKEN = os.environ.get("SUPERVISOR_TOKEN", "")
SUPERVISOR_URL = "http://supervisor"

SAMPLE_RATE = 48000
CHANNELS = 2
SAMPLE_WIDTH = 2  # 16-bit s16le

TOKEN_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"


def generate_unique_token() -> str:
    parts = ["".join(secrets.choice(TOKEN_ALPHABET) for _ in range(4)) for _ in range(3)]
    return "LUMI-" + "-".join(parts)


def load_options() -> Dict[str, Any]:
    defaults = {
        "server_url": os.environ.get("LUMI_SERVER_URL", "https://sip.lumiphone.in"),
        "site_name": os.environ.get("LUMI_SITE_NAME", "Lumi Home Center Live PA"),
        "lan_port": INGRESS_PORT,
    }
    if OPTIONS_FILE.exists():
        try:
            raw = json.loads(OPTIONS_FILE.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                if raw.get("server_url"):
                    defaults["server_url"] = str(raw["server_url"]).strip().rstrip("/")
                if raw.get("site_name"):
                    defaults["site_name"] = str(raw["site_name"]).strip()
        except Exception as exc:
            log.warning("Could not read options.json: %s", exc)
    return defaults


def build_chime_pcm_stereo(sample_rate: int = SAMPLE_RATE) -> bytes:
    dur = 1.05
    total = int(sample_rate * dur)
    buf = bytearray(total * 4)
    for i in range(total):
        t = i / sample_rate
        s = 0.0
        if t < 0.42:
            env = min(1.0, t / 0.012) * math.exp(-t * 4.2)
            s += (math.sin(2.0 * math.pi * 659.25 * t) * 0.72 + math.sin(2.0 * math.pi * 1318.5 * t) * 0.22) * env
        if t >= 0.30:
            t2 = t - 0.30
            env2 = min(1.0, t2 / 0.012) * math.exp(-t2 * 3.4)
            s += (math.sin(2.0 * math.pi * 880.0 * t2) * 0.78 + math.sin(2.0 * math.pi * 1760.0 * t2) * 0.20) * env2
        val = max(-32767, min(32767, int(round(s * 26000))))
        struct.pack_into("<hh", buf, i * 4, val, val)
    return bytes(buf)


def encode_pcm_to_seekable_mp3_sync(pcm: bytes, sample_rate: int = SAMPLE_RATE, bitrate: str = "192k") -> bytes:
    # Write to a real seekable temp .mp3 file so FFmpeg writes a 100% valid ID3v2 + Xing/Info header
    # with exact duration and frame count (ZERO pipe corruption, ZERO ffprobe warnings).
    tmp_path = ""
    try:
        with tempfile.NamedTemporaryFile(suffix=".mp3", delete=False) as tf:
            tmp_path = tf.name
        cmd = [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-f", "s16le", "-ar", str(sample_rate), "-ac", "2", "-i", "pipe:0",
            "-c:a", "libmp3lame", "-b:a", bitrate, "-ar", "44100", "-ac", "2",
            tmp_path,
        ]
        proc = subprocess.run(cmd, input=pcm, capture_output=True, timeout=15)
        if proc.returncode == 0:
            data = Path(tmp_path).read_bytes()
            if data:
                return data
        raise RuntimeError(f"ffmpeg seekable mp3 encode failed: {proc.stderr.decode(errors='ignore')}")
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except Exception:
                pass


def encode_pcm_stereo_to_mp3(pcm: bytes, sample_rate: int = SAMPLE_RATE, streaming: bool = False) -> bytes:
    if not streaming:
        return encode_pcm_to_seekable_mp3_sync(pcm, sample_rate=sample_rate, bitrate="192k")
    cmd = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-probesize", "32", "-analyzeduration", "0",
        "-f", "s16le", "-ar", str(sample_rate), "-ac", "2", "-i", "pipe:0",
        "-c:a", "libmp3lame", "-b:a", "320k", "-reservoir", "0", "-ar", "44100", "-ac", "2",
        "-write_xing", "0", "-id3v2_version", "0",
        "-f", "mp3", "pipe:1",
    ]
    proc = subprocess.run(cmd, input=pcm, capture_output=True, timeout=10)
    if proc.returncode == 0 and proc.stdout:
        data = proc.stdout
        idx = find_mp3_frame_sync(data)
        return data[idx:] if idx > 0 else data
    raise RuntimeError(f"ffmpeg chime encode failed: {proc.stderr.decode(errors='ignore')}")


def compute_pcm_peak(pcm: bytes) -> int:
    if not pcm or len(pcm) < 2:
        return 0
    peak = 0
    # Sample every 16th int16 value for fast O(N/16) peak detection
    for off in range(0, len(pcm) - 1, 32):
        val = abs(struct.unpack_from("<h", pcm, off)[0])
        if val > peak:
            peak = val
    return peak


def _ext_from_mime(mime_type: str) -> str:
    m = (mime_type or "").split(";")[0].strip().lower()
    mapping = {
        "audio/webm": ".webm",
        "audio/ogg": ".ogg",
        "audio/mp4": ".mp4",
        "audio/m4a": ".m4a",
        "audio/aac": ".aac",
        "audio/mpeg": ".mp3",
        "audio/wav": ".wav",
        "audio/x-wav": ".wav",
    }
    return mapping.get(m, ".webm")


async def decode_audio_bytes_to_pcm(raw_bytes: bytes, sample_rate: int = SAMPLE_RATE, mime_type: str = "audio/webm") -> bytes:
    # Write to a real seekable temp file so WebM, MP4/M4A (iOS Safari moov-at-EOF), OGG, WAV all decode reliably.
    ext = _ext_from_mime(mime_type)
    tmp_path = ""
    try:
        with tempfile.NamedTemporaryFile(suffix=ext, delete=False) as tf:
            tf.write(raw_bytes)
            tmp_path = tf.name

        # First pass: decode with broadcast speech normalization so quiet recordings are loud & clear
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            "-i", tmp_path,
            "-af", "highpass=f=80,dynaudnorm=f=150:g=11:p=0.90:m=6.0",
            "-f", "s16le", "-ar", str(sample_rate), "-ac", "2", "pipe:1",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out, err = await asyncio.wait_for(proc.communicate(), timeout=25)
        if proc.returncode == 0 and out:
            return out

        # Fallback: plain decode without filter
        proc2 = await asyncio.create_subprocess_exec(
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            "-i", tmp_path,
            "-f", "s16le", "-ar", str(sample_rate), "-ac", "2", "pipe:1",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out2, err2 = await asyncio.wait_for(proc2.communicate(), timeout=25)
        if proc2.returncode == 0 and out2:
            return out2
        raise RuntimeError(f"ffmpeg decode failed: {(err2 or err).decode(errors='ignore').strip()[:200]}")
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except Exception:
                pass


async def encode_pcm_to_mp3_async(pcm: bytes, sample_rate: int = SAMPLE_RATE) -> bytes:
    # Real seekable temp-file 192k CBR MP3 with valid ID3v2 + exact Xing/Info duration header.
    # Instant LAN download (<10ms) with clean EOF and reliable repeat playback on LinkPlay / Smart Stream 2 / MPlayer / Cast / Sonos.
    tmp_path = ""
    try:
        with tempfile.NamedTemporaryFile(suffix=".mp3", delete=False) as tf:
            tmp_path = tf.name
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-f", "s16le", "-ar", str(sample_rate), "-ac", "2", "-i", "pipe:0",
            "-c:a", "libmp3lame", "-b:a", "192k", "-ar", "44100", "-ac", "2",
            tmp_path,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        _, err = await asyncio.wait_for(proc.communicate(pcm), timeout=20)
        if proc.returncode == 0:
            data = Path(tmp_path).read_bytes()
            if data:
                return data
        raise RuntimeError(f"ffmpeg seekable mp3 encode failed: {err.decode(errors='ignore').strip()[:200]}")
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except Exception:
                pass


def find_mp3_frame_sync(data: bytes) -> int:
    # MPEG-1 Layer III 44.1kHz stereo frame sync header starts with 0xFF 0xFB or 0xFF 0xFA
    for i in range(len(data) - 1):
        if data[i] == 0xFF and (data[i + 1] & 0xE0) == 0xE0:
            return i
    return -1


# Rich 1.05s ding-dong chime
CHIME_PCM = build_chime_pcm_stereo()
# Extra 0.35s trailing silence so PulseAudio pacat drains completely before EOF
CHIME_PCM_PACAT = CHIME_PCM + (b"\x00" * (SAMPLE_RATE * 4 * 35 // 100))
# Standalone /lan-chime/{id}.mp3 (~1.85s total: 0.25s wake-up lead-in + 1.05s chime + 0.55s clean tail)
# Valid seekable MP3 with exact Xing/Info header and Content-Length for instant zero-delay playback
CHIME_MP3 = encode_pcm_stereo_to_mp3(
    (b"\x00" * (SAMPLE_RATE * 4 * 25 // 100)) + CHIME_PCM + (b"\x00" * (SAMPLE_RATE * 4 * 55 // 100)),
    streaming=False,
)
# Stream-inline chime prepended inside /lan-live/<sid>.mp3 right when the speaker connects (zero Xing/ID3 headers)
CHIME_STREAM_MP3 = encode_pcm_stereo_to_mp3(
    (b"\x00" * (SAMPLE_RATE * 4 * 3 // 10)) + CHIME_PCM + (b"\x00" * (SAMPLE_RATE * 4 * 15 // 100)),
    streaming=True,
)
PREROLL_MP3 = encode_pcm_stereo_to_mp3(b"\x00" * (SAMPLE_RATE * 4 // 20), streaming=True)


def get_pulse_env() -> Dict[str, str]:
    env = os.environ.copy()
    if not env.get("PULSE_SERVER") and Path("/run/audio/pulse.sock").exists():
        env["PULSE_SERVER"] = "unix:/run/audio/pulse.sock"
    return env


def detect_lan_ip_fallback() -> str:
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.connect(("8.8.8.8", 80))
        ip = sock.getsockname()[0]
        sock.close()
        return ip
    except Exception:
        return "127.0.0.1"


def list_pulse_sinks() -> List[Dict[str, str]]:
    sinks: List[Dict[str, str]] = [
        {"name": "default", "description": "Default Lumi Home Center Audio Output (AUX / USB / Bluetooth)"}
    ]
    try:
        proc = subprocess.run(
            ["pactl", "list", "sinks"],
            env=get_pulse_env(),
            capture_output=True,
            text=True,
            timeout=5,
        )
        if proc.returncode == 0 and proc.stdout:
            current_name = None
            seen = {"default"}
            for line in proc.stdout.splitlines():
                stripped = line.strip()
                if stripped.startswith("Name:"):
                    current_name = stripped.split(":", 1)[1].strip()
                elif stripped.startswith("Description:") and current_name:
                    desc = stripped.split(":", 1)[1].strip()
                    if current_name not in seen:
                        seen.add(current_name)
                        sinks.append({"name": current_name, "description": desc})
                    current_name = None
    except Exception as exc:
        log.debug("pactl list sinks note: %s", exc)
    return sinks


class ActiveSession:
    def __init__(self, session_id: str, pc: RTCPeerConnection, target_speakers: List[Dict[str, Any]], play_chime: bool, broadcaster_name: str):
        self.session_id = session_id
        self.pc = pc
        self.target_speakers = target_speakers
        self.play_chime = play_chime
        self.broadcaster_name = broadcaster_name
        self.started_at = time.time()
        self.paplay_procs: List[asyncio.subprocess.Process] = []
        self.mp3_proc: Optional[asyncio.subprocess.Process] = None
        self.mp3_reader_task: Optional[asyncio.Task] = None
        self.mp3_queues: Set[asyncio.Queue] = set()
        self.pump_task: Optional[asyncio.Task] = None
        self.closed = False
        self.frames_received = 0
        self.mp3_bytes_out = 0

    async def start_outputs(self, app_ref: "LumiLivePaAddon"):
        sink_targets = [s for s in self.target_speakers if s.get("type") == "audio_sink"]
        ha_targets = [s for s in self.target_speakers if s.get("type") == "ha_media_player"]

        # 1. Zero-latency PulseAudio outputs (Bluetooth / AUX / USB) using native raw-PCM pacat
        for spk in sink_targets:
            cmd = [
                "pacat",
                "--playback",
                f"--rate={SAMPLE_RATE}",
                f"--channels={CHANNELS}",
                "--format=s16le",
                "--latency-msec=40",
            ]
            target = str(spk.get("target") or "").strip()
            if target and target != "default":
                cmd.append(f"--device={target}")
            vol = spk.get("volume")
            if isinstance(vol, (int, float)) and 0.05 <= vol <= 1.0:
                cmd.append(f"--volume={int(round(vol * 65536))}")
            try:
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.PIPE,
                    env=get_pulse_env(),
                )
                self.paplay_procs.append(proc)
                if self.play_chime and proc.stdin:
                    proc.stdin.write(CHIME_PCM)
                    await proc.stdin.drain()
                log.info("Started zero-latency pacat for '%s' (device=%s)", spk.get("name"), target or "default")
            except Exception as exc:
                log.error("Failed to start pacat for %s: %s", spk.get("name"), exc)

        # 2. Local LAN ultra-low-latency 320kbps CBR MP3 stream (fills Wi-Fi speaker HTTP pre-buffer at 40 KB/s with zero bit reservoir)
        if ha_targets:
            try:
                self.mp3_proc = await asyncio.create_subprocess_exec(
                    "ffmpeg", "-hide_banner", "-loglevel", "error",
                    "-probesize", "32", "-analyzeduration", "0",
                    "-fflags", "+nobuffer+flush_packets", "-flags", "+low_delay",
                    "-f", "s16le", "-ar", str(SAMPLE_RATE), "-ac", str(CHANNELS), "-i", "pipe:0",
                    "-c:a", "libmp3lame", "-b:a", "320k", "-reservoir", "0", "-ar", "44100", "-ac", "2",
                    "-write_xing", "0", "-id3v2_version", "0",
                    "-flush_packets", "1",
                    "-f", "mp3", "pipe:1",
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                if self.mp3_proc.stdin:
                    # Prime encoder with minimal 20ms silence so first MP3 frames flush immediately
                    self.mp3_proc.stdin.write(b"\x00" * (SAMPLE_RATE * 4 // 50))
                    await self.mp3_proc.stdin.drain()

                self.mp3_reader_task = asyncio.create_task(self._read_mp3_stdout())

                lan_url = f"http://{app_ref.lan_ip}:{app_ref.lan_port}/lan-live/{self.session_id}.mp3"
                entity_ids = [s["target"] for s in ha_targets if s.get("target")]
                vols = {s["target"]: s["volume"] for s in ha_targets if s.get("target") and isinstance(s.get("volume"), (int, float))}
                log.info("Starting local LAN 320k MP3 stream %s -> %s", lan_url, ",".join(entity_ids))
                asyncio.create_task(app_ref.ha_play_media(entity_ids, lan_url, vols))
            except Exception as exc:
                log.error("Failed to start local LAN MP3 encoder: %s", exc)

    async def _read_mp3_stdout(self):
        proc = self.mp3_proc
        if not proc or not proc.stdout:
            return
        try:
            while not self.closed:
                chunk = await proc.stdout.read(1024)
                if not chunk:
                    break
                self.mp3_bytes_out += len(chunk)
                for q in list(self.mp3_queues):
                    while q.qsize() > 12:
                        try:
                            q.get_nowait()
                        except asyncio.QueueEmpty:
                            break
                    try:
                        q.put_nowait(chunk)
                    except Exception:
                        pass
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            log.debug("MP3 stdout reader ended: %s", exc)

    async def write_pcm(self, pcm: bytes):
        if self.closed or not pcm:
            return
        self.frames_received += 1

        # 1. Write to PulseAudio processes
        dead_procs = []
        for proc in self.paplay_procs:
            if proc.returncode is not None or not proc.stdin:
                dead_procs.append(proc)
                continue
            try:
                proc.stdin.write(pcm)
                await proc.stdin.drain()
            except Exception:
                dead_procs.append(proc)
        for dp in dead_procs:
            if dp in self.paplay_procs:
                self.paplay_procs.remove(dp)

        # 2. Write to local LAN MP3 encoder
        if self.mp3_proc and self.mp3_proc.returncode is None and self.mp3_proc.stdin:
            try:
                self.mp3_proc.stdin.write(pcm)
                await self.mp3_proc.stdin.drain()
            except Exception:
                pass

    async def close(self):
        if self.closed:
            return
        self.closed = True
        if self.pump_task and not self.pump_task.done():
            self.pump_task.cancel()
        if self.mp3_reader_task and not self.mp3_reader_task.done():
            self.mp3_reader_task.cancel()

        for proc in self.paplay_procs:
            try:
                if proc.stdin:
                    proc.stdin.close()
                proc.terminate()
            except Exception:
                pass
        self.paplay_procs.clear()

        if self.mp3_proc:
            try:
                if self.mp3_proc.stdin:
                    self.mp3_proc.stdin.close()
                self.mp3_proc.terminate()
            except Exception:
                pass
            self.mp3_proc = None

        for q in list(self.mp3_queues):
            try:
                q.put_nowait(None)
            except Exception:
                pass
        self.mp3_queues.clear()

        try:
            if self.pc.connectionState != "closed":
                await self.pc.close()
        except Exception:
            pass

        log.info(
            "Session %s closed (dur=%.1fs, frames=%d, mp3Bytes=%d)",
            self.session_id,
            time.time() - self.started_at,
            self.frames_received,
            self.mp3_bytes_out,
        )


class LumiLivePaAddon:
    def __init__(self):
        opts = load_options()
        self.server_url: str = opts["server_url"]
        self.site_name: str = opts["site_name"]
        self.lan_port: int = opts["lan_port"]
        self.lan_ip: str = detect_lan_ip_fallback()

        self.token: str = ""
        self.speakers: List[Dict[str, Any]] = []
        self.connected_to_server: bool = False
        self.active_session: Optional[ActiveSession] = None
        self.clips: Dict[str, Dict[str, Any]] = {}
        self.clip_playing_ids: Set[str] = set()
        self.active_clip_info: Optional[Dict[str, Any]] = None
        self.last_played_entities: Set[str] = set()
        self.pending_ice: List[Dict[str, Any]] = []
        self.sio = socketio.AsyncClient(reconnection=True, reconnection_attempts=0, reconnection_delay=2, reconnection_delay_max=10)
        self.http_session: Optional[aiohttp.ClientSession] = None

        self._load_state()
        self._bind_socketio()

    def _load_state(self):
        changed = False
        if STATE_FILE.exists():
            try:
                data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
                self.token = str(data.get("token") or "").strip().upper()
                if data.get("site_name"):
                    loaded_name = str(data["site_name"]).strip()
                    if loaded_name.lower() == "home assistant live pa":
                        loaded_name = "Lumi Home Center Live PA"
                        changed = True
                    self.site_name = loaded_name
                if isinstance(data.get("speakers"), list):
                    self.speakers = data["speakers"]
            except Exception as exc:
                log.warning("Failed to load state file: %s", exc)

        if not self.token:
            self.token = generate_unique_token()
            changed = True
            log.info("Generated new Unique Pairing Token: %s", self.token)

        if changed:
            self._save_state()

    def _save_state(self):
        payload = {
            "token": self.token,
            "site_name": self.site_name,
            "speakers": self.speakers,
        }
        STATE_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    def _speakers_payload(self) -> List[Dict[str, Any]]:
        active_ids = set(self.clip_playing_ids)
        if self.active_session and not self.active_session.closed:
            active_ids.update(s["id"] for s in self.active_session.target_speakers)
        out = []
        for s in self.speakers:
            out.append({
                "id": s["id"],
                "name": s["name"],
                "type": s.get("type", "audio_sink"),
                "target": s.get("target", "default"),
                "volume": s.get("volume"),
                "status": "playing" if s["id"] in active_ids else "ready",
            })
        return out

    async def discover_lan_ip_from_supervisor(self):
        if not SUPERVISOR_TOKEN or not self.http_session:
            return
        try:
            headers = {"Authorization": f"Bearer {SUPERVISOR_TOKEN}"}
            async with self.http_session.get(f"{SUPERVISOR_URL}/network/info", headers=headers, timeout=5) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    ifaces = (data.get("data") or {}).get("interfaces") or []
                    for iface in ifaces:
                        if iface.get("primary") and iface.get("ipv4"):
                            addrs = iface["ipv4"].get("address") or []
                            if addrs:
                                self.lan_ip = str(addrs[0]).split("/")[0]
                                log.info("Detected Lumi Home Center LAN IP via Supervisor: %s", self.lan_ip)
                                return
        except Exception as exc:
            log.debug("Supervisor network/info fallback: %s", exc)

    async def get_ha_entity_details(self, entity_id: str) -> Dict[str, Any]:
        if not SUPERVISOR_TOKEN or not self.http_session:
            return {}
        try:
            headers = {"Authorization": f"Bearer {SUPERVISOR_TOKEN}"}
            async with self.http_session.get(f"{SUPERVISOR_URL}/core/api/states/{entity_id}", headers=headers, timeout=4) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    attrs = data.get("attributes") or {}
                    return {
                        "state": str(data.get("state") or "unknown"),
                        "vol": attrs.get("volume_level"),
                        "muted": bool(attrs.get("is_volume_muted")),
                        "source": attrs.get("source"),
                        "app": attrs.get("app_id") or attrs.get("app_name"),
                    }
        except Exception:
            pass
        return {}

    async def get_ha_entity_state(self, entity_id: str) -> Optional[str]:
        det = await self.get_ha_entity_details(entity_id)
        return det.get("state") if det else None

    async def fetch_ha_media_players(self) -> List[Dict[str, Any]]:
        if not SUPERVISOR_TOKEN or not self.http_session:
            return []
        try:
            headers = {"Authorization": f"Bearer {SUPERVISOR_TOKEN}"}
            async with self.http_session.get(f"{SUPERVISOR_URL}/core/api/states", headers=headers, timeout=8) as resp:
                if resp.status != 200:
                    return []
                states = await resp.json()
                players = []
                for s in states:
                    eid = s.get("entity_id", "")
                    if not eid.startswith("media_player."):
                        continue
                    attrs = s.get("attributes") or {}
                    st = s.get("state", "unknown")
                    is_mass = attrs.get("app_id") == "music_assistant" or bool(attrs.get("mass_player_type"))
                    is_avail = st not in ("unavailable", "unknown")
                    players.append({
                        "entityId": eid,
                        "friendlyName": attrs.get("friendly_name") or eid,
                        "state": st,
                        "isAvailable": is_avail,
                        "isMusicAssistant": is_mass,
                    })
                players.sort(key=lambda x: (not x["isAvailable"], x["isMusicAssistant"], x["friendlyName"].lower()))
                return players
        except Exception as exc:
            log.warning("Failed to list HA media_player entities: %s", exc)
            return []

    async def emit_debug(self, event_name: str, details: Dict[str, Any]):
        if not self.connected_to_server:
            return
        try:
            await self.sio.emit("pa_addon_debug", {
                "token": self.token,
                "event": event_name,
                "version": ADDON_VERSION,
                **details,
            })
        except Exception:
            pass

    async def ha_play_media(self, entity_ids: List[str], media_url: str, volumes: Dict[str, float], reset_before_play: bool = True) -> Dict[str, Any]:
        results: Dict[str, Any] = {}
        if not SUPERVISOR_TOKEN or not self.http_session or not entity_ids:
            return results
        headers = {
            "Authorization": f"Bearer {SUPERVISOR_TOKEN}",
            "Content-Type": "application/json",
        }

        async def _call_service(service: str, payload: Dict[str, Any], timeout_s: float = 5.0) -> Optional[int]:
            try:
                async with self.http_session.post(
                    f"{SUPERVISOR_URL}/core/api/services/media_player/{service}",
                    headers=headers,
                    json=payload,
                    timeout=timeout_s,
                ) as resp:
                    return resp.status
            except Exception:
                return None

        # Trigger play_media independently per speaker in parallel so one speaker never blocks or fails another
        async def _play_one(eid: str):
            try:
                pre = await self.get_ha_entity_details(eid)
                st = str(pre.get("state") or "unknown")
                is_smart_stream = ("smart_stream" in eid.lower()) or ("linkplay" in eid.lower())
                stopped = False

                # Smart Stream 2 / LinkPlay speakers can latch their audio sink after a previous stream/clip;
                # sending media_stop first cleanly resets the hardware decoder so repeat clips always produce sound.
                if reset_before_play and (st in ("playing", "paused", "buffering") or (is_smart_stream and eid in self.last_played_entities)):
                    await _call_service("media_stop", {"entity_id": eid}, timeout_s=4.0)
                    stopped = True
                    await asyncio.sleep(0.22)

                if pre.get("muted"):
                    await _call_service("volume_mute", {"entity_id": eid, "is_volume_muted": False}, timeout_s=3.0)

                if eid in volumes:
                    await _call_service("volume_set", {"entity_id": eid, "volume_level": round(float(volumes[eid]), 2)}, timeout_s=3.0)

                async with self.http_session.post(
                    f"{SUPERVISOR_URL}/core/api/services/media_player/play_media",
                    headers=headers,
                    json={
                        "entity_id": eid,
                        "media_content_id": media_url,
                        "media_content_type": "music",
                    },
                    timeout=15,
                ) as resp:
                    txt = (await resp.text())[:200]
                    self.last_played_entities.add(eid)
                    results[eid] = {
                        "http": resp.status,
                        "preState": st,
                        "preVol": pre.get("vol"),
                        "preMuted": pre.get("muted"),
                        "stopped": stopped,
                        "err": txt[:80] if resp.status >= 400 else "",
                    }
                    log.info(
                        "Triggered play_media (%s pre=%s stopped=%s -> %s) -> HTTP %s %s",
                        eid, st, stopped, media_url, resp.status, txt if resp.status >= 400 else "",
                    )
            except Exception as exc:
                results[eid] = {"http": 0, "err": str(exc)[:80]}
                log.warning("play_media note (%s): %s", eid, exc)

        play_tasks = [asyncio.create_task(_play_one(eid)) for eid in entity_ids]
        await asyncio.gather(*play_tasks, return_exceptions=True)
        return results

    async def play_test_chime_for_speaker(self, speaker: Dict[str, Any]) -> str:
        stype = speaker.get("type", "audio_sink")
        target = str(speaker.get("target") or "default").strip()
        if stype == "audio_sink":
            cmd = [
                "pacat",
                "--playback",
                f"--rate={SAMPLE_RATE}",
                f"--channels={CHANNELS}",
                "--format=s16le",
                "--latency-msec=40",
            ]
            if target and target != "default":
                cmd.append(f"--device={target}")
            vol = speaker.get("volume")
            if isinstance(vol, (int, float)) and 0.05 <= vol <= 1.0:
                cmd.append(f"--volume={int(round(vol * 65536))}")
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
                env=get_pulse_env(),
            )
            _, err = await proc.communicate(CHIME_PCM_PACAT)
            if proc.returncode != 0:
                raise RuntimeError(f"pacat failed: {err.decode(errors='ignore').strip()}")
            return f"Local audio chime played on {speaker['name']}"
        elif stype == "ha_media_player" and target:
            st = await self.get_ha_entity_state(target)
            if st in ("unavailable", "unknown"):
                raise RuntimeError(f"{target} is currently '{st}' in Lumi Home Center (speaker is offline)")
            # Clean .mp3 path without query string (?t=) so strict Wi-Fi speakers never reject the extension
            chime_nonce = secrets.token_hex(4)
            chime_url = f"http://{self.lan_ip}:{self.lan_port}/lan-chime/{chime_nonce}.mp3"
            vols = {target: speaker["volume"]} if isinstance(speaker.get("volume"), (int, float)) else {}
            play_res = await self.ha_play_media([target], chime_url, vols)
            asyncio.create_task(self.emit_debug("test_chime", {"target": target, "url": chime_url, "playResults": play_res}))
            return f"LAN MP3 chime sent to {speaker['name']} ({target}, state={st})"
        return "Done"

    async def sync_speakers_to_server(self):
        if not self.connected_to_server:
            return
        try:
            await self.sio.emit("pa_addon_speakers_update", {
                "token": self.token,
                "addonName": self.site_name,
                "speakers": self._speakers_payload(),
            })
        except Exception as exc:
            log.warning("Could not sync speakers: %s", exc)

    async def register_with_server(self):
        if not self.connected_to_server:
            return
        try:
            await self.sio.emit("pa_addon_register", {
                "token": self.token,
                "addonName": self.site_name,
                "version": ADDON_VERSION,
                "lanIp": self.lan_ip,
                "speakers": self._speakers_payload(),
            })
            log.info("Registered with %s under token %s (%d speaker(s))", self.server_url, self.token, len(self.speakers))
        except Exception as exc:
            log.warning("Failed to register with server: %s", exc)

    async def stop_active_session(self):
        if self.active_session:
            sess = self.active_session
            self.active_session = None
            await sess.close()
            if self.connected_to_server:
                try:
                    await self.sio.emit("pa_addon_status", {
                        "token": self.token,
                        "speakerStates": {s["id"]: "ready" for s in self.speakers},
                    })
                except Exception:
                    pass

    def _bind_socketio(self):
        @self.sio.event
        async def connect():
            self.connected_to_server = True
            log.info("Connected to Lumi Live PA server: %s", self.server_url)
            await self.register_with_server()

        @self.sio.event
        async def disconnect():
            self.connected_to_server = False
            log.warning("Disconnected from Lumi Live PA server; reconnecting...")
            await self.stop_active_session()

        @self.sio.on("pa_test_chime")
        async def on_test_chime(data):
            spk_id = str((data or {}).get("speakerId") or "")
            spk = next((s for s in self.speakers if s["id"] == spk_id), None)
            if spk:
                log.info("Playing test chime on speaker '%s'", spk["name"])
                async def _run():
                    try:
                        await self.play_test_chime_for_speaker(spk)
                    except Exception as exc:
                        log.warning("Test chime failed for %s: %s", spk["name"], exc)
                asyncio.create_task(_run())

        @self.sio.on("pa_webrtc_offer")
        async def on_webrtc_offer(data):
            if not isinstance(data, dict) or not data.get("sdp") or not data.get("fromSocketId"):
                return
            await self.stop_active_session()

            session_id = str(data.get("sessionId") or "")
            from_sid = str(data["fromSocketId"])
            target_ids = [str(x) for x in (data.get("targetSpeakerIds") or [])]
            play_chime = bool(data.get("playChime"))
            broadcaster_name = str(data.get("broadcasterName") or "Lumi Live PA")

            targets = [s for s in self.speakers if s["id"] in target_ids]
            if not targets:
                log.warning("Offer %s had no matching local speakers", session_id)
                return

            ice_cfg = RTCConfiguration(iceServers=[
                RTCIceServer(urls=["stun:stun.l.google.com:19302", "stun:stun1.l.google.com:19302", "stun:stun.cloudflare.com:3478"])
            ])
            pc = RTCPeerConnection(configuration=ice_cfg)
            sess = ActiveSession(session_id, pc, targets, play_chime, broadcaster_name)
            self.active_session = sess
            self.pending_ice.clear()

            await sess.start_outputs(self)

            @pc.on("track")
            def on_track(track):
                if track.kind != "audio":
                    return
                log.info("WebRTC audio track received for session %s (%d target(s))", session_id, len(targets))
                resampler = av.AudioResampler(format="s16", layout="stereo", rate=SAMPLE_RATE)

                async def pump_audio():
                    try:
                        while not sess.closed:
                            frame = await track.recv()
                            out_frames = resampler.resample(frame)
                            if not isinstance(out_frames, list):
                                out_frames = [out_frames]
                            for of in out_frames:
                                if of is None:
                                    continue
                                # Slice strictly to valid sample bytes (strips FFmpeg plane alignment padding that causes crackling!)
                                valid_len = of.samples * CHANNELS * SAMPLE_WIDTH
                                pcm = bytes(of.planes[0])[:valid_len]
                                if pcm:
                                    await sess.write_pcm(pcm)
                    except asyncio.CancelledError:
                        pass
                    except Exception as exc:
                        log.info("WebRTC audio pump ended (%s): %s", session_id, exc)
                    finally:
                        if self.active_session is sess:
                            await self.stop_active_session()

                sess.pump_task = asyncio.create_task(pump_audio())

            @pc.on("connectionstatechange")
            async def on_conn_state():
                st = pc.connectionState
                log.info("WebRTC connection state (%s): %s", session_id, st)
                if st in ("failed", "closed", "disconnected"):
                    if self.active_session is sess:
                        await self.stop_active_session()

            try:
                offer_sdp = data["sdp"]
                await pc.setRemoteDescription(RTCSessionDescription(sdp=offer_sdp["sdp"], type=offer_sdp["type"]))
                answer = await pc.createAnswer()
                await pc.setLocalDescription(answer)

                for cand_obj in list(self.pending_ice):
                    await self._apply_ice_candidate(pc, cand_obj)
                self.pending_ice.clear()

                await self.sio.emit("pa_webrtc_answer", {
                    "toSocketId": from_sid,
                    "sessionId": session_id,
                    "sdp": {
                        "type": pc.localDescription.type,
                        "sdp": pc.localDescription.sdp,
                    },
                })

                await self.sio.emit("pa_addon_status", {
                    "token": self.token,
                    "speakerStates": {s["id"]: "playing" for s in targets},
                })
            except Exception as exc:
                log.error("Failed to handle WebRTC offer %s: %s", session_id, exc)
                await self.stop_active_session()

        @self.sio.on("pa_webrtc_ice")
        async def on_webrtc_ice(data):
            if not isinstance(data, dict) or not data.get("candidate"):
                return
            sess = self.active_session
            if not sess or sess.closed:
                return
            if data.get("sessionId") and data["sessionId"] != sess.session_id:
                return
            if sess.pc.remoteDescription is None:
                self.pending_ice.append(data["candidate"])
            else:
                await self._apply_ice_candidate(sess.pc, data["candidate"])

        @self.sio.on("pa_broadcast_stop")
        async def on_broadcast_stop(data):
            log.info("Received stop broadcast signal")
            await self.stop_active_session()

        @self.sio.on("pa_clip_play")
        async def on_clip_play(data):
            if not isinstance(data, dict):
                return
            asyncio.create_task(self.handle_recorded_clip_play(data))

    def _prune_clips(self):
        now = time.time()
        expired = [cid for cid, rec in self.clips.items() if now - rec.get("created", 0) > 300]
        for cid in expired:
            self.clips.pop(cid, None)
        while len(self.clips) > 20:
            oldest = next(iter(self.clips), None)
            if not oldest:
                break
            self.clips.pop(oldest, None)

    async def handle_recorded_clip_play(self, data: Dict[str, Any]):
        clip_id = str(data.get("clipId") or ("clip_" + secrets.token_hex(6))).strip()
        target_ids = [str(x) for x in (data.get("targetSpeakerIds") or [])]
        play_chime = bool(data.get("playChime"))
        broadcaster_name = str(data.get("broadcasterName") or "Lumi Live PA")
        mime_type = str(data.get("mimeType") or "audio/webm").strip()
        raw_b64 = data.get("audioBase64")
        clip_url = str(data.get("clipUrl") or "").strip()

        targets = [s for s in self.speakers if s["id"] in target_ids]
        if not targets:
            log.warning("Recorded clip %s had no matching local speakers", clip_id)
            return

        await self.stop_active_session()

        try:
            raw_audio = b""
            if raw_b64:
                raw_audio = base64.b64decode(raw_b64)
            elif clip_url and self.http_session:
                async with self.http_session.get(clip_url, timeout=15) as resp:
                    if resp.status == 200:
                        raw_audio = await resp.read()
            if not raw_audio:
                log.warning("Recorded clip %s had empty audio payload", clip_id)
                return

            voice_pcm = await decode_audio_bytes_to_pcm(raw_audio, SAMPLE_RATE, mime_type=mime_type)
            voice_peak = compute_pcm_peak(voice_pcm)
            voice_dur_sec = max(1.0, len(voice_pcm) / float(SAMPLE_RATE * CHANNELS * SAMPLE_WIDTH))
            chime_dur_sec = 1.15 if play_chime else 0.0
            total_dur_sec = voice_dur_sec + chime_dur_sec + 1.0

            sink_targets = [s for s in targets if s.get("type") == "audio_sink"]
            ha_targets = [s for s in targets if s.get("type") == "ha_media_player"]

            target_id_set = {s["id"] for s in targets}
            self.clip_playing_ids.update(target_id_set)
            self.active_clip_info = {
                "sessionId": clip_id,
                "broadcasterName": f"{broadcaster_name} (Clip)",
                "targets": [s["name"] for s in targets],
                "startedAt": time.time(),
            }
            if self.connected_to_server:
                try:
                    await self.sio.emit("pa_addon_status", {
                        "token": self.token,
                        "speakerStates": {sid: "playing" for sid in target_id_set},
                    })
                except Exception:
                    pass

            tasks = []

            # 1. Local PulseAudio outputs (zero latency)
            if sink_targets:
                pcm_payload = (CHIME_PCM if play_chime else b"") + voice_pcm + (b"\x00" * (SAMPLE_RATE * 4 * 35 // 100))

                async def _play_sink(spk: Dict[str, Any]):
                    cmd = [
                        "pacat",
                        "--playback",
                        f"--rate={SAMPLE_RATE}",
                        f"--channels={CHANNELS}",
                        "--format=s16le",
                        "--latency-msec=40",
                    ]
                    target = str(spk.get("target") or "").strip()
                    if target and target != "default":
                        cmd.append(f"--device={target}")
                    vol = spk.get("volume")
                    if isinstance(vol, (int, float)) and 0.05 <= vol <= 1.0:
                        cmd.append(f"--volume={int(round(vol * 65536))}")
                    proc = await asyncio.create_subprocess_exec(
                        *cmd,
                        stdin=asyncio.subprocess.PIPE,
                        stdout=asyncio.subprocess.DEVNULL,
                        stderr=asyncio.subprocess.PIPE,
                        env=get_pulse_env(),
                    )
                    await proc.communicate(pcm_payload)
                    log.info("Played recorded clip %s on local audio '%s'", clip_id, spk.get("name"))

                for spk in sink_targets:
                    tasks.append(asyncio.create_task(_play_sink(spk)))

            # 2. Wi-Fi / LAN media_player speakers (fast finite seekable 192k MP3 with valid Xing/Info header & exact Content-Length)
            if ha_targets:
                lead_in = b"\x00" * (SAMPLE_RATE * 4 * 20 // 100)
                chime_gap = b"\x00" * (SAMPLE_RATE * 4 * 10 // 100) if play_chime else b""
                tail_out = b"\x00" * (SAMPLE_RATE * 4 * 55 // 100)
                full_pcm = lead_in + (CHIME_PCM + chime_gap if play_chime else b"") + voice_pcm + tail_out
                mp3_bytes = await encode_pcm_to_mp3_async(full_pcm, SAMPLE_RATE)

                self._prune_clips()
                self.clips[clip_id] = {"data": mp3_bytes, "created": time.time()}
                # Clean .mp3 path with NO query string (?t=) — clip_id is already random & unique
                lan_clip_url = f"http://{self.lan_ip}:{self.lan_port}/lan-clip/{clip_id}.mp3"
                entity_ids = [s["target"] for s in ha_targets if s.get("target")]
                vols = {s["target"]: s["volume"] for s in ha_targets if s.get("target") and isinstance(s.get("volume"), (int, float))}
                log.info(
                    "Dispatching fast seekable MP3 clip %s (dur=%.1fs, peak=%d/32767, mp3=%d bytes) -> %s",
                    clip_id, voice_dur_sec, voice_peak, len(mp3_bytes), ",".join(entity_ids),
                )

                async def _dispatch_ha():
                    play_res = await self.ha_play_media(entity_ids, lan_clip_url, vols, reset_before_play=True)
                    await self.emit_debug("clip_dispatch", {
                        "clipId": clip_id,
                        "rawBytes": len(raw_audio),
                        "mime": mime_type,
                        "pcmDurSec": round(voice_dur_sec, 2),
                        "pcmPeak": voice_peak,
                        "mp3Bytes": len(mp3_bytes),
                        "url": lan_clip_url,
                        "playResults": play_res,
                    })

                tasks.append(asyncio.create_task(_dispatch_ha()))

            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

            # Hold playing status while Wi-Fi speakers finish playing the paced clip stream
            if ha_targets:
                await asyncio.sleep(min(60.0, total_dur_sec))
        except Exception as exc:
            log.error("Failed to play recorded clip %s: %s", clip_id, exc)
            asyncio.create_task(self.emit_debug("clip_error", {"clipId": clip_id, "error": str(exc)[:180]}))
        finally:
            if self.active_clip_info and self.active_clip_info.get("sessionId") == clip_id:
                self.clip_playing_ids.difference_update({s["id"] for s in targets})
                self.active_clip_info = None
                if self.connected_to_server and not (self.active_session and not self.active_session.closed):
                    try:
                        await self.sio.emit("pa_addon_status", {
                            "token": self.token,
                            "speakerStates": {s["id"]: "ready" for s in targets},
                        })
                    except Exception:
                        pass

    async def _apply_ice_candidate(self, pc: RTCPeerConnection, cand_data: Dict[str, Any]):
        try:
            cand_str = str(cand_data.get("candidate") or "").strip()
            if not cand_str:
                return
            if cand_str.startswith("candidate:"):
                cand_str = cand_str[len("candidate:"):]
            cand = candidate_from_sdp(cand_str)
            cand.sdpMid = cand_data.get("sdpMid")
            cand.sdpMLineIndex = cand_data.get("sdpMLineIndex")
            await pc.addIceCandidate(cand)
        except Exception as exc:
            log.debug("ICE candidate skipped: %s", exc)

    # ================= HTTP INGRESS & LOCAL LAN MP3 SERVER =================
    def build_web_app(self) -> web.Application:
        app = web.Application()
        app.router.add_get("/", self.handle_index)
        app.router.add_get("/api/status", self.handle_status)
        app.router.add_post("/api/token/regenerate", self.handle_regen_token)
        app.router.add_post("/api/site", self.handle_update_site)
        app.router.add_get("/api/discover", self.handle_discover)
        app.router.add_post("/api/speakers", self.handle_save_speaker)
        app.router.add_delete("/api/speakers/{speaker_id}", self.handle_delete_speaker)
        app.router.add_post("/api/speakers/{speaker_id}/test", self.handle_test_speaker)
        app.router.add_get("/lan-chime.mp3", self.handle_lan_chime, allow_head=False)
        app.router.add_head("/lan-chime.mp3", self.handle_lan_chime_head)
        app.router.add_get("/lan-chime/{chime_id}.mp3", self.handle_lan_chime, allow_head=False)
        app.router.add_head("/lan-chime/{chime_id}.mp3", self.handle_lan_chime_head)
        app.router.add_get("/lan-clip/{clip_id}.mp3", self.handle_lan_clip, allow_head=False)
        app.router.add_head("/lan-clip/{clip_id}.mp3", self.handle_lan_clip_head)
        app.router.add_get("/lan-live/{session_id}.mp3", self.handle_lan_live_mp3, allow_head=False)
        app.router.add_head("/lan-live/{session_id}.mp3", self.handle_lan_live_mp3_head)
        return app

    async def handle_index(self, request: web.Request) -> web.Response:
        html = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
        return web.Response(text=html, content_type="text/html", headers={"Cache-Control": "no-cache"})

    async def handle_status(self, request: web.Request) -> web.Response:
        active = None
        if self.active_session and not self.active_session.closed:
            active = {
                "sessionId": self.active_session.session_id,
                "broadcasterName": self.active_session.broadcaster_name,
                "targets": [s["name"] for s in self.active_session.target_speakers],
                "durationSec": round(time.time() - self.active_session.started_at, 1),
            }
        elif self.active_clip_info:
            active = {
                "sessionId": self.active_clip_info["sessionId"],
                "broadcasterName": self.active_clip_info["broadcasterName"],
                "targets": self.active_clip_info["targets"],
                "durationSec": round(time.time() - self.active_clip_info["startedAt"], 1),
            }
        return web.json_response({
            "success": True,
            "version": ADDON_VERSION,
            "token": self.token,
            "siteName": self.site_name,
            "serverUrl": self.server_url,
            "sendPortalUrl": f"{self.server_url}/lumi-pa?token={self.token}",
            "connected": self.connected_to_server,
            "lanIp": self.lan_ip,
            "lanPort": self.lan_port,
            "speakers": self._speakers_payload(),
            "activeBroadcast": active,
        })

    async def handle_regen_token(self, request: web.Request) -> web.Response:
        await self.stop_active_session()
        self.token = generate_unique_token()
        self._save_state()
        await self.register_with_server()
        log.info("Regenerated Unique Pairing Token: %s", self.token)
        return web.json_response({
            "success": True,
            "token": self.token,
            "sendPortalUrl": f"{self.server_url}/lumi-pa?token={self.token}",
        })

    async def handle_update_site(self, request: web.Request) -> web.Response:
        body = await request.json()
        new_name = str(body.get("siteName") or "").strip()[:60]
        if new_name:
            self.site_name = new_name
            self._save_state()
            await self.sync_speakers_to_server()
        return web.json_response({"success": True, "siteName": self.site_name})

    async def handle_discover(self, request: web.Request) -> web.Response:
        sinks = list_pulse_sinks()
        entities = await self.fetch_ha_media_players()
        return web.json_response({
            "success": True,
            "audioSinks": sinks,
            "mediaPlayers": entities,
        })

    async def handle_save_speaker(self, request: web.Request) -> web.Response:
        body = await request.json()
        spk_id = str(body.get("id") or "").strip()
        name = str(body.get("name") or "").strip()[:48]
        stype = str(body.get("type") or "audio_sink").strip()
        target = str(body.get("target") or "").strip()
        raw_vol = body.get("volume")

        if stype not in ("audio_sink", "ha_media_player"):
            return web.json_response({"success": False, "error": "Invalid speaker output type."}, status=400)
        if not name:
            return web.json_response({"success": False, "error": "Speaker name is required."}, status=400)
        if stype == "audio_sink" and not target:
            target = "default"
        if stype == "ha_media_player" and not target.startswith("media_player."):
            return web.json_response({"success": False, "error": "Speaker entity must start with media_player."}, status=400)

        vol = None
        if raw_vol is not None and raw_vol != "":
            try:
                v = float(raw_vol)
                vol = min(1.0, v / 100.0) if v > 1.0 else max(0.05, min(1.0, v))
            except Exception:
                vol = None

        if spk_id:
            existing = next((s for s in self.speakers if s["id"] == spk_id), None)
            if existing:
                existing["name"] = name
                existing["type"] = stype
                existing["target"] = target
                existing["volume"] = vol
                self._save_state()
                await self.sync_speakers_to_server()
                return web.json_response({"success": True, "speaker": existing, "speakers": self._speakers_payload()})

        new_spk = {
            "id": "spk_" + secrets.token_hex(4),
            "name": name,
            "type": stype,
            "target": target,
            "volume": vol,
        }
        self.speakers.append(new_spk)
        self._save_state()
        await self.sync_speakers_to_server()
        return web.json_response({"success": True, "speaker": new_spk, "speakers": self._speakers_payload()})

    async def handle_delete_speaker(self, request: web.Request) -> web.Response:
        spk_id = request.match_info["speaker_id"]
        before = len(self.speakers)
        self.speakers = [s for s in self.speakers if s["id"] != spk_id]
        if len(self.speakers) != before:
            self._save_state()
            await self.sync_speakers_to_server()
        return web.json_response({"success": True, "speakers": self._speakers_payload()})

    async def handle_test_speaker(self, request: web.Request) -> web.Response:
        spk_id = request.match_info["speaker_id"]
        spk = next((s for s in self.speakers if s["id"] == spk_id), None)
        if not spk:
            return web.json_response({"success": False, "error": "Speaker not found"}, status=404)
        try:
            msg = await self.play_test_chime_for_speaker(spk)
            return web.json_response({"success": True, "message": msg})
        except Exception as exc:
            return web.json_response({"success": False, "error": str(exc)}, status=400)

    async def _serve_static_mp3(self, request: web.Request, data: bytes, label: str) -> web.Response:
        # Instant full-speed finite MP3 response with exact Content-Length & Range support.
        # Eliminates artificial throttling delay and allows speakers to transition PLAYING -> IDLE cleanly.
        total = len(data)
        rng = request.headers.get("Range")
        ua = request.headers.get("User-Agent", "")
        base_headers = {
            "Content-Type": "audio/mpeg",
            "Accept-Ranges": "bytes",
            "Cache-Control": "no-store",
            "Connection": "close",
        }
        status = 200
        body = data
        headers = dict(base_headers)
        if rng and rng.startswith("bytes="):
            try:
                spec = rng.split("=", 1)[1].split(",")[0].strip()
                start_s, end_s = spec.split("-", 1)
                start = int(start_s) if start_s else 0
                end = min(total - 1, int(end_s)) if end_s else total - 1
                if 0 <= start <= end < total:
                    body = data[start : end + 1]
                    status = 206
                    headers["Content-Range"] = f"bytes {start}-{end}/{total}"
            except Exception:
                pass
        headers["Content-Length"] = str(len(body))
        log.info("Served LAN MP3 %s (ip=%s, status=%d, sent=%d/%d, range=%s, ua=%s)", label, request.remote, status, len(body), total, rng or "full", ua)
        asyncio.create_task(self.emit_debug("lan_fetch", {
            "label": label,
            "ip": str(request.remote or ""),
            "ua": ua[:60],
            "status": status,
            "range": rng or "full",
            "sent": len(body),
            "total": total,
        }))
        return web.Response(status=status, body=body, headers=headers)

    async def handle_lan_chime_head(self, request: web.Request) -> web.Response:
        return web.Response(headers={
            "Content-Type": "audio/mpeg",
            "Content-Length": str(len(CHIME_MP3)),
            "Accept-Ranges": "bytes",
            "Cache-Control": "no-store",
        })

    async def handle_lan_chime(self, request: web.Request) -> web.Response:
        chime_id = request.match_info.get("chime_id", "default")
        return await self._serve_static_mp3(request, CHIME_MP3, f"chime/{chime_id}")

    async def handle_lan_clip_head(self, request: web.Request) -> web.Response:
        clip_id = request.match_info["clip_id"]
        rec = self.clips.get(clip_id)
        if not rec:
            return web.Response(status=404)
        return web.Response(headers={
            "Content-Type": "audio/mpeg",
            "Content-Length": str(len(rec["data"])),
            "Accept-Ranges": "bytes",
            "Cache-Control": "no-store",
        })

    async def handle_lan_clip(self, request: web.Request) -> web.Response:
        clip_id = request.match_info["clip_id"]
        rec = self.clips.get(clip_id)
        if not rec:
            return web.Response(status=404, text="Recorded clip not found")
        return await self._serve_static_mp3(request, rec["data"], f"clip/{clip_id}")

    async def handle_lan_live_mp3_head(self, request: web.Request) -> web.Response:
        sid = request.match_info["session_id"]
        if not self.active_session or self.active_session.session_id != sid:
            return web.Response(status=404)
        return web.Response(headers={
            "Content-Type": "audio/mpeg",
            "Accept-Ranges": "none",
            "Cache-Control": "no-cache, no-store",
            "icy-name": "Lumi Live PA",
            "icy-br": "320",
        })

    async def handle_lan_live_mp3(self, request: web.Request) -> web.StreamResponse:
        sid = request.match_info["session_id"]
        sess = self.active_session
        if not sess or sess.session_id != sid or sess.closed:
            return web.Response(status=404, text="Stream not active")

        log.info("Speaker connected to LAN MP3 stream %s (ip=%s, ua=%s)", sid, request.remote, request.headers.get("User-Agent", ""))
        resp = web.StreamResponse(
            status=200,
            headers={
                "Content-Type": "audio/mpeg",
                "Accept-Ranges": "none",
                "Cache-Control": "no-cache, no-store",
                "Connection": "keep-alive",
                "icy-name": "Lumi Live PA",
                "icy-br": "192",
            },
        )
        await resp.prepare(request)
        if sess.play_chime and CHIME_STREAM_MP3:
            log.info("Injecting wake-up chime into LAN MP3 stream %s (%d bytes)", sid, len(CHIME_STREAM_MP3))
            await resp.write(CHIME_STREAM_MP3)
        elif PREROLL_MP3:
            await resp.write(PREROLL_MP3)

        q: asyncio.Queue = asyncio.Queue()
        sess.mp3_queues.add(q)
        synced = False
        try:
            while not sess.closed:
                try:
                    chunk = await asyncio.wait_for(q.get(), timeout=2.0)
                except asyncio.TimeoutError:
                    continue
                if chunk is None:
                    break
                if not synced:
                    idx = find_mp3_frame_sync(chunk)
                    if idx < 0:
                        continue
                    chunk = chunk[idx:]
                    synced = True
                await resp.write(chunk)
        except Exception:
            pass
        finally:
            sess.mp3_queues.discard(q)
            log.info("Speaker disconnected from LAN MP3 stream %s", sid)
        return resp

    async def socketio_loop(self):
        while True:
            try:
                log.info("Connecting to signaling server: %s", self.server_url)
                await self.sio.connect(self.server_url, transports=["websocket", "polling"], wait_timeout=15)
                await self.sio.wait()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                log.warning("Signaling connection retry in 5s (%s)", exc)
                await asyncio.sleep(5)

    async def run(self):
        self.http_session = aiohttp.ClientSession()
        await self.discover_lan_ip_from_supervisor()

        web_app = self.build_web_app()
        runner = web.AppRunner(web_app, access_log=None)
        await runner.setup()
        site = web.TCPSite(runner, "0.0.0.0", self.lan_port)
        await site.start()
        log.info("Lumi Live PA Ingress & LAN UI listening on http://0.0.0.0:%d (LAN IP: %s)", self.lan_port, self.lan_ip)
        log.info("Unique Pairing Token: %s", self.token)

        sio_task = asyncio.create_task(self.socketio_loop())
        try:
            await sio_task
        finally:
            await self.stop_active_session()
            if self.sio.connected:
                await self.sio.disconnect()
            await runner.cleanup()
            if self.http_session:
                await self.http_session.close()


if __name__ == "__main__":
    addon = LumiLivePaAddon()
    asyncio.run(addon.run())
