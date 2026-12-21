# Lumi Live PA Add-on

This add-on turns your Home Assistant server into a real-time WebRTC PA receiver with a **Unique Pairing Token**.

## Features

- **Automatic Unique Pairing Token:** Generated automatically on first boot (`LUMI-XXXX-XXXX-XXXX`) and persisted in `/data/`. Multiple sites/users can each run their own add-on independently.
- **Speaker Configuration UI:** Add and manage speakers right inside Home Assistant's sidebar. Speakers automatically appear on the `/lumi-pa` send portal when paired with your token.
- **Zero-Latency Local Audio / Bluetooth Output:** Routes incoming WebRTC Opus voice straight into Home Assistant's PulseAudio sinks (3.5mm AUX, USB soundcard, HDMI, or Bluetooth speakers) with ~150-250 ms real-time latency.
- **Local LAN Home Assistant `media_player` Support:** Stream uncompressed 48 kHz WAV directly over your local LAN to Wi-Fi speakers (WiiM, Sonos, DLNA, Cast) without cloud audio round-trips.

## How to Use

1. Start the **Lumi Live PA** add-on and click **Open Web UI**.
2. Add one or more speakers in the **Configured Speakers** section and click **Test Chime**.
3. Copy your **Unique Pairing Token** (or click **Open Send Portal**).
4. Paste the token at `https://sip.lumiphone.in/lumi-pa`, select your target speaker(s), and click **Start Live PA**.
