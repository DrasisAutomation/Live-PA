# Lumi Live PA - Home Assistant Add-on Repository

Zero-latency WebRTC live speaker receiver and Public Address (PA) bridge for Home Assistant.

## Installation in Home Assistant

1. Open Home Assistant -> **Settings** -> **Add-ons** -> **Add-on Store**.
2. Click the three-dot menu (top right) -> **Repositories**.
3. Add this repository URL:
   ```
   https://github.com/DrasisAutomation/Live-PA
   ```
4. Refresh the store, select **Lumi Live PA**, click **Install**, and then click **Start**.
5. Click **Open Web UI** (or enable **Show in sidebar**).

## Quick Setup

1. When **Lumi Live PA** starts, it automatically generates a **Unique Pairing Token** (for example `LUMI-XXXX-XXXX-XXXX`).
2. Inside the Add-on Web UI, add your speakers:
   - **Local Audio / Bluetooth / AUX (`audio_sink`)** — true zero-latency live voice (~150-250 ms) through Bluetooth speakers or AUX/USB audio connected to your Home Assistant host.
   - **Home Assistant `media_player` (`ha_media_player`)** — streams directly over your local LAN to Wi-Fi speakers (WiiM, Sonos, DLNA, Cast) without cloud audio hops.
3. Open your Lumi Live PA Send Portal (`https://sip.lumiphone.in/lumi-pa`), paste the **Unique Pairing Token**, select your target speaker(s), and click **Start Live PA**.
