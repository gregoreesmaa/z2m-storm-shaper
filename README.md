# StormShaper for Zigbee2MQTT

> **Turn Siri, Apple Home, and Home Assistant whole-home light storms into single-packet Zigbee groupcasts — and automatically heal any bulb that blinks and misses it.**

[![CI](https://github.com/gregoreesmaa/z2m-storm-shaper/actions/workflows/ci.yml/badge.svg)](https://github.com/gregoreesmaa/z2m-storm-shaper/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/gregoreesmaa/z2m-storm-shaper?label=release)](https://github.com/gregoreesmaa/z2m-storm-shaper/releases/tag/v0.1.0)
[![Node.js](https://img.shields.io/badge/node-%3E%3D20-brightgreen)](#run-tests-locally)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-0-brightgreen)](#install-1-minute)
[![Zigbee2MQTT](https://img.shields.io/badge/Zigbee2MQTT-2.x-blue)](#install-1-minute)
[![License](https://img.shields.io/badge/license-MIT%20%2F%20Apache--2.0-orange)](#license)

Works with **any Zigbee2MQTT 2.x coordinator** (`ember`, `zstack`, `deconz`, `zoh` — including [Open-MultiPAN](https://github.com/gregoreesmaa/open-multipan) with its `zstack` onboard NCP powered by [zigbee-host](https://github.com/gregoreesmaa/zigbee-host) or `zoh`). Single `.mjs` file, zero npm dependencies, 33 automated tests.

---

## The Night Siri Left One Desk Lamp On

It started with a closed apartment door, a late-night walk to bed, and four innocent words:

> *"Hey Siri, turn off all the lights."*

Most of the apartment went dark. One desk lamp stayed defiantly on.

If you run Zigbee lights with Apple Home, Matter Bridge, or Home Assistant scenes, you've probably seen the exact same popcorn effect — lights turning off one-by-one over two or three seconds, and every few nights one bulb silently staying on while your dashboard swears it's off.

**Here's what actually happens under the hood:**

1. **Voice assistants and scenes don't speak Zigbee Groups.** When you tell Siri to turn off the house, Apple Home doesn't send *"turn off Living Room"* — it blasts **20+ separate individual `OFF` commands at the exact same millisecond** (one per bulb).
2. **Your 250 kbps Zigbee radio gets hit by a unicast storm.** Twenty bulbs × (command + MAC ACK + APS ACK + ZCL Default Response + state report + mesh relays) = **100+ air frames colliding in a few hundred milliseconds**. On a busy 2.4 GHz channel — or a shared-channel MultiPAN radio — packets collide, retries pile up, and one unlucky bulb gets dropped.
3. **Pure Zigbee groupcasts alone aren't enough either.** Zigbee groupcasts (`0xFFFD` multicast) are magical because **one packet** switches all 5 bulbs in a room simultaneously with zero popcorn effect — *but groupcasts are never ACKed*. If one bulb happens to be mid-hop or catches a Wi-Fi burst, it stays on forever and nobody notices.

**StormShaper fixes both halves of the problem automatically.**

---

## What Happened When We Asked Siri Again (Live Proof)

Here is an actual live Zigbee2MQTT log from a 30-device home running **StormShaper** when *"Hey Siri, turn off all the lights"* fired ~20 individual `OFF` commands at `21:54:09`:

1. **Coalesce (`21:54:09–21:54:10`):** StormShaper caught the burst inside its 100 ms window, noticed 13 of those individual bulbs belonged to 4 Zigbee2MQTT room groups (`Living room` [5], `Kitchen LEDs` [2], `Kitchen ceiling` [3], `Dining table` [3]), and **collapsed 13 individual unicasts into 4 single-packet Zigbee groupcasts** (`disableDefaultResponse: true`).
2. **Verify & Auto-Heal (`21:54:11`):** Because groupcasts aren't ACKed, one kitchen ceiling bulb (`0x00158d0001a2b3c4`) missed it. StormShaper's staggered verification sweep noticed it hadn't reported `OFF`, fired **1 targeted corrective unicast**, and logged:

```text
[2026-12-05 21:54:11] info: z2m: StormShaper: healed "0x00158d0001a2b3c4" -> OFF after 1 corrective unicast(s)
```

Every reachable light in the apartment went off in **~1–2 seconds**, with zero popcorn effect, zero manual retries, and **~80% less airtime** — leaving concurrent Thread/Matter traffic completely untouched.

---

## How It Works

```mermaid
flowchart LR
    Siri["Siri / Apple Home / HA Scene<br/>(20 individual OFF commands in 10 ms)"] --> SS["StormShaper<br/>(100 ms coalesce window)"]
    SS -->|"Matched Z2M Group"| GC["1x Zigbee Groupcast<br/>(disableDefaultResponse: true)"]
    SS -->|"Ungrouped bulbs"| UC["Normal Unicast"]
    GC --> Verify["Staggered Verify Sweep<br/>(passive report cancels read!)"]
    Verify -->|"All reported OFF"| Done["Done (0 extra packets)"]
    Verify -->|"1 straggler missed"| Heal["1x Targeted Corrective Unicast<br/>(maxRetries: 2, instant supersede)"]
```

- **Zero extra traffic when bulbs behave:** If a bulb passively reports its new `ON`/`OFF` state after the groupcast, StormShaper cancels its verification read automatically.
- **Instant supersede:** If you tap a wall switch or change your mind mid-sweep, newer user commands immediately cancel any in-flight verification or retry for that bulb — StormShaper will never fight you.
- **Safe by default (`requireFullGroupMatch: true`):** Only coalesces into a groupcast when *every* member of the Zigbee2MQTT group was commanded to the same state, so turning off 2 of 3 kitchen lights will never accidentally turn off the 3rd.
- **Transparent passthrough:** Non-binary commands (brightness, color temperature, effects, transitions, etc.) and ungrouped bulbs pass straight through to Zigbee2MQTT untouched.

---

## Install (1 Minute)

1. Download `storm_shaper.mjs` into your Zigbee2MQTT `external_extensions/` folder (pinned to `v0.1.0`):
   - **Home Assistant Add-on** (`/config/zigbee2mqtt/external_extensions`):
     ```bash
     mkdir -p /config/zigbee2mqtt/external_extensions
     curl -fsSL https://raw.githubusercontent.com/gregoreesmaa/z2m-storm-shaper/v0.1.0/storm_shaper.mjs \
       -o /config/zigbee2mqtt/external_extensions/storm_shaper.mjs
     ```
   - **Docker / bare-metal** (`<data>/external_extensions`, e.g. `/app/data/external_extensions` or `/opt/zigbee2mqtt/data/external_extensions`):
     ```bash
     mkdir -p <data>/external_extensions
     curl -fsSL https://raw.githubusercontent.com/gregoreesmaa/z2m-storm-shaper/v0.1.0/storm_shaper.mjs \
       -o <data>/external_extensions/storm_shaper.mjs
     ```
2. On Zigbee2MQTT **v2.11+**, enable external JS extensions in your `configuration.yaml` (`/config/zigbee2mqtt/configuration.yaml` on HA Add-on, or `<data>/configuration.yaml` on Docker/bare-metal):
   ```yaml
   advanced:
     enable_external_js: true
   ```
3. Put your room lights into **Zigbee2MQTT Groups** (Zigbee2MQTT UI → **Groups** → e.g. `Living room`, `Kitchen ceiling`, `Dining table`).
   - *Tip:* Your Zigbee remotes (like IKEA RODRET) can command these groups directly, while Siri, Apple Home, and HA scenes get automatic groupcast coalescing via StormShaper!
4. Restart Zigbee2MQTT and look for:
   ```text
   StormShaper extension started (coalesce=100ms, verifyDelay=350ms, stagger=40ms, maxRetries=2)
   ```

---

## Configuration (Optional)

Add an optional `storm_shaper:` block to Zigbee2MQTT's `configuration.yaml` to tune timing:

```yaml
storm_shaper:
  coalesceWindowMs: 100       # Burst coalescing window (ms)
  minCoalesceCount: 2         # Minimum bulbs in same group to trigger Groupcast
  verifyDelayMs: 350          # Delay after Groupcast before staggered verify sweep (ms)
  staggerMs: 40               # Spacing between per-bulb genOnOff.onOff reads (ms)
  retryDelayMs: 150           # Wait before re-verifying after a corrective unicast (ms)
  maxRetries: 2               # Max corrective confirmed unicasts per stubborn bulb
  requireFullGroupMatch: true # Only groupcast when all members of the group are commanded
```

<details>
<summary>Advanced configuration options (10 additional <code>DEFAULT_CONFIG</code> knobs)</summary>

| Option | Default | Description |
| --- | --- | --- |
| `maxConcurrentVerifications` | `2` | Maximum in-flight `genOnOff.onOff` verification reads at once. |
| `maxConcurrentUnicasts` | `2` | Maximum in-flight fallback/corrective unicasts at once. |
| `interGroupcastDelayMs` | `150` | Spacing (ms) between consecutive groupcasts when a burst spans multiple groups. |
| `earlyFlushOnFullGroup` | `false` | Flush a group immediately once all its members appear in the pending batch instead of waiting out `coalesceWindowMs`. |
| `groupCacheTtlMs` | `300000` | Fallback TTL (ms) for refreshing the event-driven group membership cache. |
| `maxGroupcastVerifications` | `64` | Upper cap on bulbs queued for post-groupcast verification per groupcast. |
| `rpcTimeoutMs` | `4000` | Per-RPC timeout (ms) for groupcast, unicast, and verification read calls. |
| `offlineTimeoutThreshold` | `2` | Consecutive verification/unicast timeouts before placing a bulb in offline cooldown. |
| `offlineCooldownMs` | `30000` | Duration (ms) to skip verification retries for a bulb that hit `offlineTimeoutThreshold`. |
| `stateDedupTtlMs` | `1500` | Window (ms) for deduplicating identical repeated `ON`/`OFF` commands to the same bulb. |

</details>

---

## Run Tests Locally

Requires Node.js 20+ (uses built-in `node:test`, zero `npm install` needed):

```bash
node --test storm_shaper.test.mjs
```

---

## Origin & Companion Projects

StormShaper was born out of **[Open-MultiPAN](https://github.com/gregoreesmaa/open-multipan)** — an open-source, bare-metal Rust MultiPAN firmware for running stock Thread (OTBR) + stock Zigbee (`adapter: zstack` via the onboard ESP32-S3 NCP powered by **[zigbee-host](https://github.com/gregoreesmaa/zigbee-host)**, or `adapter: zoh`) simultaneously on a single Home Assistant Connect ZBT-2 — where keeping 250 kbps 2.4 GHz airtime lean is critical. Because it is pure Zigbee2MQTT JavaScript with zero hardware dependencies, it lives here as a standalone extension for **all** Zigbee2MQTT users.

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
