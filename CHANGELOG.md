# Changelog

All notable changes to `z2m-storm-shaper` will be documented in this file.

## [v0.1.0] - 2026-12-20

Initial public release of **StormShaper** for Zigbee2MQTT 2.x.

### Added
- Single-file, zero-dependency Zigbee2MQTT external extension (`storm_shaper.mjs`) compatible with Node.js >= 20 and any Zigbee2MQTT 2.x coordinator (`ember`, `zstack`, `deconz`, `zoh`).
- 100 ms burst coalescing of per-bulb MQTT `ON`/`OFF` commands into single-packet Zigbee groupcasts (`disableDefaultResponse: true`), with safe full-group matching (`requireFullGroupMatch: true`) and transparent passthrough for non-binary commands and ungrouped bulbs.
- Staggered post-groupcast `genOnOff.onOff` verification sweep with passive state-report cancellation, bounded corrective unicast retries, offline-bulb cooldown, and instant supersede on newer user commands.
- O(1) `Map`-backed FIFO verification/unicast queues, event-driven group topology cache with TTL fallback, and configurable post-groupcast verification cap (`maxGroupcastVerifications`).
- 33 automated unit tests using built-in `node:test` and GitHub Actions CI across Node.js 20, 22, and 24.
