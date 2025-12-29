# prediction

Minimal C++ client that:
1) Fetches Polymarket event markets from Gamma REST by `event-slug`.
2) Extracts all YES/NO `clobTokenIds` (CLOB `asset_id`s).
3) Connects to Polymarket market websocket and subscribes to those `assets_ids`.

## Build (Windows, CMake + vcpkg)

Prereqs:
- Visual Studio 2022 (Desktop development with C++)
- CMake
- Git

1) Bootstrap vcpkg + install deps (PowerShell):
- `./scripts/bootstrap-vcpkg.ps1`

2) Configure + build:
- `cmake --preset windows-msvc`
- `cmake --build --preset windows-msvc-release`

If you previously configured `out/build` without vcpkg, reconfigure with:
- `cmake --preset windows-msvc --fresh`

Run:
- `out/build/Release/prediction.exe --event-slug bitcoin-above-on-december-25 --deribit-series BTC-25DEC25 --batch-size 200`

## TLS notes (Windows)

OpenSSL verification depends on your OpenSSL/CA bundle setup.

If TLS verification fails, you have 2 options:
1) Set `SSL_CERT_FILE` to a PEM bundle path (recommended).
2) Use `--tls-insecure` (development only; disables certificate verification).

## Websocket subscription

Connects to:
- `wss://ws-subscriptions-clob.polymarket.com/ws/market`

Sends:
- Initial: `{ "assets_ids": [...], "type": "market" }`
- Additional batches: `{ "assets_ids": [...], "operation": "subscribe" }`

Keepalive:
- Sends a text message `PING` periodically (default 10s).
