# fairvalue-prediction-market

Minimal C++ streaming client that:
1) Fetches Polymarket event markets from Gamma REST by `--event-slug`.
2) Extracts all YES/NO `clobTokenIds` (CLOB `asset_id`s).
3) Connects to the Polymarket CLOB market websocket and subscribes to those `assets_ids`.
4) In parallel, connects to Deribit (JSON-RPC over WebSocket) and subscribes to all strikes for a given options series.

There is also a small Python reader + web GUI (Plotly) that spawns the C++ binary in `--ndjson` mode and derives an implied tail probability / PDF from Deribit call mids.
See [python/README.md](python/README.md).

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

CLI help:
- `out/build/Release/prediction.exe --help`

Key flags:
- `--event-slug <slug>`
- `--deribit-series <series>` (example: `BTC-25DEC25`)
- `--batch-size <n>`
- `--ping-seconds <n>`
- `--tls-insecure` (dev only)
- `--print-raw` / `--print_raw`
- `--ndjson` (machine-readable stream for the Python reader)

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
