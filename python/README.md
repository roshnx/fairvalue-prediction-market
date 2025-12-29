# Python Reader + Web GUI

This folder contains a minimal Python "reader" that:
- Spawns the C++ binary in `--ndjson` mode (the C++ app always runs both providers)
- Reads NDJSON events from stdout
- Computes an implied tail probability + PDF from Deribit call mids (converted to USD using `index_price`)
- Serves a tiny web GUI (Plotly) with hover + two-click range probability

## Setup

From repo root:

- Create/install deps:
  - `python -m venv .venv`
  - `.venv\\Scripts\\activate`
  - `pip install -r python\\requirements.txt`

## Run

- Ensure you have a Release build:
  - `cmake --build --preset windows-msvc-release`

- Start the server:
  - `uvicorn python.server:app --reload --port 8000`

Then open:
- `http://127.0.0.1:8000/`

## Configuration

Set environment variables to control which markets you stream:
- `DERIBIT_SERIES` (default: `BTC-25DEC25`)
- `EVENT_SLUG` (default: `bitcoin-above-on-december-25`)
- `PREDICTION_EXE` (optional absolute path to `prediction.exe`)

## Notes

- The implied PDF uses a lightweight **monotone + convex** fit of the call curve before taking derivatives, to reduce noisy/negative densities.
- Range probability is computed from tail probabilities: `P(K1 < S <= K2) ≈ T(K1) - T(K2)`.
