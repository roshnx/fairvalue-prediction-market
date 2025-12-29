import asyncio
import json
import os
import sys
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse


@dataclass
class DeribitPoint:
    strike: float
    call_mid_usd: float
    index_price: float


def _mid(bid: Optional[float], ask: Optional[float]) -> Optional[float]:
    if bid is None or ask is None:
        return None
    if bid <= 0 or ask <= 0:
        return None
    if bid > ask:
        return None
    return 0.5 * (bid + ask)


def _clamp01(v: float) -> float:
    if v < 0.0:
        return 0.0
    if v > 1.0:
        return 1.0
    return v


def _isotonic_increasing(y: List[float], w: Optional[List[float]] = None) -> List[float]:
    # Pool-Adjacent-Violators for isotonic regression (non-decreasing fit).
    if w is None:
        w = [1.0] * len(y)
    if len(y) != len(w):
        raise ValueError("y and w must have same length")

    blocks: List[Tuple[int, int, float, float]] = []  # (start, end, avg, weight)
    for i, (yi, wi) in enumerate(zip(y, w)):
        blocks.append((i, i, float(yi), float(wi)))
        # Merge while violation exists
        while len(blocks) >= 2 and blocks[-2][2] > blocks[-1][2]:
            s1, e1, a1, w1 = blocks[-2]
            s2, e2, a2, w2 = blocks[-1]
            wsum = w1 + w2
            avg = (a1 * w1 + a2 * w2) / wsum if wsum > 0 else 0.0
            blocks[-2] = (s1, e2, avg, wsum)
            blocks.pop()

    out = [0.0] * len(y)
    for s, e, avg, _ in blocks:
        for i in range(s, e + 1):
            out[i] = avg
    return out


def _fit_monotone_decreasing_levels(k: List[float], c: List[float]) -> List[float]:
    # Fit C(K) with constraint: non-increasing in K.
    # Achieve via isotonic on -C (non-decreasing).
    y = [-v for v in c]
    y_hat = _isotonic_increasing(y)
    return [-v for v in y_hat]


def _fit_convex_decreasing_call_curve(k: List[float], c: List[float]) -> List[float]:
    # Heuristic no-arb-ish fit:
    # 1) enforce non-increasing levels (monotone)
    # 2) enforce convexity by isotonic regression on slopes (non-decreasing slopes)
    #    and keep slopes <= 0 (decreasing).
    if len(k) != len(c):
        raise ValueError("k and c must have same length")
    if len(k) < 3:
        return c

    # Ensure strictly increasing strikes.
    for i in range(1, len(k)):
        if k[i] <= k[i - 1]:
            return c

    c1 = _fit_monotone_decreasing_levels(k, c)

    dK = [k[i + 1] - k[i] for i in range(len(k) - 1)]
    slopes = []
    weights = []
    for i in range(len(dK)):
        if dK[i] <= 0:
            slopes.append(0.0)
            weights.append(1.0)
            continue
        s = (c1[i + 1] - c1[i]) / dK[i]
        slopes.append(min(s, 0.0))  # decreasing
        weights.append(dK[i])

    s_hat = _isotonic_increasing(slopes, weights)
    s_hat = [min(v, 0.0) for v in s_hat]

    c2 = [0.0] * len(c1)
    c2[0] = c1[0]
    for i in range(1, len(c2)):
        c2[i] = c2[i - 1] + s_hat[i - 1] * dK[i - 1]

    # Final monotone cleanup (numerical drift)
    c3 = _fit_monotone_decreasing_levels(k, c2)
    return c3


def compute_tail_and_pdf(points: List[DeribitPoint]) -> List[Dict[str, Any]]:
    pts = sorted(points, key=lambda p: p.strike)
    if len(pts) < 3:
        return []

    k = [p.strike for p in pts]
    c_raw = [p.call_mid_usd for p in pts]
    c_fit = _fit_convex_decreasing_call_curve(k, c_raw)

    # Tail probability from slope of fitted call price curve (r=0): T(K)=P(S_T>K) = -dC/dK
    tail: List[float] = [0.0] * len(pts)
    for i in range(len(pts)):
        if i == 0:
            dK = pts[1].strike - pts[0].strike
            dC = c_fit[1] - c_fit[0]
        elif i == len(pts) - 1:
            dK = pts[i].strike - pts[i - 1].strike
            dC = c_fit[i] - c_fit[i - 1]
        else:
            dK = pts[i + 1].strike - pts[i - 1].strike
            dC = c_fit[i + 1] - c_fit[i - 1]

        dC_dK = (dC / dK) if dK > 0 else 0.0
        tail[i] = _clamp01(-dC_dK)

    # PDF from slope of tail: f(K) = -d/dK T(K)
    pdf: List[float] = [0.0] * len(pts)
    for i in range(len(pts)):
        if i == 0:
            dK = pts[1].strike - pts[0].strike
            dT = tail[1] - tail[0]
        elif i == len(pts) - 1:
            dK = pts[i].strike - pts[i - 1].strike
            dT = tail[i] - tail[i - 1]
        else:
            dK = pts[i + 1].strike - pts[i - 1].strike
            dT = tail[i + 1] - tail[i - 1]

        dT_dK = (dT / dK) if dK > 0 else 0.0
        v = -dT_dK
        pdf[i] = v if v > 0 else 0.0

    out: List[Dict[str, Any]] = []
    for i, p in enumerate(pts):
        out.append(
            {
                "strike": p.strike,
                "prob_above": tail[i],
                "pdf": pdf[i],
                "call_mid_usd": p.call_mid_usd,
                "call_mid_usd_fit": c_fit[i],
                "index_price": p.index_price,
            }
        )
    return out


class State:
    def __init__(self) -> None:
        self.deribit_by_strike: Dict[float, DeribitPoint] = {}
        self.polymarket_by_strike: Dict[str, Dict[str, Any]] = {}
        self.series: Optional[str] = None
        self.event_slug: Optional[str] = None
        self.expiry_ts_ms: Optional[int] = None
        self._lock = asyncio.Lock()

    async def update_deribit(self, ev: Dict[str, Any]) -> None:
        strike = ev.get("strike")
        if not isinstance(strike, (int, float)):
            return

        call = ev.get("call") or {}
        call_bid = call.get("bid")
        call_ask = call.get("ask")
        idx = call.get("index_price")
        if idx is None:
            put = ev.get("put") or {}
            idx = put.get("index_price")

        if not isinstance(idx, (int, float)) or idx <= 0:
            return

        mid_coin = _mid(call_bid if isinstance(call_bid, (int, float)) else None,
                        call_ask if isinstance(call_ask, (int, float)) else None)
        if mid_coin is None:
            return

        p = DeribitPoint(strike=float(strike), call_mid_usd=float(mid_coin) * float(idx), index_price=float(idx))

        async with self._lock:
            self.deribit_by_strike[p.strike] = p
            self.series = ev.get("series") if isinstance(ev.get("series"), str) else self.series
            self.event_slug = self.event_slug
            expiry = ev.get("expiry_ts_ms")
            if isinstance(expiry, int):
                self.expiry_ts_ms = expiry

    async def update_polymarket(self, ev: Dict[str, Any]) -> None:
        strike = ev.get("strike")
        if not isinstance(strike, str):
            return
        async with self._lock:
            self.polymarket_by_strike[strike] = ev
            self.event_slug = ev.get("event_slug") if isinstance(ev.get("event_slug"), str) else self.event_slug

    async def snapshot_curve(self) -> Dict[str, Any]:
        async with self._lock:
            pts = list(self.deribit_by_strike.values())
            series = self.series
            event_slug = self.event_slug
            expiry_ts_ms = self.expiry_ts_ms
            pm = dict(self.polymarket_by_strike)

        curve = compute_tail_and_pdf(pts)

        # Join polymarket mids on matching strike strings where possible.
        for row in curve:
            k = row["strike"]
            k_str = str(int(k)) if float(k).is_integer() else str(k)
            ev = pm.get(k_str)
            if ev:
                row["pm_yes_mid"] = ev.get("yes_mid")
                row["pm_no_mid"] = ev.get("no_mid")

        return {
            "type": "implied.curve",
            "ts_ms": int(time.time() * 1000),
            "series": series,
            "event_slug": event_slug,
            "expiry_ts_ms": expiry_ts_ms,
            "points": curve,
        }


def build_html() -> str:
    return """<!doctype html>
<html>
<head>
  <meta charset=\"utf-8\" />
  <title>Implied PDF (Deribit) + Polymarket</title>
  <script src=\"https://cdn.plot.ly/plotly-2.30.0.min.js\"></script>
  <style>
    body { font-family: system-ui, sans-serif; margin: 16px; }
    #meta { margin: 8px 0; }
    #range { margin: 8px 0; font-weight: 600; }
  </style>
</head>
<body>
  <h3>Implied PDF (Deribit) + Polymarket mids</h3>
  <div id=\"meta\"></div>
  <div id=\"range\">Click two points to compute P(K1&lt;S&lt;=K2)</div>
  <div id=\"plot\" style=\"width: 100%; height: 520px;\"></div>

<script>
let selected = [];

function updateRange(points) {
  if (selected.length !== 2) return;
  const [a, b] = selected;
  const K1 = Math.min(a.strike, b.strike);
  const K2 = Math.max(a.strike, b.strike);
  const T1 = (a.strike === K1) ? a.prob_above : b.prob_above;
  const T2 = (a.strike === K2) ? a.prob_above : b.prob_above;
  const prob = (T1 - T2);
  document.getElementById('range').textContent = `Selected [${K1}, ${K2}]  P(K1<S<=K2) ≈ ${prob.toFixed(4)}`;
}

function renderCurve(payload) {
  const pts = payload.points || [];
  const x = pts.map(p => p.strike);
  const y = pts.map(p => p.pdf);
  const custom = pts.map(p => [p.prob_above, p.pm_yes_mid, p.pm_no_mid]);

  document.getElementById('meta').textContent = `series=${payload.series || '-'}  event=${payload.event_slug || '-'}  expiry_ts_ms=${payload.expiry_ts_ms || '-'}`;

  const trace = {
    x,
    y,
    mode: 'lines+markers',
    name: 'pdf',
    customdata: custom,
    hovertemplate:
      'K=%{x}<br>pdf=%{y:.6f}<br>P(S>K)=%{customdata[0]:.4f}<br>PM YES mid=%{customdata[1]}<br>PM NO mid=%{customdata[2]}<extra></extra>'
  };

  Plotly.react('plot', [trace], {
    xaxis: { title: 'Strike (USD)' },
    yaxis: { title: 'Density (arb-free not enforced yet)' },
    margin: { l: 60, r: 20, t: 20, b: 50 }
  });

  const plot = document.getElementById('plot');
  plot.on('plotly_click', (ev) => {
    if (!ev || !ev.points || ev.points.length === 0) return;
    const pt = ev.points[0];
    const strike = pt.x;
    const prob_above = pt.customdata[0];
    const row = { strike, prob_above };

    if (selected.length === 2) selected = [];
    selected.push(row);
    if (selected.length === 2) updateRange();
  });
}

const es = new EventSource('/events');
es.onmessage = (msg) => {
  try {
    const payload = JSON.parse(msg.data);
    if (payload.type === 'implied.curve') {
      renderCurve(payload);
    }
  } catch (e) {
    console.error(e);
  }
};
</script>
</body>
</html>"""


async def spawn_prediction(state: State) -> None:
    exe = os.environ.get("PREDICTION_EXE")
    if not exe:
        # Default to the repo build output.
        exe = os.path.join(os.getcwd(), "out", "build", "Release", "prediction.exe")

    event_slug = os.environ.get("EVENT_SLUG", "bitcoin-above-on-december-25")
    series = os.environ.get("DERIBIT_SERIES", "BTC-25DEC25")

    args = [
        exe,
        "--event-slug",
        event_slug,
        "--deribit-series",
        series,
        "--ndjson",
    ]

    proc = await asyncio.create_subprocess_exec(
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )

    async def drain_stderr() -> None:
        assert proc.stderr is not None
        while True:
            line = await proc.stderr.readline()
            if not line:
                return
            sys.stderr.write(line.decode("utf-8", errors="replace"))

    asyncio.create_task(drain_stderr())

    assert proc.stdout is not None
    while True:
        line = await proc.stdout.readline()
        if not line:
            break
        try:
            ev = json.loads(line)
        except Exception:
            continue

        t = ev.get("type")
        if t == "deribit.strike":
            await state.update_deribit(ev)
        elif t == "polymarket.tob":
            await state.update_polymarket(ev)


app = FastAPI()
state = State()


@app.on_event("startup")
async def _startup() -> None:
    asyncio.create_task(spawn_prediction(state))


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    return build_html()


@app.get("/events")
async def events() -> StreamingResponse:
    async def gen():
        # Send curve snapshots periodically.
        while True:
            payload = await state.snapshot_curve()
            yield f"data: {json.dumps(payload)}\n\n"
            await asyncio.sleep(1.0)

    return StreamingResponse(gen(), media_type="text/event-stream")
