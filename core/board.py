"""Board: the in-memory picture behind the dashboard.

In plain terms: the dashboard page cannot read Kafka itself, so a small server
reads the three output topics (state, alerts, decisions) and keeps just enough
in memory to draw the page: the latest of everything, a time series for the
charts, and a short event log. `snapshot()` returns it all as one JSON-able dict.

No Kafka or HTTP in here, so it is fast to test. Thread-safe: the Kafka reader
thread calls ingest_*, the web server threads call snapshot().
"""
from __future__ import annotations

import json
import threading
import time
from collections import deque
from typing import Deque, Dict, List, Optional

MAX_SERIES = 2000          # decisions kept for the charts (about a day at one per minute)
MAX_EVENTS = 300
SNAPSHOT_POINTS = 400      # series points sent to the browser (downsampled)
SNAPSHOT_EVENTS = 60
NEW_NIGHT_GAP_S = 3 * 3600.0   # a jump this big between decisions means a new night began
DAY_SPLIT_S = 12 * 3600.0      # a night runs about 17:00 to 08:30, so days are cut at noon


def _day_base(now: float) -> float:
    """Start of the 'day' the clock belongs to, so a repeated night always reads
    17:00 ... 08:00 +1d instead of an ever-growing day count."""
    if now < DAY_SPLIT_S:
        return 0.0
    return ((now - DAY_SPLIT_S) // 86400.0) * 86400.0


def _loads(raw: "bytes | str") -> Optional[dict]:
    try:
        d = json.loads(raw)
        return d if isinstance(d, dict) else None
    except (ValueError, TypeError):
        return None


class Board:
    def __init__(self):
        self._lock = threading.Lock()
        self.depot_id = "D1"
        self.now = 0.0                                   # newest event time seen
        self.decision: Optional[dict] = None
        self.buses: Dict[str, dict] = {}
        self.series: Deque[list] = deque(maxlen=MAX_SERIES)
        self.events: Deque[dict] = deque(maxlen=MAX_EVENTS)
        self._prev_at_risk: set = set()
        self._prev_cap: Optional[float] = None
        self._prev_offline: Dict[str, bool] = {}
        self._prev_derate: Dict[str, float] = {}
        self._prev_held: set = set()
        self.docs = {"state": 0, "alerts": 0, "decisions": 0, "bad": 0}
        self.updated_wall = 0.0
        self.source = "kafka"
        self.nights = 0                                  # how many times a new night began

    # ------------------------------------------------------------- ingest
    def ingest(self, kind: str, raw: "bytes | str") -> None:
        d = _loads(raw)
        with self._lock:
            if d is None or "ts" not in d:
                self.docs["bad"] += 1
                return
            self.updated_wall = time.time()
            if kind == "state":
                self._state(d)
            elif kind == "alerts":
                self._alert(d)
            elif kind == "decisions":
                self._decision(d)
            else:
                self.docs["bad"] += 1

    def _state(self, d: dict) -> None:
        self.docs["state"] += 1
        if d.get("kind") != "vehicle":
            return
        self.depot_id = d.get("depot_id", self.depot_id)
        self.buses[d["entity_id"]] = {
            k: d.get(k) for k in ("soc", "required_soc", "health", "age_s", "departure_ts",
                                  "strand_prob_now", "cell_imbalance_mv", "temp_c",
                                  "awaiting_telemetry", "departed", "capacity_kwh", "infeasible")}
        self.now = max(self.now, float(d["ts"]))

    def _alert(self, d: dict) -> None:
        self.docs["alerts"] += 1
        what = "cell imbalance" if d.get("kind") == "cell_imbalance" else str(d.get("kind", "alert")).replace("_", " ")
        level = d.get("level", "warn")
        text = f"{d.get('entity_id', '?')}: {what} {'cleared' if level == 'ok' else level}"
        if d.get("message"):
            text += f" ({d['message']})"
        self._event(float(d["ts"]), "alert", level, text)

    def _decision(self, d: dict) -> None:
        self.docs["decisions"] += 1
        ts = float(d["ts"])
        if self.series and ts - self.series[-1][0] > NEW_NIGHT_GAP_S:
            self._new_night(ts)
        self.now = max(self.now, ts)
        self.depot_id = d.get("depot_id", self.depot_id)
        self.decision = d
        proj, head = d.get("projection") or {}, d.get("headroom") or {}
        self.series.append([ts, d.get("kw_in_use", 0.0), d.get("cap_kw", 0.0),
                            proj.get("bsafe_missed"), proj.get("fifo_missed"),
                            head.get("cap_loss_pct"), (d.get("counts") or {}).get("planned", 0)])

        cap = d.get("cap_kw")
        if self._prev_cap is not None and cap != self._prev_cap:
            self._event(ts, "grid", "warn" if cap < self._prev_cap else "ok",
                        f"Grid cap {self._prev_cap:g} to {cap:g} kW")
        self._prev_cap = cap

        for c in d.get("chargers", []):
            cid, off = c["id"], not c.get("online", True)
            if cid in self._prev_offline and self._prev_offline[cid] != off:
                self._event(ts, "charger", "crit" if off else "ok",
                            f"{cid} {'went offline' if off else 'back online'}")
            self._prev_offline[cid] = off

        at_risk = set(d.get("at_risk", []))
        for vid in sorted(at_risk - self._prev_at_risk):
            slack = next((r.get("slack_s") for r in d.get("assignments", []) + d.get("waiting", [])
                          if r.get("vehicle") == vid), None)
            tail = f", {abs(slack) / 60:.0f} min short" if isinstance(slack, (int, float)) and slack < 0 else ""
            self._event(ts, "risk", "warn", f"{vid} may miss departure{tail}")
        for vid in sorted(self._prev_at_risk - at_risk):
            self._event(ts, "risk", "ok", f"{vid} back on track")
        self._prev_at_risk = at_risk

        held = {w["vehicle"] for w in d.get("waiting", []) if w.get("reason") == "HEALTH_CRITICAL"}
        for vid in sorted(held - self._prev_held):
            self._event(ts, "health", "crit", f"{vid} held back from charging: battery critical")
        self._prev_held = held

        for ch in d.get("changes", []):
            if ch.get("reason") == "BUMPED_FOR_URGENT":
                self._event(ts, "plan", "info", f"{ch['vehicle']} bumped for a more urgent bus")

    def _new_night(self, ts: float) -> None:
        """The simulated clock jumped forward by hours: the depot is starting a new
        night. Start the charts and the log afresh, so they always show one night."""
        self.series.clear()
        self.events.clear()
        self._prev_at_risk, self._prev_held = set(), set()
        self._prev_cap = None
        self._prev_offline, self._prev_derate = {}, {}
        self.nights += 1
        self._event(ts, "night", "info", "A new night begins at the depot")

    def _event(self, ts: float, kind: str, level: str, text: str) -> None:
        self.events.append({"ts": ts, "kind": kind, "level": level, "text": text})

    # ------------------------------------------------------------- output
    def snapshot(self) -> dict:
        with self._lock:
            series = list(self.series)
            if len(series) > SNAPSHOT_POINTS:
                n = SNAPSHOT_POINTS - 1                    # keep room for the newest point
                step = len(series) / n
                series = [series[int(i * step)] for i in range(n)] + [series[-1]]
            d = self.decision or {}
            return {
                "source": self.source, "depot_id": self.depot_id, "now": self.now,
                "day_base": _day_base(self.now), "nights": self.nights,
                "age_s": round(time.time() - self.updated_wall, 1) if self.updated_wall else None,
                "cap_kw": d.get("cap_kw"), "kw_in_use": d.get("kw_in_use"),
                "decision": d, "buses": self.buses,
                "series": series, "series_cols": ["ts", "kw", "cap", "bsafe_missed", "fifo_missed",
                                                  "headroom_cap_pct", "planned"],
                "events": list(self.events)[-SNAPSHOT_EVENTS:][::-1],
                "docs": dict(self.docs)}
