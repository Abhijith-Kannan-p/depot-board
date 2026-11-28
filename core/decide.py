"""DecisionEngine: the brain of the `depot-decide` stage.

In plain terms: it reads the *state* documents that depot-state wrote (one per
bus, plus charger and grid facts), keeps a picture of the whole depot, and
every minute of event time it answers:

  * Who should charge on which charger, at what power, and WHY (reason codes)?
  * Is anyone about to miss their departure (negative slack)?
  * If we had just used first-come-first-served instead, how many buses would
    miss their departure from this exact situation?   <- the counterfactual
  * How much can go wrong (cap loss, charger failures) before a bus is missed?
    <- resilience headroom

One decision document comes out per tick, keyed by depot id. A "tick" is one
moment of event time; we only decide once ALL documents for that moment have
arrived (when the first document of the NEXT moment shows up), so a decision
never uses a half-updated picture.

No Kafka in here: bytes in, (key, bytes) out. Deterministic and easy to test.
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Dict, List, Optional, Set, Tuple

from .headroom import resilience_headroom
from .scheduler import Charger, FifoPolicy, SlackPolicy, VState, simulate

Out = Tuple[str, bytes]                      # (kafka key, json bytes)


def _dump(obj: dict) -> bytes:
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode()


@dataclass
class Counters:
    docs: int = 0
    bad: int = 0
    decisions: int = 0
    projections: int = 0
    headrooms: int = 0
    compute_ms: float = 0.0


class DecisionEngine:
    def __init__(self, decide_every_s: float = 60.0, project_every_s: float = 300.0,
                 headroom_every_s: float = 900.0, projection_dt_s: float = 300.0,
                 headroom_dt_s: float = 600.0, default_cap_kw: float = 380.0):
        self.decide_every_s = decide_every_s
        self.project_every_s = project_every_s
        self.headroom_every_s = headroom_every_s
        self.projection_dt_s = projection_dt_s
        self.headroom_dt_s = headroom_dt_s
        self.cap_kw = default_cap_kw
        self.depot_id = "D1"
        self.buses: Dict[str, dict] = {}            # latest state document per bus
        self.chargers: Dict[str, dict] = {}
        self.policy = SlackPolicy()
        self.prev: Dict[str, str] = {}              # vehicle -> charger from last decision
        self.prev_reason: Dict[str, str] = {}
        self.cur_ts: Optional[float] = None         # the moment currently being collected
        self.last_decide_ts = -1e18
        self.last_proj_ts = -1e18
        self.last_head_ts = -1e18
        self.projection: Optional[dict] = None
        self.headroom: Optional[dict] = None
        self._dirty = False
        self.count = Counters()

    # ------------------------------------------------------------- main entry
    def process(self, raw: "bytes | str") -> List[Out]:
        try:
            doc = json.loads(raw)
            ts = float(doc["ts"])
            kind = doc["kind"]
            if kind not in ("vehicle", "charger", "grid"):
                raise ValueError(f"unknown kind {kind!r}")
        except (ValueError, KeyError, TypeError, json.JSONDecodeError):
            self.count.bad += 1
            return []
        self.count.docs += 1

        out: List[Out] = []
        if self.cur_ts is not None and ts > self.cur_ts:
            # the previous moment is complete: decide for it, then move on
            if self._due(self.cur_ts):
                out.append(self._decide(self.cur_ts))
        if self.cur_ts is None or ts > self.cur_ts:
            self.cur_ts = ts
        self._apply(kind, doc)
        return out

    def _due(self, ts: float) -> bool:
        return (ts - self.last_decide_ts >= self.decide_every_s) or self._dirty

    # ------------------------------------------------------------- world model
    def _apply(self, kind: str, doc: dict) -> None:
        self.depot_id = doc.get("depot_id", self.depot_id)
        if kind == "vehicle":
            self.buses[doc["entity_id"]] = doc
        elif kind == "charger":
            old = self.chargers.get(doc["entity_id"])
            self.chargers[doc["entity_id"]] = doc
            if old is None or (old.get("state"), old.get("derate")) != (doc.get("state"), doc.get("derate")):
                self._dirty = True              # a fault or derate: react now, don't wait
        elif kind == "grid":
            cap = float(doc.get("cap_kw", self.cap_kw))
            if cap != self.cap_kw:
                self._dirty = True
            self.cap_kw = cap

    def _chargers(self) -> List[Charger]:
        out = []
        for cid in sorted(self.chargers):
            d = self.chargers[cid]
            out.append(Charger(cid, float(d.get("max_kw", 0.0)), float(d.get("derate", 1.0)),
                               online=d.get("state") not in ("fault", "offline")))
        return out

    def _eligible(self, now: float) -> Tuple[List[VState], Dict[str, str], Dict[str, dict]]:
        """Buses we can plan for now, buses we must hold, and the doc for each."""
        plan_for: List[VState] = []
        held: Dict[str, str] = {}
        for bid in sorted(self.buses):
            d = self.buses[bid]
            if d.get("soc") is None or d.get("capacity_kwh") is None or d.get("required_soc") is None:
                continue                         # no battery reading or schedule yet
            if d.get("departed") or now >= d["departure_ts"]:
                continue
            if d["soc"] >= d["required_soc"] - 1e-6:
                continue                         # already charged enough
            if d.get("health") == "crit":
                held[bid] = "HEALTH_CRITICAL"    # never push charge into a failing battery
                continue
            plan_for.append(VState(
                id=bid, capacity_kwh=float(d["capacity_kwh"]), soh=float(d.get("soh") or 1.0),
                soc=float(d["soc"]), target_soc=float(d["required_soc"]),
                plug_ts=min(float(d.get("plug_ts") or now), now),
                departure_ts=float(d["departure_ts"]), temp_c=float(d.get("temp_c", 25.0))))
        return plan_for, held, self.buses

    # ------------------------------------------------------------- one decision
    def _decide(self, now: float) -> Out:
        t0 = time.perf_counter()
        vehicles, held, _ = self._eligible(now)
        chargers = self._chargers()
        plan = self.policy.allocate(now, vehicles, chargers, self.cap_kw, self.prev, set())

        by = {v.id: v for v in vehicles}
        assignments, waiting, changes = [], [], []
        for vid in sorted(by):
            v, d = by[vid], self.buses[vid]
            reason = plan.reasons.get(vid, "WAITING_NO_CHARGER")
            base = {"vehicle": vid, "reason": reason, "soc": round(v.soc, 4),
                    "target_soc": round(v.target_soc, 4), "departure_ts": v.departure_ts,
                    "slack_s": _num(plan.slack_s.get(vid)), "health": d.get("health", "ok"),
                    "stale": bool((d.get("age_s") or 0.0) > 30.0)}
            if vid in plan.assign:
                cid, kw = plan.assign[vid]
                assignments.append({**base, "charger": cid, "kw": round(kw, 1)})
            else:
                waiting.append(base)
            if self.prev_reason.get(vid) != reason or self.prev.get(vid) != (plan.assign.get(vid) or (None,))[0]:
                changes.append({"vehicle": vid, "reason": reason,
                                "charger": (plan.assign.get(vid) or (None,))[0],
                                "was": self.prev_reason.get(vid)})
        for vid, why in held.items():
            waiting.append({"vehicle": vid, "reason": why, "health": "crit",
                            "soc": self.buses[vid]["soc"], "slack_s": None})
            if self.prev_reason.get(vid) != why:
                changes.append({"vehicle": vid, "reason": why, "charger": None,
                                "was": self.prev_reason.get(vid)})
        self.prev = {vid: cid for vid, (cid, _) in plan.assign.items()}
        self.prev_reason = {**{a["vehicle"]: a["reason"] for a in assignments + waiting}}

        at_risk = sorted([vid for vid, s in plan.slack_s.items() if s is not None and s < 0]
                         + [vid for vid in held])
        if now - self.last_proj_ts >= self.project_every_s:
            self._project(now, vehicles, chargers)
        if now - self.last_head_ts >= self.headroom_every_s:
            self._compute_headroom(now, vehicles, chargers)

        kw_total = sum(a["kw"] for a in assignments)
        doc = {"v": 1, "depot_id": self.depot_id, "ts": now, "cap_kw": self.cap_kw,
               "kw_in_use": round(kw_total, 1),
               "chargers": [{"id": c.id, "eff_kw": round(c.eff_kw, 1), "online": c.online}
                            for c in chargers],
               "assignments": assignments, "waiting": waiting, "changes": changes,
               "at_risk": at_risk, "projection": self.projection, "headroom": self.headroom,
               "counts": {"buses_known": len(self.buses), "planned": len(vehicles),
                          "charging": len(assignments), "waiting": len(waiting)}}
        self.last_decide_ts = now
        self._dirty = False
        self.count.decisions += 1
        self.count.compute_ms += (time.perf_counter() - t0) * 1000.0
        return (self.depot_id, _dump(doc))

    # ------------------------------------------------------------- counterfactual + headroom
    def _project(self, now: float, vehicles: List[VState], chargers: List[Charger]) -> None:
        """Replay both policies forward from THIS situation and compare outcomes."""
        self.last_proj_ts = now
        if not vehicles:
            self.projection = {"computed_at": now, "bsafe_missed": 0, "fifo_missed": 0,
                               "bsafe_missed_ids": [], "fifo_missed_ids": [], "buses": 0}
            return
        b = simulate(vehicles, chargers, self.cap_kw, SlackPolicy(), now, dt=self.projection_dt_s)
        f = simulate(vehicles, chargers, self.cap_kw, FifoPolicy(), now, dt=self.projection_dt_s)
        self.projection = {"computed_at": now, "buses": len(vehicles),
                           "bsafe_missed": len(b.missed), "fifo_missed": len(f.missed),
                           "bsafe_missed_ids": sorted(b.missed), "fifo_missed_ids": sorted(f.missed),
                           "bsafe_peak_kw": round(b.peak_kw, 1), "fifo_peak_kw": round(f.peak_kw, 1)}
        self.count.projections += 1

    def _compute_headroom(self, now: float, vehicles: List[VState], chargers: List[Charger]) -> None:
        self.last_head_ts = now
        if not vehicles:
            self.headroom = {"computed_at": now, "cap_loss_pct": 100.0, "chargers_loss": len(chargers),
                             "base_missed": 0, "already_failing": False}
            return
        h = resilience_headroom(vehicles, chargers, self.cap_kw, now, dt=self.headroom_dt_s)
        self.headroom = {"computed_at": now, "cap_loss_pct": h.cap_loss_pct,
                         "chargers_loss": h.chargers_loss, "base_missed": h.base_missed,
                         "already_failing": h.already_failing}
        self.count.headrooms += 1


def _num(x) -> Optional[float]:
    """JSON cannot hold infinity; use null for 'never'."""
    if x is None or x != x or x in (float("inf"), float("-inf")):
        return None
    return round(float(x), 1)
