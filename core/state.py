"""StateEngine: the brain of the `depot-state` stage.

In plain terms: it takes raw events from the input topic, one at a time, and
turns them into three kinds of output:

  * state   - what we currently believe about each bus (charge level, health,
              how risky it is to leave right now, how fresh our data is),
              plus charger and grid facts passed along for the next stage.
  * alerts  - battery warnings, emitted only when a level CHANGES.
  * dead    - messages we refused (broken, or too late), with the reason.

It does no Kafka I/O itself: you hand it bytes, it hands back
(kind, key, bytes) tuples. That keeps it fast to test and easy to reason about.
Output order is deterministic for a given input order.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .anomaly import VehicleHealthMonitor
from .ingest import ACCEPT, DEAD, DROP, Ingestor
from .readiness import (ConsumptionEstimator, required_charge,
                        staleness_multiplier, stranding_probability)
from .schema import Envelope

Out = Tuple[str, str, bytes]          # (kind, kafka key, json bytes); kind: state/alerts/dead

STATE, ALERTS, DEADLETTER = "state", "alerts", "dead"


def _dump(obj: dict) -> bytes:
    return json.dumps(obj, separators=(",", ":"), sort_keys=True).encode()


@dataclass
class Vehicle:
    """Everything we remember about one bus."""
    entity_id: str
    depot_id: str = "D1"
    monitor: VehicleHealthMonitor = field(default_factory=VehicleHealthMonitor)
    estimator: ConsumptionEstimator = field(default_factory=ConsumptionEstimator)
    ts: float = 0.0                       # event time of newest telemetry
    soc: Optional[float] = None
    temp_c: float = 20.0
    cell_mv: float = 0.0
    speed_kph: float = 0.0
    ref_odo: Optional[float] = None       # reference point for learning consumption
    ref_soc: Optional[float] = None
    sched: Optional[dict] = None          # latest schedule payload


@dataclass
class Counters:
    accepted: int = 0
    duplicates: int = 0
    dead: int = 0
    ignored: int = 0
    states: int = 0
    alerts: int = 0


class StateEngine:
    def __init__(self, allowed_lateness_s: float = 30.0, sweep_every_s: float = 60.0,
                 fresh_s: float = 5.0):
        self.ingest = Ingestor(allowed_lateness_s=allowed_lateness_s)
        self.vehicles: Dict[str, Vehicle] = {}
        self.sweep_every_s = sweep_every_s
        self.fresh_s = fresh_s
        self.watermark = 0.0              # newest event time seen anywhere
        self._last_sweep = 0.0
        self.count = Counters()

    # ------------------------------------------------------------- main entry
    def process(self, raw: "bytes | str") -> List[Out]:
        v = self.ingest.process(raw)
        if v.action == DEAD:
            self.count.dead += 1
            key = v.envelope.entity_id if v.envelope else "unparsed"
            return [(DEADLETTER, key, _dump(v.dead_letter(raw)))]
        if v.action == DROP:
            self.count.duplicates += 1
            return []
        assert v.action == ACCEPT and v.envelope is not None
        self.count.accepted += 1
        env = v.envelope
        out: List[Out] = []
        if env.ts > self.watermark:
            self.watermark = env.ts

        if env.type == "telemetry":
            out += self._telemetry(env)
        elif env.type == "schedule":
            out += self._schedule(env)
        elif env.type in ("charger", "grid"):
            out.append(self._passthrough(env))
        else:                                   # "control" belongs to the simulator, not to us
            self.count.ignored += 1

        out += self._maybe_sweep()
        self.count.states += sum(1 for k, _, _ in out if k == STATE)
        self.count.alerts += sum(1 for k, _, _ in out if k == ALERTS)
        return out

    # ------------------------------------------------------------- handlers
    def _veh(self, entity_id: str, depot_id: str) -> Vehicle:
        veh = self.vehicles.get(entity_id)
        if veh is None:
            veh = self.vehicles[entity_id] = Vehicle(entity_id, depot_id)
        return veh

    def _telemetry(self, env: Envelope) -> List[Out]:
        p, veh = env.payload, self._veh(env.entity_id, env.depot_id)
        veh.ts, veh.soc = env.ts, p["soc"]
        veh.temp_c, veh.speed_kph = p["temp_c"], p["speed_kph"]
        veh.cell_mv = (p["cell_v_max"] - p["cell_v_min"]) * 1000.0
        self._learn_consumption(veh, p)

        out: List[Out] = []
        for a in veh.monitor.update(env.ts, p["cell_v_min"], p["cell_v_max"], p["temp_c"]):
            out.append((ALERTS, env.entity_id, _dump({
                "v": 1, "depot_id": env.depot_id, "entity_id": env.entity_id, "ts": env.ts,
                "kind": a.kind, "level": a.level, "value": round(a.value, 3),
                "message": a.message})))
        out.append(self._vehicle_state(env.depot_id, veh, now=env.ts))
        return out

    def _learn_consumption(self, veh: Vehicle, p: dict) -> None:
        """Teach the estimator real Wh/km: distance driven vs. battery energy used."""
        sched = veh.sched or {}
        cap = sched.get("capacity_kwh")
        if cap is None:
            return
        if veh.ref_odo is None or p["odo_km"] < veh.ref_odo:
            veh.ref_odo, veh.ref_soc = p["odo_km"], p["soc"]
            return
        d_km = p["odo_km"] - veh.ref_odo
        if d_km >= veh.estimator.min_km:
            used_kwh = max(0.0, veh.ref_soc - p["soc"]) * cap * sched.get("soh", 1.0)
            veh.estimator.update(d_km, used_kwh)
            veh.ref_odo, veh.ref_soc = p["odo_km"], p["soc"]
        elif p["soc"] > (veh.ref_soc or 0.0):         # charging: restart the reference point
            veh.ref_odo, veh.ref_soc = p["odo_km"], p["soc"]

    @staticmethod
    def _is_new_visit(old: Optional[dict], new: dict) -> bool:
        """True when a bus is plugging in for a NEW trip cycle: it comes back after
        the departure we knew about. A schedule that merely moves the departure
        (e.g. called out early) or repeats itself is not a new visit."""
        if not old or "departure_ts" not in old:
            return False
        plug = new.get("plug_ts")
        if plug is not None:
            return plug >= old["departure_ts"]
        return new.get("departure_ts", 0.0) >= old["departure_ts"] + 6 * 3600.0

    def _schedule(self, env: Envelope) -> List[Out]:
        veh = self._veh(env.entity_id, env.depot_id)
        if self._is_new_visit(veh.sched, env.payload):
            # Yesterday's battery readings and health flags say nothing about
            # tonight: forget them, so a bus that was critical last night is not
            # held back before it has even arrived.
            veh.soc, veh.ts, veh.temp_c, veh.cell_mv, veh.speed_kph = None, 0.0, 20.0, 0.0, 0.0
            veh.ref_odo = veh.ref_soc = None
            veh.monitor = VehicleHealthMonitor()
            veh.estimator = ConsumptionEstimator()
        veh.sched = dict(env.payload)
        # Start from the bus's own expected Wh/km until real driving teaches us better.
        if veh.estimator.samples == 0 and "wh_per_km" in env.payload:
            veh.estimator.mean = float(env.payload["wh_per_km"])
        return [self._vehicle_state(env.depot_id, veh, now=env.ts)]

    def _passthrough(self, env: Envelope) -> Out:
        doc = {"v": 1, "kind": env.type, "depot_id": env.depot_id,
               "entity_id": env.entity_id, "ts": env.ts, **env.payload}
        return (STATE, env.depot_id, _dump(doc))

    # ------------------------------------------------------------- state document
    def _vehicle_state(self, depot_id: str, veh: Vehicle, now: float) -> Out:
        age = self._tele_age(veh, now)               # None until the first battery reading
        mult = staleness_multiplier(age, fresh_s=self.fresh_s) if age is not None else 1.0
        departed = bool(veh.sched) and now >= veh.sched["departure_ts"]
        doc = {"v": 1, "kind": "vehicle", "depot_id": depot_id, "entity_id": veh.entity_id,
               "ts": now, "soc": veh.soc, "temp_c": veh.temp_c,
               "cell_imbalance_mv": round(veh.cell_mv, 1), "health": veh.monitor.worst_level,
               "age_s": round(age, 1) if age is not None else None,
               "awaiting_telemetry": veh.soc is None, "departed": departed,
               "stale_mult": round(mult, 3), "wh_per_km": round(veh.estimator.mean, 1),
               "sigma_wh_per_km": round(veh.estimator.sigma, 1),
               "samples": veh.estimator.samples}
        s = veh.sched
        if s is not None:
            cap, soh = s.get("capacity_kwh"), s.get("soh", 1.0)
            doc.update({"departure_ts": s["departure_ts"], "planned_km": s["planned_km"],
                        "plug_ts": s.get("plug_ts"), "capacity_kwh": cap, "soh": soh})
            if cap is not None:
                rc = required_charge(s["planned_km"], veh.estimator.mean, veh.estimator.sigma,
                                     cap, soh, stale_mult=mult)
                doc.update({"required_soc": round(rc.target_soc, 4),
                            "trip_kwh": round(rc.trip_kwh, 2), "infeasible": rc.infeasible})
                if veh.soc is not None:
                    doc["strand_prob_now"] = round(stranding_probability(
                        veh.soc, s["planned_km"], veh.estimator.mean, veh.estimator.sigma,
                        cap, soh, stale_mult=mult), 4)
        return (STATE, depot_id, _dump(doc))

    @staticmethod
    def _tele_age(veh: Vehicle, now: float) -> Optional[float]:
        """Seconds since the last BATTERY reading (schedule messages don't count)."""
        return None if veh.soc is None else max(0.0, now - veh.ts)

    # ------------------------------------------------------------- silence handling
    def _maybe_sweep(self) -> List[Out]:
        """A bus that goes quiet sends no events, so nothing would ever update its
        state. Every `sweep_every_s` of event time we re-publish the state of quiet
        buses, with their uncertainty widened by how long they've been silent."""
        if self.watermark - self._last_sweep < self.sweep_every_s:
            return []
        self._last_sweep = self.watermark
        out: List[Out] = []
        for veh in self.vehicles.values():
            age = self._tele_age(veh, self.watermark)
            left = bool(veh.sched) and self.watermark >= veh.sched["departure_ts"]
            if age is not None and age > self.fresh_s and not left:
                out.append(self._vehicle_state(veh.depot_id, veh, now=self.watermark))
        return out
