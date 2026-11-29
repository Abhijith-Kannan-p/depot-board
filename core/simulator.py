"""The Bsafe "fake world": a simulated bus depot that emits real-looking events.

Why it exists: the pipeline needs live data, and judges must see it react to
trouble. This simulator plays the part of the vehicles, chargers and grid. It
runs the *status quo* (first-come-first-served charging) so Bsafe can forecast
what that leads to and advise something better. It never controls anything real.

Time: each call to `step()` advances simulated time by `dt` seconds and returns
the events that happened. Running one step per real second with dt=60 plays a
whole night in about 12 minutes ("time-lapse").

Troubles are injected with short text commands (see `apply_command`), so a
dashboard button, a script, or a judge can trigger them live. Everything is
deterministic: same seed + same commands = identical output.
"""
from __future__ import annotations

import json
import random
from dataclasses import dataclass, replace
from typing import Dict, List, Optional, Tuple

from .battery import charge_step, ocv
from .readiness import required_charge
from .scenario import make_depot
from .scheduler import Charger, FifoPolicy, SlackPolicy, VState

HOUR = 3600.0
DEPOT_LAT, DEPOT_LON = 12.9716, 77.5946
SERIES_CELLS = 96                      # cells in series -> pack voltage scale

# The demo "storm night", as (simulated time in seconds, command). Day 0 starts
# at 00:00; the depot opens for the night at 17:00. The depot's normal grid cap
# for this scenario is DEMO_CAP_KW. The trouble arrives in the busy early
# evening, while there is still plenty of charging left to do, which is when a
# good plan can actually change the outcome.
DEMO_CAP_KW = 380.0
DEMO_SCRIPT: List[Tuple[float, str]] = [
    (22.00 * HOUR, "charger_fault:CH-01"),            # 22:00 two chargers die
    (22.00 * HOUR, "charger_fault:CH-02"),
    (22.50 * HOUR, "cap:300"),                        # 22:30 grid cuts the power cap
    (22.75 * HOUR, "cell_drift:BUS-07"),              # 22:45 a weak cell starts drifting
    (23.00 * HOUR, "dropout:BUS-09:900"),             # 23:00 a bus goes silent for 15 min
    (23.50 * HOUR, "early_departure:BUS-03:3"),       # 23:30 four buses called out 3 h early
    (23.50 * HOUR, "early_departure:BUS-12:3"),
    (23.50 * HOUR, "early_departure:BUS-21:3"),
    (23.50 * HOUR, "early_departure:BUS-30:3"),
    (24.50 * HOUR, "overheat:BUS-18"),                # 00:30 a pack starts overheating
]


def demo_simulator(seed: int = 7, **kwargs) -> "DepotSimulator":
    """The storm-night simulator exactly as demonstrated."""
    kwargs.setdefault("cap_kw", DEMO_CAP_KW)
    kwargs.setdefault("script", list(DEMO_SCRIPT))
    return DepotSimulator(seed=seed, **kwargs)


@dataclass
class _Bus:
    v: VState                       # the vehicle's fixed facts + current soc
    planned_km: float
    wh_per_km: float
    temp_c: float
    odo_km: float
    drift_mv: float = 0.0           # extra cell imbalance, grows once drifting starts
    drifting: bool = False
    overheating: bool = False
    overheat_ticks: int = 0
    dropout_until: float = 0.0
    schedule_dirty: bool = True     # re-announce the schedule on next step


class DepotSimulator:
    def __init__(self, seed: int = 7, n_vehicles: int = 40, n_chargers: int = 8,
                 cap_kw: float = 420.0, dt: float = 60.0, ambient_c: float = 22.0,
                 script: Optional[List[Tuple[float, str]]] = None,
                 chaos_rate: float = 0.0, depot_id: str = "D1", policy=None,
                 day_offset: int = 0, seq_start: int = 0):
        vs, chargers, cap, t0 = make_depot(seed=seed, n_vehicles=n_vehicles,
                                           n_chargers=n_chargers, cap_kw=cap_kw)
        # Play this night `day_offset` whole days later (clock, arrivals, departures
        # and the scripted trouble all move together). Lets the same night repeat
        # with a clock that only ever moves forward, which downstream stages need.
        shift = float(day_offset) * 24.0 * HOUR
        t0 += shift
        vs = [replace(v, plug_ts=v.plug_ts + shift, departure_ts=v.departure_ts + shift) for v in vs]
        script = [(ts + shift, cmd) for ts, cmd in (script or [])]
        self.seq_start = int(seq_start)
        self.rng = random.Random(seed * 7919 + 13)
        self.depot_id = depot_id
        self.dt = dt
        self.t = t0
        self.cap_kw = cap
        self.ambient_c = ambient_c
        self.chargers: List[Charger] = chargers
        self.buses: Dict[str, _Bus] = {}
        for v in vs:
            km = round(self.rng.uniform(110.0, 190.0), 1)
            wh = round(self.rng.uniform(650.0, 850.0), 1)
            # the charge target comes from the announced trip, so the world and
            # the Bsafe engine agree on what "ready" means
            target = required_charge(km, wh, 60.0, v.capacity_kwh, v.soh).target_soc
            self.buses[v.id] = _Bus(
                v=replace(v, target_soc=round(target, 3)), planned_km=km, wh_per_km=wh,
                temp_c=ambient_c, odo_km=round(self.rng.uniform(5_000, 90_000), 1))
        self.script = sorted(script or [], key=lambda s: s[0])
        self.chaos_rate = chaos_rate
        self._seq: Dict[Tuple[str, str], int] = {}
        self._prev: Dict[str, str] = {}
        self._blocked_until: Dict[str, float] = {}
        # the depot's own habit is first-come-first-served; pass SlackPolicy() to
        # see the night as it would go if the operator followed Bsafe's plan
        self._policy = policy if policy is not None else FifoPolicy()
        self._step_n = 0
        self._chargers_dirty = True
        self._grid_dirty = True
        self._last_kw: Dict[str, float] = {}      # charger id -> kW delivered last step
        self._cid_of: Dict[str, str] = {}         # vehicle id -> charger id

    # ------------------------------------------------------------------ commands
    def apply_command(self, command: str) -> None:
        """Inject trouble. Raises ValueError for anything not understood.

        charger_fault:CH-01            charger goes offline
        charger_derate:CH-01:0.5       charger runs at half power
        charger_restore:CH-01          charger back to normal
        cap:320                        grid power cap becomes 320 kW
        early_departure:BUS-12:3       bus must leave 3 hours earlier
        cell_drift:BUS-07              weak cell starts drifting apart
        overheat:BUS-07                pack starts heating abnormally
        dropout:BUS-09:900             bus stops reporting for 900 s
        clear:BUS-07                   remove drift/overheat from a bus
        """
        parts = command.strip().split(":")
        name, args = parts[0], parts[1:]
        try:
            if name in ("charger_fault", "charger_derate", "charger_restore"):
                cid = args[0]
                if cid not in {c.id for c in self.chargers}:
                    raise ValueError(f"unknown charger {cid}")
                self.chargers = [
                    (replace(c, online=(name != "charger_fault"),
                             derate=(float(args[1]) if name == "charger_derate" else 1.0)))
                    if c.id == cid else c for c in self.chargers]
                self._chargers_dirty = True
            elif name == "cap":
                self.cap_kw = max(0.0, float(args[0]))
                self._grid_dirty = True
            elif name == "early_departure":
                bus = self._bus(args[0])
                hours = float(args[1])
                bus.v = replace(bus.v, departure_ts=max(self.t + HOUR, bus.v.departure_ts - hours * HOUR))
                bus.schedule_dirty = True
            elif name in ("cell_drift", "overheat", "clear"):
                bus = self._bus(args[0])
                if name == "cell_drift":
                    bus.drifting = True
                elif name == "overheat":
                    bus.overheating = True
                else:
                    bus.drifting = bus.overheating = False
                    bus.drift_mv = 0.0
                    bus.overheat_ticks = 0
            elif name == "dropout":
                bus = self._bus(args[0])
                bus.dropout_until = self.t + float(args[1])
            else:
                raise ValueError(f"unknown command '{name}'")
        except (IndexError, KeyError) as e:
            raise ValueError(f"bad command '{command}': {e}") from e

    def last_departure(self) -> float:
        """Simulated time at which the last bus leaves (the night is over after this)."""
        return max(b.v.departure_ts for b in self.buses.values())

    def _bus(self, vid: str) -> _Bus:
        if vid not in self.buses:
            raise ValueError(f"unknown vehicle {vid}")
        return self.buses[vid]

    # ------------------------------------------------------------------ events
    def _env(self, kind: str, entity: str, payload: dict) -> dict:
        key = (entity, kind)
        self._seq[key] = self._seq.get(key, self.seq_start) + 1
        return {"v": 1, "type": kind, "id": f"{entity}-{kind}-{self._seq[key]}",
                "ts": round(self.t, 3), "depot_id": self.depot_id, "entity_id": entity,
                "seq": self._seq[key], "payload": payload}

    def step(self) -> List[dict]:
        """Advance one tick and return the event dicts it produced (already valid)."""
        while self.script and self.script[0][0] <= self.t:
            self.apply_command(self.script.pop(0)[1])
        out: List[dict] = []
        self._advance_physics()
        self._step_n += 1
        out += self._telemetry_events()
        out += self._charger_events()
        out += self._grid_events()
        out += self._schedule_events()
        self.t += self.dt
        return out

    # ------------------------------------------------------------------ physics
    def _advance_physics(self) -> None:
        t, dt = self.t, self.dt
        eligible = [replace(b.v) for b in self.buses.values()
                    if b.v.plug_ts <= t < b.v.departure_ts and b.v.soc < b.v.target_soc - 1e-6]
        self._prev = {vid: cid for vid, cid in self._prev.items()
                      if any(e.id == vid for e in eligible)}
        blocked = {vid for vid, u in self._blocked_until.items() if t < u}
        plan = self._policy.allocate(t, eligible, self.chargers, self.cap_kw, self._prev, blocked)
        self._last_kw = {c.id: 0.0 for c in self.chargers}
        self._cid_of = {}
        for vid, (cid, kw) in plan.assign.items():
            if self._prev.get(vid) != cid:
                self._blocked_until[vid] = t + 180.0
                kw = 0.0
            elif vid in blocked:
                kw = 0.0
            bus = self.buses[vid]
            step = min(dt, bus.v.departure_ts - t)
            bus.v = replace(bus.v, soc=charge_step(bus.v.soc, kw, step,
                                                  bus.v.capacity_kwh, bus.v.soh))
            self._last_kw[cid] = kw
            self._cid_of[vid] = cid
        self._prev = {vid: cid for vid, (cid, _) in plan.assign.items()}
        for bus in self.buses.values():
            kw = self._last_kw.get(self._cid_of.get(bus.v.id, ""), 0.0) if bus.v.id in self._cid_of else 0.0
            if bus.overheating:
                # a thermal fault feeds on itself: no cooling, and the heating
                # speeds up the longer it lasts
                bus.overheat_ticks += 1
                bus.temp_c += 0.5 * (dt / 60.0) * (1.0 + bus.overheat_ticks / 20.0)
            else:
                target = self.ambient_c + 0.08 * kw
                bus.temp_c += (target - bus.temp_c) * min(1.0, dt / 600.0)
            if bus.drifting:
                bus.drift_mv += 0.8 * (dt / 60.0)                # weak cell diverging

    def _present(self, b: _Bus) -> bool:
        return b.v.plug_ts <= self.t < b.v.departure_ts

    def _telemetry_events(self) -> List[dict]:
        out = []
        for vid in sorted(self.buses):
            b = self.buses[vid]
            if not self._present(b) or self.t < b.dropout_until:
                continue
            v = b.v
            base = ocv(v.soc)
            imbalance_v = (8.0 + b.drift_mv + self.rng.uniform(-1.0, 1.0)) / 1000.0
            kw = self._last_kw.get(self._cid_of.get(vid, ""), 0.0)
            pack_v = SERIES_CELLS * base
            out.append(self._env("telemetry", vid, {
                "soc": round(v.soc, 4), "pack_v": round(pack_v, 1),
                "pack_a": round(kw * 1000.0 / max(pack_v, 1.0), 1),
                "cell_v_min": round(base - imbalance_v / 2.0, 4),
                "cell_v_max": round(base + imbalance_v / 2.0, 4),
                "temp_c": round(b.temp_c, 2),
                "lat": round(DEPOT_LAT + (hash_idx(vid) % 50) * 1e-5, 6),
                "lon": round(DEPOT_LON + (hash_idx(vid) // 50) * 1e-5, 6),
                "speed_kph": 0.0, "odo_km": b.odo_km}))
        return out

    def _charger_events(self) -> List[dict]:
        out = []
        for c in self.chargers:
            kw = self._last_kw.get(c.id, 0.0)
            state = "fault" if not c.online else ("charging" if kw > 0.5 else "idle")
            out.append(self._env("charger", c.id, {
                "state": state, "power_kw": round(kw, 2), "max_kw": c.max_kw,
                "derate": c.derate}))
        self._chargers_dirty = False
        return out

    def _grid_events(self) -> List[dict]:
        if self._grid_dirty or self._step_n % 10 == 1:
            self._grid_dirty = False
            return [self._env("grid", self.depot_id, {"cap_kw": self.cap_kw})]
        return []

    def _schedule_events(self) -> List[dict]:
        out = []
        for vid in sorted(self.buses):
            b = self.buses[vid]
            if b.schedule_dirty or self._step_n % 30 == 1:    # also re-announce regularly
                b.schedule_dirty = False
                out.append(self._env("schedule", vid, {
                    "departure_ts": b.v.departure_ts, "planned_km": b.planned_km,
                    "capacity_kwh": b.v.capacity_kwh, "soh": b.v.soh,
                    "wh_per_km": b.wh_per_km, "plug_ts": b.v.plug_ts}))
        return out

    # ------------------------------------------------------------------ output
    def keyed_step(self) -> List[Tuple[str, bytes]]:
        """Like step(), as (kafka key, JSON bytes) pairs, optionally with realistic mess.

        The key is the entity id, so one vehicle's events stay in order on one
        partition. Mess (chaos_rate > 0) = exact duplicates, very late copies,
        and truncated JSON, so the input-checker stage has something to prove
        itself on.
        """
        out: List[Tuple[str, bytes]] = []
        for ev in self.step():
            key = ev["entity_id"]
            data = json.dumps(ev, separators=(",", ":")).encode()
            out.append((key, data))
            if self.chaos_rate > 0 and self.rng.random() < self.chaos_rate:
                kind = self.rng.choice(("duplicate", "late", "garbage"))
                if kind == "duplicate":
                    out.append((key, data))
                elif kind == "late":
                    old = dict(ev)
                    old["seq"] = ev["seq"] + 1_000_000          # distinct, so not a duplicate
                    old["id"] = ev["id"] + "-late"
                    old["ts"] = max(0.0, ev["ts"] - 600.0)
                    out.append((key, json.dumps(old, separators=(",", ":")).encode()))
                else:
                    out.append((key, data[: max(1, len(data) // 2)]))
        return out

    def raw_step(self) -> List[bytes]:
        """keyed_step() without the keys."""
        return [data for _, data in self.keyed_step()]


def hash_idx(vid: str) -> int:
    """Small stable number from a vehicle id (Python's hash() is randomised per run)."""
    return sum(ord(c) * (i + 1) for i, c in enumerate(vid)) % 2500
