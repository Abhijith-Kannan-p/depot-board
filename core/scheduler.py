"""The decision engine: who charges where, and at what power, under a depot power cap.

Problem: a depot has more vehicles than chargers, and a limited total power
draw (the "cap", set by the grid connection). Every vehicle must reach its
target charge before its departure time. Which vehicle should plug in where?

Two policies are provided so they can be compared on identical conditions:

  FifoPolicy   - the naive baseline: first come, first served, full power.
  SlackPolicy  - deadline-aware. "Slack" = time left before departure minus the
                 time still needed to charge. Least slack is most urgent.
                 It (1) hands the most urgent vehicles the chargers, (2) first
                 gives every vehicle just the power it needs to make its
                 deadline ("just-in-time" rate), so the cap is shared widely,
                 then (3) spends any leftover power to charge faster, which
                 builds a safety buffer.

`simulate()` replays a policy forward in time, so we can measure missed
departures, peak power and swaps for any scenario, and so the headroom module
can ask "what if the cap dropped?".
"""
from __future__ import annotations

import math
from dataclasses import dataclass, replace
from typing import Callable, Dict, List, Optional, Set, Tuple, Union

from .battery import CHARGE_EFFICIENCY, accept_kw, charge_step, time_to_soc

JIT_SAFETY = 1.10          # run 10% faster than the bare minimum needed
SWAP_MARGIN_S = 900.0      # only bump a charging vehicle for one this close to missing
BUFFER_S = 3600.0          # plan as if every departure were this much earlier


@dataclass(frozen=True)
class VState:
    id: str
    capacity_kwh: float
    soh: float
    soc: float
    target_soc: float
    plug_ts: float            # when it arrives and can start charging
    departure_ts: float
    temp_c: float = 25.0
    max_c_rate: float = 1.0

    def grid_kwh_needed(self) -> float:
        return max(0.0, self.target_soc - self.soc) * self.capacity_kwh * self.soh / CHARGE_EFFICIENCY

    def accept(self) -> float:
        return accept_kw(self.soc, self.capacity_kwh, self.soh, self.temp_c, self.max_c_rate)

    def seconds_to_target(self, charger_kw: float, dt_s: float = 120.0) -> float:
        return time_to_soc(self.soc, self.target_soc, charger_kw, self.capacity_kwh,
                           self.soh, self.temp_c, dt_s, self.max_c_rate)


@dataclass(frozen=True)
class Charger:
    id: str
    max_kw: float
    derate: float = 1.0       # 1.0 healthy, 0.5 = running at half power (fault)
    online: bool = True

    @property
    def eff_kw(self) -> float:
        return self.max_kw * self.derate if self.online else 0.0


@dataclass
class Plan:
    assign: Dict[str, Tuple[str, float]]     # vehicle id -> (charger id, kW)
    reasons: Dict[str, str]                  # vehicle id -> reason code (the decision log)
    slack_s: Dict[str, float]                # vehicle id -> seconds of slack


@dataclass
class SimResult:
    missed: List[str]
    final_soc: Dict[str, float]
    peak_kw: float
    energy_kwh: float
    swaps: int


CapSpec = Union[float, Callable[[float], float]]


def _cap_at(cap: CapSpec, t: float) -> float:
    return cap(t) if callable(cap) else cap


def _online_sorted(chargers: List[Charger]) -> List[Charger]:
    on = [c for c in chargers if c.online and c.eff_kw > 0]
    on.sort(key=lambda c: (-c.eff_kw, c.id))
    return on


class FifoPolicy:
    """Baseline: earliest arrival gets a charger and keeps it until full."""
    name = "fifo"

    def allocate(self, t: float, vehicles: List[VState], chargers: List[Charger],
                 cap_kw: float, prev: Dict[str, str], blocked: Set[str]) -> Plan:
        by_id = {v.id: v for v in vehicles}
        on = _online_sorted(chargers)
        cmap = {c.id: c for c in on}
        assign_c: Dict[str, str] = {vid: cid for vid, cid in prev.items()
                                    if vid in by_id and cid in cmap}
        used = set(assign_c.values())
        free = [c for c in sorted(on, key=lambda c: c.id) if c.id not in used]
        reasons: Dict[str, str] = {}
        for v in sorted((v for v in vehicles if v.id not in assign_c),
                        key=lambda v: (v.plug_ts, v.id)):
            if not free:
                reasons[v.id] = "WAITING_NO_CHARGER"
                continue
            assign_c[v.id] = free.pop(0).id
        order = sorted(assign_c, key=lambda vid: (by_id[vid].plug_ts, vid))
        cap_left = cap_kw
        assign: Dict[str, Tuple[str, float]] = {}
        for vid in order:
            v, c = by_id[vid], cmap[assign_c[vid]]
            want = 0.0 if vid in blocked else min(c.eff_kw, v.accept())
            kw = min(want, cap_left)
            cap_left -= kw
            assign[vid] = (c.id, kw)
            reasons[vid] = "FULL_POWER" if kw >= want - 1e-9 else "CAP_LIMITED"
        return Plan(assign, reasons, {})


class SlackPolicy:
    """Deadline-aware scheduler (see module docstring)."""
    name = "slack"

    def __init__(self, swap_margin_s: float = SWAP_MARGIN_S, jit_safety: float = JIT_SAFETY,
                 buffer_s: float = BUFFER_S):
        self.swap_margin_s = swap_margin_s
        self.jit_safety = jit_safety
        self.buffer_s = buffer_s       # safety buffer against surprises (see docstring)

    def allocate(self, t: float, vehicles: List[VState], chargers: List[Charger],
                 cap_kw: float, prev: Dict[str, str], blocked: Set[str]) -> Plan:
        by_id = {v.id: v for v in vehicles}
        on = _online_sorted(chargers)
        cmap = {c.id: c for c in on}
        best_kw = on[0].eff_kw if on else 0.0

        # 1. slack for every waiting/charging vehicle.
        #    slack     = real spare time (used to decide if a vehicle is saveable)
        #    buf_slack = spare time if departure were `buffer_s` earlier (used for
        #                ordering, so we start early and keep a cushion)
        slack: Dict[str, float] = {}
        buf_slack: Dict[str, float] = {}
        for v in vehicles:
            need = v.seconds_to_target(best_kw) if best_kw > 0 else math.inf
            if math.isfinite(need):
                slack[v.id] = (v.departure_ts - t) - need
                buf_slack[v.id] = slack[v.id] - self.buffer_s
            else:
                slack[v.id] = buf_slack[v.id] = -math.inf

        def prio(v: VState):
            # saveable vehicles first (least buffered slack first), hopeless last
            if slack[v.id] >= 0:
                return (0, buf_slack[v.id], v.departure_ts, v.id)
            return (1, 0.0, v.departure_ts, v.id)

        order = sorted(vehicles, key=prio)
        rank = {v.id: i for i, v in enumerate(order)}
        reasons: Dict[str, str] = {}

        # 2. choose who gets a charger (sticky: don't shuffle without good cause)
        assign_c: Dict[str, str] = {vid: cid for vid, cid in prev.items()
                                    if vid in by_id and cid in cmap}
        used = set(assign_c.values())
        free = [c for c in on if c.id not in used]          # best chargers first
        waiting = [v for v in order if v.id not in assign_c]
        still_waiting: List[VState] = []
        for v in waiting:
            if free:
                assign_c[v.id] = free.pop(0).id
            else:
                still_waiting.append(v)
        incumbents = [vid for vid in assign_c if vid in prev and prev[vid] == assign_c[vid]]
        for w in still_waiting:
            s = slack[w.id]
            if not (0.0 <= s < self.swap_margin_s):
                reasons[w.id] = "WAITING_NO_CHARGER"
                continue
            cands = [vid for vid in incumbents if vid in assign_c]
            if not cands:
                reasons[w.id] = "WAITING_NO_CHARGER"
                continue
            cand = max(cands, key=lambda vid: slack[vid])
            if slack[cand] > self.swap_margin_s and slack[cand] - s > self.swap_margin_s:
                assign_c[w.id] = assign_c.pop(cand)
                reasons[cand] = "BUMPED_FOR_URGENT"
            else:
                reasons[w.id] = "WAITING_NO_CHARGER"

        # 3. power: just-in-time rate first, then spend the leftovers
        assigned = sorted(assign_c, key=lambda vid: rank[vid])
        want_max: Dict[str, float] = {}
        jit: Dict[str, float] = {}
        for vid in assigned:
            v, c = by_id[vid], cmap[assign_c[vid]]
            mx = min(c.eff_kw, v.accept())
            if vid in blocked:
                want_max[vid], jit[vid] = 0.0, 0.0
                continue
            left = max(v.departure_ts - t - self.buffer_s, 1.0)
            t_ref = v.seconds_to_target(c.eff_kw)
            if not math.isfinite(t_ref):
                j = mx
            else:
                j = c.eff_kw * (t_ref / left) * self.jit_safety
            want_max[vid], jit[vid] = mx, min(mx, j)
        kw = {vid: 0.0 for vid in assigned}
        cap_left = cap_kw
        for vid in assigned:
            g = min(jit[vid], cap_left)
            kw[vid] += g
            cap_left -= g
        for vid in assigned:
            g = min(want_max[vid] - kw[vid], cap_left)
            if g > 0:
                kw[vid] += g
                cap_left -= g
        assign: Dict[str, Tuple[str, float]] = {}
        for vid in assigned:
            assign[vid] = (assign_c[vid], kw[vid])
            if vid in blocked:
                reasons[vid] = "PLUGGING_IN"
            elif kw[vid] >= want_max[vid] - 1e-9:
                reasons[vid] = "FULL_POWER_SPARE_CAP" if slack[vid] >= 0 else "FULL_POWER_LATE"
            elif kw[vid] < jit[vid] - 1e-9:
                reasons[vid] = "CAP_LIMITED"
            else:
                reasons[vid] = "JIT_RATE"
        return Plan(assign, reasons, slack)


Event = Tuple[float, Callable[[List[VState], List[Charger]], Tuple[List[VState], List[Charger]]]]


def simulate(vehicles: List[VState], chargers: List[Charger], cap_kw: CapSpec,
             policy, t0: float, dt: float = 60.0, swap_s: float = 180.0,
             t_end: Optional[float] = None,
             events: Optional[List[Event]] = None) -> SimResult:
    """Replay `policy` forward from t0 and report how it did.

    Moving a vehicle onto a charger costs `swap_s` seconds of no charging
    (parking, cabling). Both policies pay this equally.

    `events` are surprises the policy only learns about when they happen: a
    list of (time, function). At that time the function receives the current
    (vehicles, chargers) and returns changed copies, e.g. a charger fault or a
    vehicle's departure pulled forward. Charge levels already reached are kept.
    """
    soc = {v.id: v.soc for v in vehicles}
    end = t_end if t_end is not None else max((v.departure_ts for v in vehicles), default=t0)
    pending = sorted(events or [], key=lambda e: e[0])
    prev: Dict[str, str] = {}
    blocked_until: Dict[str, float] = {}
    peak = energy = 0.0
    swaps = 0
    t = t0
    while t < end:
        while pending and pending[0][0] <= t:
            vehicles, chargers = pending.pop(0)[1](vehicles, chargers)
        eligible = [replace(v, soc=soc[v.id]) for v in vehicles
                    if v.plug_ts <= t < v.departure_ts and soc[v.id] < v.target_soc - 1e-6]
        prev = {vid: cid for vid, cid in prev.items() if any(e.id == vid for e in eligible)}
        blocked = {vid for vid, u in blocked_until.items() if t < u}
        plan = policy.allocate(t, eligible, chargers, _cap_at(cap_kw, t), prev, blocked)
        total = 0.0
        by_id = {e.id: e for e in eligible}
        for vid, (cid, kw) in plan.assign.items():
            if prev.get(vid) != cid:
                blocked_until[vid] = t + swap_s
                swaps += 1
                kw = 0.0
            elif vid in blocked:
                kw = 0.0
            v = by_id[vid]
            step = min(dt, v.departure_ts - t)
            soc[vid] = charge_step(soc[vid], kw, step, v.capacity_kwh, v.soh)
            total += kw
            energy += kw * step / 3600.0
        peak = max(peak, total)
        prev = {vid: cid for vid, (cid, _) in plan.assign.items()}
        t += dt
    missed = [v.id for v in vehicles if soc[v.id] < v.target_soc - 0.005]
    return SimResult(missed, soc, peak, energy, swaps)
