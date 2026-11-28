"""Resilience headroom: "how much can go wrong before a departure is missed?"

Instead of only reporting today's plan, we stress it. We replay the schedule
under worse and worse conditions and find the breaking point:

  * cap_loss_pct   - the biggest drop in the depot's power cap (in percent) the
                     plan can absorb with zero missed departures.
  * chargers_loss  - how many chargers can fail (worst case: the fastest ones
                     first) with zero missed departures.

A depot at 5% headroom is one bad grid event from trouble; one at 40% is safe.
That single number is easy for an operator to act on.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, List

from .scheduler import Charger, SlackPolicy, VState, simulate


@dataclass(frozen=True)
class Headroom:
    base_missed: int
    cap_loss_pct: float
    chargers_loss: int
    already_failing: bool


def _missed(vehicles: List[VState], chargers: List[Charger], cap_kw: float,
            policy_factory: Callable[[], object], t0: float, dt: float) -> int:
    return len(simulate(vehicles, chargers, cap_kw, policy_factory(), t0, dt=dt).missed)


def resilience_headroom(vehicles: List[VState], chargers: List[Charger],
                        cap_kw: float, t0: float,
                        policy_factory: Callable[[], object] = SlackPolicy,
                        dt: float = 300.0, tol: float = 0.01) -> Headroom:
    base = _missed(vehicles, chargers, cap_kw, policy_factory, t0, dt)
    if base > 0:
        return Headroom(base, 0.0, 0, True)

    lo, hi = 0.0, 1.0                       # fraction of the cap we can lose
    if _missed(vehicles, chargers, 0.0, policy_factory, t0, dt) == 0:
        lo = 1.0                            # needs no grid power at all
    else:
        while hi - lo > tol:
            mid = (lo + hi) / 2.0
            if _missed(vehicles, chargers, cap_kw * (1.0 - mid), policy_factory, t0, dt) == 0:
                lo = mid
            else:
                hi = mid

    online = sorted((c for c in chargers if c.online), key=lambda c: (-c.eff_kw, c.id))
    lost = 0
    for k in range(1, len(online) + 1):
        dead = {c.id for c in online[:k]}
        remaining = [Charger(c.id, c.max_kw, c.derate, c.online and c.id not in dead)
                     for c in chargers]
        if _missed(vehicles, remaining, cap_kw, policy_factory, t0, dt) == 0:
            lost = k
        else:
            break
    return Headroom(0, round(lo * 100.0, 1), lost, False)
