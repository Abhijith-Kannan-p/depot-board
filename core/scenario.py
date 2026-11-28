"""Deterministic demo scenarios (same seed -> identical fleet, every run).

An overnight electric-bus depot: buses return in the evening with partly-drained
batteries and each must leave at a scheduled time next morning with enough
charge for its route. Chargers and the grid connection cap are limited, which
is what makes the scheduling problem interesting.
"""
from __future__ import annotations

import random
from typing import List, Tuple

from .readiness import required_charge
from .scheduler import Charger, VState

HOUR = 3600.0


def make_depot(seed: int = 7, n_vehicles: int = 40, n_chargers: int = 8,
               cap_kw: float = 420.0, spread: float = 1.0
               ) -> Tuple[List[VState], List[Charger], float, float]:
    """Return (vehicles, chargers, cap_kw, t0). Times are seconds; t0 is 17:00 day 0.

    Buses arrive 17:30-21:30 with 15-35% charge and depart 05:00-07:30 next day.
    `spread` below 1.0 squeezes departures closer together (harder).
    Chargers: mostly 120 kW, the last two 60 kW.
    """
    rng = random.Random(seed)
    t0 = 17 * HOUR
    vehicles: List[VState] = []
    for i in range(n_vehicles):
        cap = rng.choice([150.0, 200.0, 250.0])
        soh = round(rng.uniform(0.88, 1.0), 3)
        arrive = t0 + rng.uniform(0.5, 4.5) * HOUR
        dep_h = 29.0 + rng.uniform(0.0, 2.5) * spread
        trip_km = rng.uniform(110.0, 190.0)
        wh_km = rng.uniform(650.0, 850.0)
        req = required_charge(trip_km, wh_km, 60.0, cap, soh)
        vehicles.append(VState(
            id=f"BUS-{i + 1:02d}", capacity_kwh=cap, soh=soh,
            soc=round(rng.uniform(0.15, 0.35), 3), target_soc=round(req.target_soc, 3),
            plug_ts=arrive, departure_ts=dep_h * HOUR, temp_c=rng.uniform(12.0, 28.0)))
    n_slow = min(2, n_chargers)
    kws = [120.0] * (n_chargers - n_slow) + [60.0] * n_slow
    chargers = [Charger(id=f"CH-{i + 1:02d}", max_kw=kw) for i, kw in enumerate(kws)]
    return vehicles, chargers, cap_kw, t0
