"""Readiness: "will this vehicle be able to do tomorrow's trip?"

We turn a planned trip into a *required charge level* with a safety margin, and
we estimate the chance a vehicle runs short ("stranding probability").

Uncertainty is explicit. Real consumption varies, so we keep a running average
and a spread (standard deviation). If a vehicle has stopped sending data we
widen the spread instead of pretending the old numbers are still good.
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Optional

Z_95 = 1.645     # one-sided 95% confidence multiplier


@dataclass(frozen=True)
class RequiredCharge:
    target_soc: float        # charge level to reach before departure (<= 1.0)
    trip_kwh: float          # energy the trip is expected to need (with margin)
    infeasible: bool         # True if even a full pack cannot cover the trip


class ConsumptionEstimator:
    """Learns a vehicle's real Wh/km from completed driving segments."""

    def __init__(self, prior_wh_per_km: float = 150.0, prior_sigma: float = 25.0,
                 alpha: float = 0.15, min_km: float = 0.5):
        self.mean = prior_wh_per_km
        self.sigma = prior_sigma
        self.alpha = alpha
        self.min_km = min_km
        self.samples = 0

    def update(self, delta_km: float, delta_kwh: float) -> None:
        """Feed one driving segment (distance driven, battery energy used)."""
        if delta_km < self.min_km or delta_kwh <= 0:
            return                              # too short/noisy to learn from
        sample = delta_kwh * 1000.0 / delta_km
        diff = sample - self.mean
        self.mean += self.alpha * diff
        # exponentially-weighted variance
        var = (1 - self.alpha) * (self.sigma ** 2 + self.alpha * diff * diff)
        self.sigma = max(5.0, math.sqrt(var))
        self.samples += 1


def staleness_multiplier(age_s: float, fresh_s: float = 5.0,
                         grow_per_min: float = 1.0, cap: float = 3.0) -> float:
    """Spread multiplier: 1.0 while data is fresh, rising to `cap` as it goes quiet."""
    if age_s <= fresh_s:
        return 1.0
    return min(cap, 1.0 + grow_per_min * (age_s - fresh_s) / 60.0)


def required_charge(trip_km: float, wh_per_km: float, sigma: float,
                    capacity_kwh: float, soh: float = 1.0,
                    reserve_soc: float = 0.10, z: float = Z_95,
                    stale_mult: float = 1.0) -> RequiredCharge:
    """Charge level needed to finish the trip and still keep a reserve."""
    trip_kwh = trip_km * (wh_per_km + z * sigma * stale_mult) / 1000.0
    usable = capacity_kwh * soh
    need = reserve_soc + trip_kwh / usable
    return RequiredCharge(target_soc=min(1.0, need), trip_kwh=trip_kwh,
                          infeasible=need > 1.0)


def _norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def stranding_probability(soc: float, trip_km: float, wh_per_km: float,
                          sigma: float, capacity_kwh: float, soh: float = 1.0,
                          reserve_soc: float = 0.10,
                          stale_mult: float = 1.0) -> float:
    """Chance (0..1) the trip needs more energy than the vehicle has above reserve."""
    available = max(0.0, soc - reserve_soc) * capacity_kwh * soh
    mean_need = trip_km * wh_per_km / 1000.0
    std_need = max(1e-9, trip_km * sigma * stale_mult / 1000.0)
    return 1.0 - _norm_cdf((available - mean_need) / std_need)
