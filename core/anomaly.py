"""Early-warning detectors for battery trouble. Advisory only, not a safety system.

Two signals, each watched two ways:
  * Cell imbalance: the voltage gap between the strongest and weakest cell
    (millivolts). A growing gap often means a weak cell.
  * Temperature: both the level and how fast it is climbing (deg C per minute).

"CUSUM" (cumulative sum) is a classic drift detector. It adds up small, steady
upward deviations from a normal baseline. A slow creep that never crosses a
fixed threshold still piles up and trips the alarm early.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional

OK, WARN, CRIT = "ok", "warn", "crit"
_RANK = {OK: 0, WARN: 1, CRIT: 2}


@dataclass(frozen=True)
class Alert:
    kind: str          # "cell_imbalance" or "thermal"
    level: str         # WARN or CRIT, or OK when an alert clears
    value: float
    message: str


class CellImbalanceDetector:
    """Watches (max cell voltage - min cell voltage) in millivolts."""

    def __init__(self, warn_mv: float = 40.0, crit_mv: float = 80.0,
                 noise_floor_mv: float = 2.0, cusum_k: float = 0.5,
                 cusum_h: float = 6.0, baseline_alpha: float = 0.02,
                 warmup: int = 10):
        self.warn_mv, self.crit_mv = warn_mv, crit_mv
        self.sigma = noise_floor_mv
        self.k, self.h = cusum_k * noise_floor_mv, cusum_h * noise_floor_mv
        self.alpha = baseline_alpha
        self.warmup = warmup
        self.baseline: Optional[float] = None
        self.cusum = 0.0
        self.n = 0
        self.calm = 0                  # consecutive normal-looking readings
        self.calm_reset = 5            # this many in a row clears the drift sum
        self.level = OK

    def update(self, cell_v_min: float, cell_v_max: float) -> Optional[Alert]:
        mv = (cell_v_max - cell_v_min) * 1000.0
        self.n += 1
        if self.baseline is None:
            self.baseline = mv
        # only learn the baseline while things look normal, otherwise a slow
        # drift would be absorbed into "normal" and never detected
        if self.cusum < self.h / 2:
            self.baseline += self.alpha * (mv - self.baseline) if self.n > 1 else 0.0
        self.cusum = max(0.0, self.cusum + (mv - self.baseline) - self.k)
        # a run of readings back near normal means the episode is over: clear the
        # running sum instead of letting it bleed off slowly (which would leave a
        # stale warning on screen long after the pack recovered)
        if mv <= self.baseline + 2.0 * self.sigma and mv < self.warn_mv * 0.8:
            self.calm += 1
            if self.calm >= self.calm_reset:
                self.cusum = 0.0
        else:
            self.calm = 0

        new = OK
        if mv >= self.crit_mv:
            new = CRIT
        elif mv >= self.warn_mv or (self.n > self.warmup and self.cusum >= self.h):
            new = WARN
        return self._transition(new, mv)

    def _transition(self, new: str, mv: float) -> Optional[Alert]:
        old, self.level = self.level, new
        if new == old:
            return None
        if new == OK:
            return Alert("cell_imbalance", OK, mv, f"cell imbalance back to normal ({mv:.0f} mV)")
        word = "drifting up" if mv < self.warn_mv else "high"
        return Alert("cell_imbalance", new, mv, f"cell imbalance {word}: {mv:.0f} mV")


class ThermalDetector:
    """Watches pack temperature and its rate of rise (deg C per minute)."""

    def __init__(self, warn_c: float = 45.0, crit_c: float = 55.0,
                 warn_rate: float = 1.0, crit_rate: float = 3.0,
                 min_dt_s: float = 5.0):
        self.warn_c, self.crit_c = warn_c, crit_c
        self.warn_rate, self.crit_rate = warn_rate, crit_rate
        self.min_dt_s = min_dt_s
        self._last_ts: Optional[float] = None
        self._last_temp: Optional[float] = None
        self.rate_c_per_min = 0.0
        self.level = OK

    def update(self, ts: float, temp_c: float) -> Optional[Alert]:
        if self._last_ts is not None and ts - self._last_ts >= self.min_dt_s:
            inst = (temp_c - self._last_temp) / ((ts - self._last_ts) / 60.0)
            self.rate_c_per_min = 0.5 * self.rate_c_per_min + 0.5 * inst   # smooth
            self._last_ts, self._last_temp = ts, temp_c
        elif self._last_ts is None:
            self._last_ts, self._last_temp = ts, temp_c

        new = OK
        if temp_c >= self.crit_c or self.rate_c_per_min >= self.crit_rate:
            new = CRIT
        elif temp_c >= self.warn_c or self.rate_c_per_min >= self.warn_rate:
            new = WARN
        old, self.level = self.level, new
        if new == old:
            return None
        if new == OK:
            return Alert("thermal", OK, temp_c, f"temperature back to normal ({temp_c:.1f} C)")
        return Alert("thermal", new, temp_c,
                     f"temperature {temp_c:.1f} C, rising {self.rate_c_per_min:.1f} C/min")


class VehicleHealthMonitor:
    """One per vehicle. Feed it telemetry; it returns only *changes* in alert level."""

    def __init__(self):
        self.imbalance = CellImbalanceDetector()
        self.thermal = ThermalDetector()

    @property
    def worst_level(self) -> str:
        a, b = self.imbalance.level, self.thermal.level
        return a if _RANK[a] >= _RANK[b] else b

    def update(self, ts: float, cell_v_min: float, cell_v_max: float,
               temp_c: float) -> List[Alert]:
        out = []
        for a in (self.imbalance.update(cell_v_min, cell_v_max),
                  self.thermal.update(ts, temp_c)):
            if a is not None:
                out.append(a)
        return out
