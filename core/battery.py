"""Battery physics, simplified but realistic enough to behave like the real thing.

Three ideas:
  1. Charging is not linear. A pack takes full power until ~80% charged, then the
     charger must slow down ("taper") to protect the cells. Cold or hot packs
     also accept less power.
  2. Driving energy depends on speed, load and temperature.
  3. Open-circuit voltage (OCV) is the voltage of a resting cell at a given
     charge level; we use it to sanity-check reported charge levels.
"""
from __future__ import annotations

import math

CHARGE_EFFICIENCY = 0.94        # ~6% of grid energy is lost as heat
TAPER_START_SOC = 0.80          # above this the pack asks for less power
TAPER_FLOOR = 0.05              # at 100% it accepts only 5% of full rate

# (state of charge, cell voltage) for a typical NMC cell, resting
_OCV_POINTS = [(0.0, 3.00), (0.1, 3.45), (0.2, 3.55), (0.5, 3.70),
               (0.8, 3.95), (0.9, 4.05), (1.0, 4.20)]


def ocv(soc: float) -> float:
    """Resting cell voltage for a state of charge in [0, 1]."""
    soc = min(1.0, max(0.0, soc))
    for (s0, v0), (s1, v1) in zip(_OCV_POINTS, _OCV_POINTS[1:]):
        if soc <= s1:
            return v0 + (v1 - v0) * (soc - s0) / (s1 - s0)
    return _OCV_POINTS[-1][1]


def soc_from_ocv(volts: float) -> float:
    """Inverse of ocv(): estimate charge level from a resting cell voltage."""
    if volts <= _OCV_POINTS[0][1]:
        return 0.0
    if volts >= _OCV_POINTS[-1][1]:
        return 1.0
    for (s0, v0), (s1, v1) in zip(_OCV_POINTS, _OCV_POINTS[1:]):
        if volts <= v1:
            return s0 + (s1 - s0) * (volts - v0) / (v1 - v0)
    return 1.0


def _temp_factor(temp_c: float) -> float:
    """How much charging power a pack accepts at this temperature (0..1)."""
    if temp_c < 0:
        return 0.2
    if temp_c < 10:
        return 0.2 + 0.8 * (temp_c / 10.0)
    if temp_c <= 40:
        return 1.0
    if temp_c < 50:
        return 1.0 - 0.7 * ((temp_c - 40.0) / 10.0)
    return 0.0


def accept_kw(soc: float, capacity_kwh: float, soh: float = 1.0,
              temp_c: float = 25.0, max_c_rate: float = 1.0) -> float:
    """Maximum power (kW) this pack will accept right now.

    soh ("state of health", 1.0 = new) shrinks usable capacity as the pack ages.
    max_c_rate: 1.0 means the pack can take its own capacity in kW (80 kWh pack
    -> 80 kW) at the flat part of the curve.
    """
    if soc >= 1.0:
        return 0.0
    base = max_c_rate * capacity_kwh * soh
    if soc <= TAPER_START_SOC:
        taper = 1.0
    else:
        frac = (soc - TAPER_START_SOC) / (1.0 - TAPER_START_SOC)
        taper = max(TAPER_FLOOR, 1.0 - frac * (1.0 - TAPER_FLOOR))
    return base * taper * _temp_factor(temp_c)


def charge_step(soc: float, kw: float, dt_s: float, capacity_kwh: float,
                soh: float = 1.0) -> float:
    """New charge level after charging at `kw` (grid side) for `dt_s` seconds."""
    if kw <= 0 or dt_s <= 0:
        return soc
    delta = kw * CHARGE_EFFICIENCY * (dt_s / 3600.0) / (capacity_kwh * soh)
    return min(1.0, soc + delta)


def time_to_soc(soc0: float, soc1: float, charger_kw: float, capacity_kwh: float,
                soh: float = 1.0, temp_c: float = 25.0, dt_s: float = 60.0,
                max_c_rate: float = 1.0, give_up_s: float = 48 * 3600.0) -> float:
    """Seconds to go from soc0 to soc1 on a charger of `charger_kw`.

    Steps forward in small time slices, re-checking the taper each time.
    Returns math.inf if charging can never get there (e.g. frozen pack).
    """
    if soc1 <= soc0:
        return 0.0
    soc, t = soc0, 0.0
    while soc < soc1 - 1e-9:
        kw = min(charger_kw, accept_kw(soc, capacity_kwh, soh, temp_c, max_c_rate))
        if kw <= 1e-9:
            return math.inf
        # step no longer than needed to reach soc1 at this power
        need_s = (soc1 - soc) * capacity_kwh * soh * 3600.0 / (kw * CHARGE_EFFICIENCY)
        step = min(dt_s, need_s)
        soc = charge_step(soc, kw, step, capacity_kwh, soh)
        t += step
        if t > give_up_s:
            return math.inf
    return t


def consumption_wh_per_km(speed_kph: float, temp_c: float = 20.0,
                          load_frac: float = 0.5) -> float:
    """Driving energy use in Wh per km for a light electric van.

    Faster = more air drag (grows with speed squared). Heavier load = more.
    Cold weather (heater + thicker battery chemistry) and very hot weather
    (air conditioning) both raise consumption.
    """
    base = 105.0 + 0.012 * speed_kph ** 2
    load = 1.0 + 0.25 * min(1.0, max(0.0, load_frac))
    temp = 1.0 + 0.015 * max(0.0, 15.0 - temp_c) + 0.01 * max(0.0, temp_c - 28.0)
    return base * load * temp
