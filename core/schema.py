"""The message format ("envelope") every event uses, plus strict validation.

Every event on the single input topic looks like this:

    {"v": 1, "type": "telemetry", "id": "evt-123", "ts": 1700000000.0,
     "depot_id": "D1", "entity_id": "VAN-07", "seq": 42, "payload": {...}}

`type` says what kind of event it is; `payload` holds the details. Putting all
event kinds in one envelope lets one Condense transform read a single topic.
"""
from __future__ import annotations

import json
import math
from dataclasses import dataclass
from typing import Any, Dict

SCHEMA_VERSION = 1
EVENT_TYPES = ("telemetry", "charger", "schedule", "grid", "control")
CHARGER_STATES = ("idle", "charging", "fault", "offline")


class SchemaError(ValueError):
    """Raised when an event is malformed. The message says exactly why."""


@dataclass(frozen=True)
class Envelope:
    v: int
    type: str
    id: str
    ts: float          # event time: when it happened (seconds, epoch-like)
    depot_id: str
    entity_id: str     # vehicle id, charger id, or depot id for grid/control
    seq: int           # per-entity counter, used to drop duplicates
    payload: Dict[str, Any]

    def to_json(self) -> str:
        return json.dumps(
            {"v": self.v, "type": self.type, "id": self.id, "ts": self.ts,
             "depot_id": self.depot_id, "entity_id": self.entity_id,
             "seq": self.seq, "payload": self.payload},
            separators=(",", ":"), sort_keys=True)

    def kafka_key(self) -> str:
        """Key used when writing to Kafka. Same key -> same partition -> order kept."""
        return self.entity_id


def _is_num(x: Any) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def _need_num(p: Dict[str, Any], key: str, lo: float, hi: float) -> float:
    if key not in p:
        raise SchemaError(f"payload missing '{key}'")
    x = p[key]
    if not _is_num(x):
        raise SchemaError(f"payload '{key}' must be a finite number, got {x!r}")
    if not (lo <= x <= hi):
        raise SchemaError(f"payload '{key}'={x} outside [{lo}, {hi}]")
    return float(x)


def _validate_payload(kind: str, p: Dict[str, Any]) -> None:
    if kind == "telemetry":
        _need_num(p, "soc", 0.0, 1.0)
        _need_num(p, "pack_v", 0.0, 1500.0)
        _need_num(p, "pack_a", -1500.0, 1500.0)
        vmin = _need_num(p, "cell_v_min", 2.0, 4.5)
        vmax = _need_num(p, "cell_v_max", 2.0, 4.5)
        if vmin > vmax:
            raise SchemaError("cell_v_min is greater than cell_v_max")
        _need_num(p, "temp_c", -40.0, 120.0)
        _need_num(p, "lat", -90.0, 90.0)
        _need_num(p, "lon", -180.0, 180.0)
        _need_num(p, "speed_kph", 0.0, 200.0)
        _need_num(p, "odo_km", 0.0, 2_000_000.0)
    elif kind == "charger":
        if p.get("state") not in CHARGER_STATES:
            raise SchemaError(f"charger state must be one of {CHARGER_STATES}")
        _need_num(p, "power_kw", 0.0, 1000.0)
        _need_num(p, "max_kw", 0.0, 1000.0)
        if "derate" in p:                      # optional: 1.0 healthy, 0.5 half power
            _need_num(p, "derate", 0.0, 1.0)
    elif kind == "schedule":
        _need_num(p, "departure_ts", 0.0, 1e12)
        _need_num(p, "planned_km", 0.0, 2000.0)
        # optional vehicle facts the decision stage needs; checked only if present
        for key, lo, hi in (("capacity_kwh", 10.0, 1000.0), ("soh", 0.3, 1.0),
                            ("wh_per_km", 50.0, 3000.0), ("plug_ts", 0.0, 1e12)):
            if key in p:
                _need_num(p, key, lo, hi)
    elif kind == "grid":
        _need_num(p, "cap_kw", 0.0, 1e6)
    elif kind == "control":
        if not isinstance(p.get("command"), str) or not p["command"]:
            raise SchemaError("control payload needs a non-empty 'command'")


def validate(obj: Any) -> Envelope:
    """Turn a decoded JSON object into an Envelope, or raise SchemaError."""
    if not isinstance(obj, dict):
        raise SchemaError("event must be a JSON object")
    if obj.get("v") != SCHEMA_VERSION:
        raise SchemaError(f"unsupported schema version {obj.get('v')!r}")
    kind = obj.get("type")
    if kind not in EVENT_TYPES:
        raise SchemaError(f"unknown event type {kind!r}")
    for key in ("id", "depot_id", "entity_id"):
        if not isinstance(obj.get(key), str) or not obj[key]:
            raise SchemaError(f"'{key}' must be a non-empty string")
    ts = obj.get("ts")
    if not _is_num(ts) or ts < 0:
        raise SchemaError("'ts' must be a non-negative finite number")
    seq = obj.get("seq")
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
        raise SchemaError("'seq' must be a non-negative integer")
    payload = obj.get("payload")
    if not isinstance(payload, dict):
        raise SchemaError("'payload' must be an object")
    _validate_payload(kind, payload)
    return Envelope(v=SCHEMA_VERSION, type=kind, id=obj["id"], ts=float(ts),
                    depot_id=obj["depot_id"], entity_id=obj["entity_id"],
                    seq=seq, payload=payload)


def parse(raw: "bytes | str") -> Envelope:
    """Decode raw bytes/str from Kafka into a validated Envelope."""
    try:
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw
        obj = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise SchemaError(f"not valid JSON: {e}") from e
    return validate(obj)
