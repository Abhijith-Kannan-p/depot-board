"""Input checker: sits at the front of the pipeline (transform T1).

For every raw message it decides one of three things:
  * ACCEPT   - valid, new, and not too late -> goes on to the next stage
  * DROP     - an exact duplicate (same entity, type, seq) -> silently ignored
  * DEAD     - malformed or too late -> goes to a "dead-letter" topic with a
               reason, so bad data is never lost and never poisons the logic

It also remembers how recently each entity was heard from, so later stages can
widen their uncertainty when a vehicle goes quiet instead of trusting old data.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from typing import Dict, Optional, Tuple

from .schema import Envelope, SchemaError, parse

ACCEPT, DROP, DEAD = "accept", "drop", "dead"


@dataclass(frozen=True)
class Verdict:
    action: str                       # ACCEPT / DROP / DEAD
    envelope: Optional[Envelope] = None
    reason: str = ""

    def dead_letter(self, raw: "bytes | str") -> dict:
        text = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else raw
        return {"reason": self.reason, "raw": text[:2000]}


class Ingestor:
    """Stateful per-process input checker.

    allowed_lateness_s: an event older than (newest seen for that entity and
        type) minus this many seconds is too late to be useful -> dead letter.
        Events slightly out of order inside this window are accepted.
    max_tracked: size cap on the duplicate memory, so memory use stays bounded.
    """

    def __init__(self, allowed_lateness_s: float = 30.0, max_tracked: int = 50_000):
        self.allowed_lateness_s = allowed_lateness_s
        self.max_tracked = max_tracked
        self._seen: "OrderedDict[Tuple[str, str, int], None]" = OrderedDict()
        self._newest_ts: Dict[Tuple[str, str], float] = {}
        self.last_heard: Dict[str, float] = {}   # entity_id -> newest event ts

    def process(self, raw: "bytes | str") -> Verdict:
        try:
            env = parse(raw)
        except SchemaError as e:
            return Verdict(DEAD, None, f"invalid: {e}")

        key = (env.entity_id, env.type, env.seq)
        if key in self._seen:
            self._seen.move_to_end(key)
            return Verdict(DROP, env, "duplicate")

        ts_key = (env.entity_id, env.type)
        newest = self._newest_ts.get(ts_key)
        if newest is not None and env.ts < newest - self.allowed_lateness_s:
            return Verdict(DEAD, env, f"too late: {newest - env.ts:.1f}s behind newest")

        self._seen[key] = None
        if len(self._seen) > self.max_tracked:
            self._seen.popitem(last=False)          # forget the oldest
        if newest is None or env.ts > newest:
            self._newest_ts[ts_key] = env.ts
        if env.ts > self.last_heard.get(env.entity_id, -1.0):
            self.last_heard[env.entity_id] = env.ts
        return Verdict(ACCEPT, env, "")

    def age_s(self, entity_id: str, now: float) -> float:
        """Seconds since we last heard from this entity (inf if never)."""
        t = self.last_heard.get(entity_id)
        return float("inf") if t is None else max(0.0, now - t)
