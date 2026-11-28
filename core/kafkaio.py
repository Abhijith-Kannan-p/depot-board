"""Shared Kafka plumbing for the Condense apps: settings from ENVs, a reader, a writer.

The confluent-kafka library is imported only when a reader/writer is created,
so everything else can be tested without Kafka. The password is only ever
placed into the client settings, never logged.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Callable, Dict, List, Mapping, Optional

log = logging.getLogger("kafkaio")

PROTOCOLS = ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")


@dataclass(frozen=True)
class Conn:
    bootstrap_servers: str
    security_protocol: str = "PLAINTEXT"
    sasl_mechanism: str = ""
    sasl_username: str = ""
    sasl_password: str = ""

    def conf(self, client_id: str) -> Dict[str, object]:
        conf: Dict[str, object] = {"bootstrap.servers": self.bootstrap_servers,
                                   "security.protocol": self.security_protocol,
                                   "client.id": client_id}
        if self.security_protocol.startswith("SASL"):
            conf.update({"sasl.mechanism": self.sasl_mechanism,
                         "sasl.username": self.sasl_username,
                         "sasl.password": self.sasl_password})
        return conf


def conn_from_env(env: Mapping[str, str], problems: List[str]) -> Conn:
    """Read the connection ENVs; append every problem found to `problems`."""
    def get(name: str, default: str = "") -> str:
        return env.get(name, default).strip()

    bootstrap = get("BOOTSTRAP_SERVERS")
    if not bootstrap:
        problems.append("BOOTSTRAP_SERVERS is required")
    proto = get("SECURITY_PROTOCOL", "PLAINTEXT").upper()
    if proto not in PROTOCOLS:
        problems.append(f"SECURITY_PROTOCOL={proto!r} not one of {'/'.join(PROTOCOLS)}")
    mech, user, pw = get("SASL_MECHANISM"), get("SASL_USERNAME"), get("SASL_PASSWORD")
    if proto.startswith("SASL") and not (mech and user and pw):
        problems.append("SASL_MECHANISM, SASL_USERNAME and SASL_PASSWORD are required with a SASL protocol")
    return Conn(bootstrap, proto, mech, user, pw)


class KafkaSource:
    """Reads one topic (or a list of topics). poll() returns the next message value, or None."""

    def __init__(self, conn: Conn, topic: "str | List[str]", group_id: str,
                 offset_reset: str = "earliest", client_id: str = "bsafe"):
        from confluent_kafka import Consumer
        conf = conn.conf(client_id)
        conf.update({"group.id": group_id, "auto.offset.reset": offset_reset,
                     "enable.auto.commit": True, "auto.commit.interval.ms": 3000})
        self._c = Consumer(conf)
        self._c.subscribe([topic] if isinstance(topic, str) else list(topic))

    def poll(self, timeout: float) -> Optional[bytes]:
        got = self.poll_with_topic(timeout)
        return None if got is None else got[1]

    def poll_with_topic(self, timeout: float):
        """Like poll(), but returns (topic, value) so one reader can serve several topics."""
        msg = self._c.poll(timeout)
        if msg is None:
            return None
        if msg.error():
            log.warning("consumer error: %s", msg.error())
            return None
        return msg.topic(), msg.value()

    def close(self) -> None:
        self._c.close()


class KafkaSink:
    def __init__(self, conn: Conn, client_id: str = "bsafe"):
        from confluent_kafka import Producer
        conf = conn.conf(client_id)
        conf.update({"acks": "all", "linger.ms": 20, "compression.type": "lz4"})
        self._p = Producer(conf)
        self.failed = 0

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.failed += 1
            log.warning("delivery failed: %s", err)

    def send(self, topic: str, key: str, value: bytes) -> None:
        while True:
            try:
                self._p.produce(topic, value=value, key=key, on_delivery=self._on_delivery)
                break
            except BufferError:
                self._p.poll(0.2)
        self._p.poll(0)

    def flush(self) -> None:
        self._p.flush(10)
