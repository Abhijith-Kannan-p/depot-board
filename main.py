"""depot-board: the Condense app that serves the live Bsafe dashboard.

In plain terms:
  * A background thread reads three Kafka topics (state, alerts, decisions) and
    keeps a picture of the depot in memory (core.board.Board).
  * A small web server shows it: GET / is the dashboard page, GET /api/snapshot
    is the data it polls, POST /api/command lets a visitor break something
    (fault a charger, cut the grid cap...) to watch the plan react.
  * Commands are checked against a strict allowlist and rate-limited, then
    published to CONTROL_TOPIC, which the simulator listens on. They only ever
    reach the SIMULATED depot, never real vehicles.
  * BOARD_MODE=demo runs the whole simulation inside this process instead of
    reading Kafka, so the dashboard works anywhere with no broker at all.

Secrets (SASL_PASSWORD) come from masked ENVs and are never logged.
"""
from __future__ import annotations

import json
import logging
import os
import re
import signal
import sys
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Callable, List, Mapping, Optional, Tuple

from core.board import Board
from core.kafkaio import Conn, KafkaSink, KafkaSource, conn_from_env

log = logging.getLogger("depot-board")
STATIC = Path(__file__).resolve().parent / "static"


class ConfigError(ValueError):
    """Raised with a list of every problem, so one deploy attempt finds them all."""


@dataclass(frozen=True)
class Config:
    mode: str                         # "kafka" or "demo"
    port: int = 8080
    conn: Optional[Conn] = None
    state_topic: str = ""
    alerts_topic: str = ""
    decisions_topic: str = ""
    control_topic: str = ""           # empty = commands disabled (in kafka mode)
    group_id: str = "chameleon_depot_board"
    offset_reset: str = "earliest"
    demo_step_s: float = 0.4          # real seconds per simulated minute in demo mode
    stats_every_s: float = 30.0

    @staticmethod
    def from_env(env: Mapping[str, str]) -> "Config":
        problems: List[str] = []

        def get(name: str, default: str = "") -> str:
            return env.get(name, default).strip()

        mode = get("BOARD_MODE", "kafka").lower()
        if mode not in ("kafka", "demo"):
            problems.append(f"BOARD_MODE={mode!r} must be kafka or demo")
        try:
            port = int(get("PORT", "8080"))
            if not 1 <= port <= 65535:
                raise ValueError
        except ValueError:
            problems.append(f"PORT={get('PORT')!r} must be a number from 1 to 65535")
            port = 8080
        try:
            demo_step = float(get("DEMO_STEP_S", "0.4"))
            if demo_step < 0:
                raise ValueError
        except ValueError:
            problems.append(f"DEMO_STEP_S={get('DEMO_STEP_S')!r} must be a number >= 0")
            demo_step = 0.4
        conn, topics = None, ["", "", ""]
        if mode == "kafka":
            conn = conn_from_env(env, problems)
            topics = []
            for name in ("STATE_TOPIC", "ALERTS_TOPIC", "DECISIONS_TOPIC"):
                v = get(name)
                if not v:
                    problems.append(f"{name} is required")
                topics.append(v)
            reset = get("OFFSET_RESET", "earliest").lower()
            if reset not in ("earliest", "latest"):
                problems.append(f"OFFSET_RESET={reset!r} must be earliest or latest")
        if problems:
            raise ConfigError("; ".join(problems))
        return Config(mode=mode, port=port, conn=conn, state_topic=topics[0],
                      alerts_topic=topics[1], decisions_topic=topics[2],
                      control_topic=get("CONTROL_TOPIC"),
                      group_id=get("GROUP_ID", "chameleon_depot_board"),
                      offset_reset=get("OFFSET_RESET", "earliest").lower(), demo_step_s=demo_step)


# ---------------------------------------------------------------- commands
# Only these exact shapes are ever forwarded. Everything else is refused.
_CMD = re.compile(
    r"^(?:charger_fault:CH-\d{2}"
    r"|charger_restore:CH-\d{2}"
    r"|charger_derate:CH-\d{2}:(?:0\.\d{1,2}|1(?:\.0)?)"
    r"|cap:\d{1,3}"
    r"|early_departure:BUS-\d{2}:[1-4]"
    r"|cell_drift:BUS-\d{2}"
    r"|overheat:BUS-\d{2}"
    r"|dropout:BUS-\d{2}:\d{2,4}"
    r"|clear:BUS-\d{2})$")


def valid_command(cmd: object) -> bool:
    return isinstance(cmd, str) and len(cmd) <= 40 and _CMD.match(cmd) is not None


class RateLimiter:
    """At most `per_min` commands a minute, and one per `gap_s` seconds, for the whole app."""

    def __init__(self, per_min: int = 20, gap_s: float = 0.8, clock: Callable[[], float] = time.monotonic):
        self.per_min, self.gap_s, self.clock = per_min, gap_s, clock
        self._stamps: List[float] = []
        self._lock = threading.Lock()

    def allow(self) -> bool:
        with self._lock:
            now = self.clock()
            self._stamps = [t for t in self._stamps if now - t < 60.0]
            if self._stamps and now - self._stamps[-1] < self.gap_s:
                return False
            if len(self._stamps) >= self.per_min:
                return False
            self._stamps.append(now)
            return True


# ---------------------------------------------------------------- web server
def make_handler(board: Board, send_command: Optional[Callable[[str], None]],
                 limiter: RateLimiter, page: bytes):
    class Handler(BaseHTTPRequestHandler):
        server_version = "depot-board"

        def log_message(self, fmt, *args):          # keep logs quiet; we log our own stats
            pass

        def _send(self, code: int, body: bytes, ctype: str = "application/json") -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            path = self.path.split("?", 1)[0]
            if path in ("/", "/index.html"):
                self._send(200, page, "text/html; charset=utf-8")
            elif path == "/api/snapshot":
                self._send(200, json.dumps(board.snapshot(), separators=(",", ":")).encode())
            elif path == "/favicon.ico":
                self._send(204, b"")
            elif path == "/healthz":
                self._send(200, b'{"ok":true}')
            else:
                self._send(404, b'{"error":"not found"}')

        def do_POST(self):
            if self.path.split("?", 1)[0] != "/api/command":
                return self._send(404, b'{"error":"not found"}')
            if send_command is None:
                return self._send(503, b'{"error":"commands are turned off for this deployment"}')
            try:
                n = int(self.headers.get("Content-Length", "0"))
                if not 0 < n <= 512:
                    raise ValueError
                cmd = json.loads(self.rfile.read(n)).get("command")
            except (ValueError, AttributeError, TypeError):
                return self._send(400, b'{"error":"send JSON like {\\"command\\": \\"cap:300\\"}"}')
            if not valid_command(cmd):
                return self._send(400, b'{"error":"command not allowed"}')
            if not limiter.allow():
                return self._send(429, b'{"error":"slow down: a few commands per minute"}')
            try:
                send_command(cmd)
            except ValueError as e:                 # the simulator rejected it (e.g. unknown bus)
                return self._send(400, json.dumps({"error": str(e)}).encode())
            log.info("command accepted: %s", cmd)
            self._send(202, json.dumps({"ok": True, "command": cmd}).encode())

    return Handler


# ---------------------------------------------------------------- data sources
def kafka_reader(cfg: Config, board: Board, stop: threading.Event) -> None:
    topics = [cfg.state_topic, cfg.alerts_topic, cfg.decisions_topic]
    kind = {cfg.state_topic: "state", cfg.alerts_topic: "alerts", cfg.decisions_topic: "decisions"}
    src = KafkaSource(cfg.conn, topics, cfg.group_id, cfg.offset_reset, "depot-board")
    log.info("reading %s", ", ".join(topics))
    try:
        while not stop.is_set():
            got = src.poll_with_topic(1.0)
            if got is not None and got[1] is not None:
                board.ingest(kind.get(got[0], "?"), got[1])
    finally:
        src.close()


def demo_feed(cfg: Config, board: Board, stop: threading.Event, sim_holder: dict) -> None:
    """Run simulator -> state engine -> decision engine in-process, forever."""
    from core.decide import DecisionEngine
    from core.simulator import demo_simulator
    from core.state import ALERTS, STATE, StateEngine
    sim = demo_simulator(seed=7, n_vehicles=40, n_chargers=8, dt=60, depot_id="D1")
    sim_holder["sim"] = sim
    lock = sim_holder.setdefault("lock", threading.Lock())   # the web thread also touches the sim
    st, de = StateEngine(), DecisionEngine()
    board.source = "demo"
    log.info("demo mode: simulating the storm night in-process")
    while not stop.is_set():
        with lock:
            batch = sim.keyed_step()
        for _key, raw in batch:
            for kind, _k, val in st.process(raw):
                if kind == STATE:
                    board.ingest("state", val)
                    for _dk, dec in de.process(val):
                        board.ingest("decisions", dec)
                elif kind == ALERTS:
                    board.ingest("alerts", val)
        stop.wait(cfg.demo_step_s)


# ---------------------------------------------------------------- main
def build_server(cfg: Config, board: Board, send_command, page: Optional[bytes] = None,
                 port: Optional[int] = None) -> ThreadingHTTPServer:
    page = page if page is not None else (STATIC / "index.html").read_bytes()
    handler = make_handler(board, send_command, RateLimiter(), page)
    return ThreadingHTTPServer(("0.0.0.0", cfg.port if port is None else port), handler)


def main(argv: Optional[List[str]] = None) -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s", stream=sys.stdout)
    try:
        cfg = Config.from_env(os.environ)
    except ConfigError as e:
        log.error("bad configuration: %s", e)
        return 2
    board, stop, sim_holder = Board(), threading.Event(), {}
    send_command: Optional[Callable[[str], None]] = None

    if cfg.mode == "demo":
        threading.Thread(target=demo_feed, args=(cfg, board, stop, sim_holder), daemon=True).start()

        def send_command(cmd: str) -> None:           # noqa: F811 (deliberate: closes over sim)
            sim = sim_holder.get("sim")
            if sim is None:
                raise ValueError("simulator is still starting")
            with sim_holder["lock"]:
                sim.apply_command(cmd)
    else:
        if cfg.control_topic:
            sink = KafkaSink(cfg.conn, "depot-board")

            def send_command(cmd: str) -> None:       # noqa: F811
                sink.send(cfg.control_topic, "board", cmd.encode())
                sink.flush()
        threading.Thread(target=kafka_reader, args=(cfg, board, stop), daemon=True).start()

    server = build_server(cfg, board, send_command)
    signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown).start())
    signal.signal(signal.SIGINT, lambda *_: threading.Thread(target=server.shutdown).start())
    log.info("starting: mode=%s port=%d commands=%s topics=%s", cfg.mode, cfg.port,
             "on" if send_command else "off",
             f"{cfg.state_topic},{cfg.alerts_topic},{cfg.decisions_topic}" if cfg.mode == "kafka" else "none")

    def stats() -> None:
        while not stop.wait(cfg.stats_every_s):
            log.info("stats: docs=%s now=%.0f buses=%d", board.docs, board.now, len(board.buses))
    threading.Thread(target=stats, daemon=True).start()
    try:
        server.serve_forever()
    finally:
        stop.set()
    return 0


if __name__ == "__main__":
    sys.exit(main())
