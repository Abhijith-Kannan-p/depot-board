# depot-board

Live Bsafe dashboard. Reads `chameleon_bsafe_state`, `_alerts`, `_decisions`, serves a web page.

ENVs: BOOTSTRAP_SERVERS, SECURITY_PROTOCOL, SASL_MECHANISM, SASL_USERNAME, SASL_PASSWORD (Password),
STATE_TOPIC, ALERTS_TOPIC, DECISIONS_TOPIC, CONTROL_TOPIC (optional; empty turns the "break something" panel off),
GROUP_ID (chameleon_depot_board), OFFSET_RESET, PORT (8080), BOARD_MODE (kafka | demo).

`BOARD_MODE=demo` runs the simulation inside the app, no Kafka needed: `PORT=8080 BOARD_MODE=demo python main.py`.
