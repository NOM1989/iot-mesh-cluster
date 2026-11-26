"""Presence → LED matrix automation.

Each Pi drives only its OWN SenseHAT matrix, from the presence reported by
the OTHER Pis' MSR-2s: while any peer reports presence the local matrix runs
a rainbow effect; once every peer is clear (or its MSR-2 has gone offline)
the matrix turns off after a configurable hold-off delay (to absorb brief
gaps in radar coverage).

NATS core drops messages that have no subscriber yet, so the current effect
is re-sent whenever the local sensehat service announces its matrix
subscriber is listening (sensors.<host>.sensehat.online).

Config (from /etc/iot-mesh/config.json):
  cluster_hosts:           list of host labels in the cluster (e.g. ["pi-viscous", "pi-wave"])
  logic.presence_hold_off_s: seconds to wait after presence clears before turning off (default 30)
"""

from __future__ import annotations

import asyncio
import json
import logging
import signal
from typing import Any

import nats

from bare_metal.common import load_runtime_config

log = logging.getLogger(__name__)

_MATRIX_SUBJECT = "command.{host}.sensehat.matrix"
_PRESENCE_SUBJECT = "sensors.*.msr2.presence"
_MSR2_ONLINE_SUBJECT = "sensors.*.msr2.online"
_SENSEHAT_ONLINE_SUBJECT = "sensors.{host}.sensehat.online"


def _payload(effect: str) -> bytes:
    return json.dumps({"effect": effect}, separators=(",", ":")).encode()


def _parse_value(msg: nats.aio.msg.Msg) -> bool | None:
    try:
        return bool(json.loads(msg.data).get("value", False))
    except (ValueError, AttributeError):
        log.warning("Unparseable message on %s", msg.subject)
        return None


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    cfg = load_runtime_config("LOGIC_SEED")
    host = cfg.host_label
    cluster_hosts: list[str] = cfg.section("cluster_hosts") or []
    peers = [h for h in cluster_hosts if h != host]
    if not peers:
        raise RuntimeError(f"no peers for {host} in cluster_hosts={cluster_hosts}")

    logic_cfg: dict[str, Any] = cfg.section("logic") or {}
    hold_off = float(logic_cfg.get("presence_hold_off_s", 30))
    matrix_subject = _MATRIX_SUBJECT.format(host=host)

    log.info(
        "Starting presence→matrix logic: %s matrix follows %s, hold_off=%.0fs",
        host, peers, hold_off,
    )

    async def _on_error(e: Exception) -> None:
        log.error("NATS error: %s", e)

    async def _on_disconnected() -> None:
        log.warning("NATS disconnected")

    async def _on_reconnected() -> None:
        log.info("NATS reconnected")

    nc = await nats.connect(
        servers=[cfg.nats_url],
        nkeys_seed=cfg.seed_path,
        name=f"logic-presence@{host}",
        reconnect_time_wait=2,
        max_reconnect_attempts=-1,
        ping_interval=20,
        error_cb=_on_error,
        disconnected_cb=_on_disconnected,
        reconnected_cb=_on_reconnected,
    )

    presence: dict[str, bool] = {}
    shown: str | None = None              # effect last sent to the local matrix
    off_timer: asyncio.Task | None = None

    async def _send(effect: str) -> None:
        nonlocal shown
        shown = effect
        await nc.publish(matrix_subject, _payload(effect))

    async def _delayed_off() -> None:
        nonlocal off_timer
        try:
            await asyncio.sleep(hold_off)
            log.info("Hold-off expired → off on %s", host)
            await _send("off")
        except asyncio.CancelledError:
            log.debug("Off-timer cancelled (presence returned)")
        finally:
            if off_timer is asyncio.current_task():
                off_timer = None

    async def _update() -> None:
        nonlocal off_timer
        present = [h for h in peers if presence.get(h)]
        if present:
            if off_timer is not None:
                off_timer.cancel()
                off_timer = None
            if shown != "rainbow":
                log.info("Presence ON from %s → rainbow on %s", present, host)
                await _send("rainbow")
        elif shown != "off" and off_timer is None:
            log.info("Presence OFF from all peers → off on %s in %.0fs", host, hold_off)
            off_timer = asyncio.ensure_future(_delayed_off())

    async def handle_presence(msg: nats.aio.msg.Msg) -> None:
        src = msg.subject.split(".")[1]
        if src not in peers:
            return
        value = _parse_value(msg)
        if value is None:
            return
        presence[src] = value
        await _update()

    async def handle_msr2_online(msg: nats.aio.msg.Msg) -> None:
        src = msg.subject.split(".")[1]
        if src not in peers or _parse_value(msg) is not False:
            return
        # A disconnected MSR-2 never sends presence=false; don't let its
        # last reading hold the matrix on.
        if presence.get(src):
            log.info("MSR-2 on %s went offline → treating as no presence", src)
        presence[src] = False
        await _update()

    async def handle_sensehat_online(msg: nats.aio.msg.Msg) -> None:
        if shown is None:
            return
        log.info("Matrix on %s (re)started → re-sending %r", host, shown)
        await nc.publish(matrix_subject, _payload(shown))

    subs = [
        await nc.subscribe(_PRESENCE_SUBJECT, cb=handle_presence),
        await nc.subscribe(_MSR2_ONLINE_SUBJECT, cb=handle_msr2_online),
        await nc.subscribe(
            _SENSEHAT_ONLINE_SUBJECT.format(host=host), cb=handle_sensehat_online,
        ),
    ]
    log.info(
        "Subscribed to %s, %s and %s",
        _PRESENCE_SUBJECT, _MSR2_ONLINE_SUBJECT,
        _SENSEHAT_ONLINE_SUBJECT.format(host=host),
    )

    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    await stop.wait()

    if off_timer is not None:
        off_timer.cancel()

    for sub in subs:
        await sub.unsubscribe()
    await nc.drain()
    log.info("logic-presence stopped")


if __name__ == "__main__":
    asyncio.run(main())
