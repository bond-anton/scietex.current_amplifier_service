"""Tests for the current amplifier worker registry lifecycle and poll loop."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime

import msgspec
import pytest
from _helpers import (
    _FakeAmplifier,
    _FakeTcpAmplifier,
    make_device_settings,
    make_serial_transport,
    make_settings,
    make_tcp_transport,
    register_fake_driver,
)
from scietex.hal.current_amplifier.base import BiasCompensationSource
from scietex.hal.current_amplifier.base.capabilities import Access, FilterType, SelectableCapabilities
from scietex.hal.current_amplifier.base.data import AmplifierState, FilterSetting
from scietex.hal.current_amplifier.scietex.ebic.modbus.v1 import GatewayBusy
from scietex.service import ValkeyWorker, ValkeyWorkerConfig

from scietex.current_amplifier_service.amplifier_worker import (
    RESTORE_MAX_ATTEMPTS,
    AmplifierStats,
    CurrentAmplifierWorker,
    _RestoreScope,
)
from scietex.current_amplifier_service.config import (
    CURRENT_AMPLIFIER_CONFIG_FILE,
    CURRENT_AMPLIFIER_CONFIG_SUBDIR,
    CurrentAmplifierServiceSettings,
)


class _NoSettleAmplifier(_FakeAmplifier):
    """A driver whose constructor declares no ``relay_settle_s``.

    Mirrors a driver family that owns its settle delay internally; the worker
    must not pass the configured keyword to it.
    """

    def __init__(self, con_params=None, address: int = 2, label: str = "EBIC", logger=None) -> None:
        super().__init__(con_params=con_params, address=address, label=label, logger=logger)


class _GatedAmplifier(_FakeAmplifier):
    """A fake driver that records construct/close/read overlap and gates I/O.

    ``close_gate`` lets a test hold a rebuild inside the close of the old
    registry and observe whether a second rebuild starts work before the first
    finishes. ``read_gate`` freezes a poll read so a test can verify the rebuild
    cancels and awaits it before the driver is closed.
    """

    events: list[tuple[str, str]] = []
    close_started: asyncio.Event | None = None
    close_gate: asyncio.Event | None = None
    read_started: asyncio.Event | None = None
    read_gate: asyncio.Event | None = None
    in_read: bool = False
    close_saw_read: list[bool] = []

    def __init__(self, con_params=None, address: int = 2, label: str = "EBIC", logger=None) -> None:
        super().__init__(con_params=con_params, address=address, label=label, logger=logger)
        type(self).events.append(("construct", label))

    async def read_data(self):
        type(self).in_read = True
        try:
            started = type(self).read_started
            if started is not None:
                started.set()
            gate = type(self).read_gate
            if gate is not None:
                await gate.wait()
            return await super().read_data()
        finally:
            type(self).in_read = False

    async def close(self) -> None:
        type(self).close_saw_read.append(type(self).in_read)
        type(self).events.append(("close", self.label))
        started = type(self).close_started
        if started is not None:
            started.set()
        gate = type(self).close_gate
        if gate is not None:
            await gate.wait()
        await super().close()


class _CancelSwallowingAmplifier(_FakeAmplifier):
    """A driver that reports a cancelled request as an ordinary read error.

    This mirrors pymodbus's ``TransactionManager.execute``: a cancellation that
    lands while a request is outstanding is re-raised as
    ``ModbusIOException("Request cancelled outside library.")``, so the poll
    loop sees a plain ``Exception`` and is no longer being cancelled. ``gate``
    keeps every read in flight so a test can cancel inside one, and
    ``read_tasks`` records which task attempted each read.
    """

    def __init__(self, con_params=None, address: int = 2, label: str = "EBIC", logger=None) -> None:
        super().__init__(con_params=con_params, address=address, label=label, logger=logger)
        self.gate = asyncio.Event()
        self.read_tasks: list[asyncio.Task] = []
        self.swallow_cancellation = True

    async def read_data(self) -> AmplifierState:
        task = asyncio.current_task()
        assert task is not None
        self.read_tasks.append(task)
        self.read_calls += 1
        try:
            await self.gate.wait()
        except asyncio.CancelledError as exc:
            if self.swallow_cancellation:
                raise Exception("Request cancelled outside library.") from exc
            raise
        return self.state


class _BrokenAddressAmplifier(_FakeAmplifier):
    """A fake driver whose constructor fails for one board address."""

    def __init__(self, con_params=None, address: int = 2, label: str = "EBIC", logger=None) -> None:
        if address == 3:
            raise RuntimeError("driver init failed")
        super().__init__(con_params=con_params, address=address, label=label, logger=logger)


class _FakeClient:
    """A glide-client stand-in recording ``xadd`` calls."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, list[tuple[bytes, bytes]], object]] = []

    async def xadd(self, key: str, values: list[tuple[bytes, bytes]], options=None) -> None:
        self.calls.append((key, values, options))


@pytest.fixture(autouse=True)
def _fake_driver(monkeypatch):
    """Advertise the shared fake driver as the only entry point in every test."""
    register_fake_driver(monkeypatch)


def _make_worker(tmp_path) -> CurrentAmplifierWorker:
    """Build a worker with a real conf dir and no remote-config channel."""
    return CurrentAmplifierWorker(
        ValkeyWorkerConfig(
            service_name="test",
            conf_dir=str(tmp_path),
            remote_config_enabled=False,
        )
    )


def _write_config(tmp_path, settings: CurrentAmplifierServiceSettings) -> None:
    """Write the service-owned ``current_amplifier.yml`` at the namespaced path."""
    path = tmp_path / CURRENT_AMPLIFIER_CONFIG_SUBDIR / CURRENT_AMPLIFIER_CONFIG_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(msgspec.yaml.encode(settings))


async def _wait_for(predicate: Callable[[], bool], *, timeout: float = 2.0) -> None:
    """Yield until ``predicate`` holds, failing the test instead of hanging."""

    async def _spin() -> None:
        while not predicate():
            await asyncio.sleep(0)

    await asyncio.wait_for(_spin(), timeout)


async def _apply_runtime_settings(
    worker: CurrentAmplifierWorker, settings: CurrentAmplifierServiceSettings
) -> asyncio.Task[None] | None:
    """Apply settings the way a running worker does and await the scheduled rebuild."""
    worker._startup_complete = True
    worker._apply_settings(settings)
    task = worker._rebuild_task
    if task is not None:
        await task
    return task


def _start_recorded_poll(worker: CurrentAmplifierWorker, device: str) -> asyncio.Task[None]:
    """Run the poll loop as its owning task, recorded like ``_start_poll_task`` does.

    The loop treats its entry in ``_poll_tasks`` as an ownership token, so a
    direct invocation in a test must register the task exactly as production
    does. Creating and recording without an await in between means the loop
    cannot run before its record exists.
    """
    task = asyncio.create_task(worker._poll_amplifier(device))
    worker._poll_tasks[device] = task
    task.add_done_callback(lambda done, device=device: worker._forget_poll_task(device, done))
    return task


async def _drain_poll_task(amplifier: _CancelSwallowingAmplifier, task: asyncio.Task[None]) -> None:
    """Kill a poll loop a regression left alive, so a failed test still cleans up."""
    if task.done():
        return
    amplifier.swallow_cancellation = False
    amplifier.gate.set()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


@pytest.mark.asyncio
async def test_build_amplifiers_instantiates_one_driver_per_device(tmp_path) -> None:
    """Each configured device gets its own driver, built from the shared transport."""
    worker = _make_worker(tmp_path)
    settings = make_settings(
        {
            "a": make_device_settings(address=2),
            "board_b": make_device_settings(address=7, label="Board B"),
        },
        transport=make_serial_transport(
            port="/dev/ttyUSB0",
            baudrate=38400,
            bytesize=7,
            parity="E",
            stopbits=2,
            timeout=0.5,
            framer="ASCII",
        ),
    )

    await worker._build_amplifiers(settings)

    assert set(worker.amplifiers) == {"a", "board_b"}
    first = worker.amplifiers["a"]
    second = worker.amplifiers["board_b"]
    assert isinstance(first, _FakeAmplifier)
    assert first is not second

    # The driver's label is logging-only: it falls back to the device id.
    assert first.label == "a"
    assert first.address == 2
    assert first.logger is worker.logger
    assert second.label == "Board B"
    assert second.address == 7

    for amplifier in (first, second):
        con_params = amplifier.con_params
        assert con_params.port == "/dev/ttyUSB0"
        assert con_params.baudrate == 38400
        assert con_params.bytesize == 7
        assert con_params.parity == "E"
        assert con_params.stopbits == 2
        assert isinstance(con_params.stopbits, int)
        assert con_params.timeout == 0.5
        assert con_params.framer == "ASCII"

    await worker.close_amplifiers()
    assert first.close_calls == 1
    assert second.close_calls == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("field", ["write_timeout", "inter_byte_timeout"])
async def test_build_amplifiers_rejects_a_serial_timeout_the_hal_cannot_carry(tmp_path, field) -> None:
    """A configured serial timeout the installed HAL drops fails with a labelled error.

    The Modbus serial config in this HAL release accepts
    ``write_timeout``/``inter_byte_timeout`` as unused kwargs, so a value would
    be silently inert. The worker refuses instead of pretending.
    """
    worker = _make_worker(tmp_path)
    settings = make_settings({"a": make_device_settings()}, transport=make_serial_transport(**{field: 0.5}))

    with pytest.raises(ValueError, match=rf"device 'a': the installed scietex.hal.serial does not honour transport\.{field}"):
        await worker._build_amplifiers(settings)

    assert worker.amplifiers == {}


@pytest.mark.asyncio
async def test_relay_settle_forwarded_only_when_configured_and_supported(tmp_path, monkeypatch, caplog) -> None:
    """The settle delay reaches the driver only when set and accepted.

    A driver that declares no ``relay_settle_s`` keeps its own default and a
    warning is logged instead of failing the whole device registry.
    """
    worker = _make_worker(tmp_path)

    await worker._build_amplifiers(make_settings({"default": make_device_settings()}))
    assert worker.amplifiers["default"].relay_settle_s == pytest.approx(0.008)

    await worker._build_amplifiers(make_settings({"explicit": make_device_settings(relay_settle_s=0.02)}))
    assert worker.amplifiers["explicit"].relay_settle_s == pytest.approx(0.02)

    register_fake_driver(monkeypatch, factory=_NoSettleAmplifier)
    with caplog.at_level(logging.WARNING):
        await worker._build_amplifiers(make_settings({"strict": make_device_settings(relay_settle_s=0.05)}))

    assert worker.amplifiers["strict"].relay_settle_s == pytest.approx(0.008)
    assert any("does not accept relay_settle_s" in record.getMessage() for record in caplog.records)
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_build_amplifiers_forwards_tcp_endpoint(tmp_path) -> None:
    """A TCP device is built with the gateway endpoint, not a serial config."""
    worker = _make_worker(tmp_path)
    settings = make_settings(
        {"preamp_1": make_device_settings(driver="ebic_modbus_tcp_v1", address=9, relay_settle_s=0.02)},
        transport=make_tcp_transport(host="gateway.local", tcp_port=1502, tcp_timeout=8.5, tcp_retries=2),
    )

    await worker._build_amplifiers(settings)

    tcp = worker.amplifiers["preamp_1"]
    assert isinstance(tcp, _FakeTcpAmplifier)
    assert tcp.host == "gateway.local"
    assert tcp.port == 1502
    assert tcp.address == 9
    assert tcp.timeout == 8.5
    assert tcp.retries == 2
    assert tcp.label == "preamp_1"
    assert tcp.logger is worker.logger
    assert tcp.con_params is None
    assert tcp.relay_settle_s == pytest.approx(0.02)

    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_build_amplifiers_rejects_a_driver_that_contradicts_the_transport(tmp_path) -> None:
    """The build path re-checks the driver family before instantiating anything.

    The config model rejects a mismatch, so this covers a settings object built
    outside that validated path — ``_build_amplifiers`` is a public hook and
    must not hand a serial driver TCP keywords.
    """
    worker = _make_worker(tmp_path)
    settings = make_settings({"bad": make_device_settings()}, transport=make_tcp_transport())

    with pytest.raises(ValueError, match="is a rs485 driver but transport kind is 'tcp'"):
        await worker._build_amplifiers(settings)

    assert worker.amplifiers == {}


@pytest.mark.asyncio
async def test_build_amplifiers_names_the_device_on_invalid_serial_settings(tmp_path) -> None:
    """A serial value the HAL rejects surfaces as a ValueError naming the device.

    ``baudrate=12345`` passes the config model's positive-value check but is not
    in the HAL's supported baud-rate list, so it fails while building the
    connection config rather than while parsing the file.
    """
    worker = _make_worker(tmp_path)
    settings = make_settings({"bad": make_device_settings()}, transport=make_serial_transport(baudrate=12345))

    with pytest.raises(ValueError, match="device 'bad': invalid serial settings"):
        await worker._build_amplifiers(settings)


@pytest.mark.asyncio
async def test_initialize_reports_bad_serial_as_startup_error_naming_the_device(tmp_path, caplog) -> None:
    """Startup fails with an error that names the offending device."""
    _write_config(
        tmp_path,
        make_settings({"bad": make_device_settings()}, transport=make_serial_transport(baudrate=12345)),
    )
    worker = _make_worker(tmp_path)

    with caplog.at_level(logging.ERROR):
        assert await worker.initialize() is False

    messages = [record.getMessage() for record in caplog.records]
    assert any("invalid serial settings" in message and "'bad'" in message for message in messages)


@pytest.mark.asyncio
async def test_initialize_reports_invalid_config_as_startup_error(tmp_path, caplog) -> None:
    """A config the model rejects fails startup and names the offending field."""
    path = tmp_path / CURRENT_AMPLIFIER_CONFIG_SUBDIR / CURRENT_AMPLIFIER_CONFIG_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("transport:\n  port: /dev/ttyUSB0\ndevices:\n  dup_a:\n    address: 2\n  dup_b:\n    address: 2\n")
    worker = _make_worker(tmp_path)

    with caplog.at_level(logging.ERROR):
        assert await worker.initialize() is False

    messages = [record.getMessage() for record in caplog.records]
    assert any("share Modbus address 2" in message for message in messages)


@pytest.mark.asyncio
async def test_initialize_seeds_registry_from_yaml(tmp_path, monkeypatch) -> None:
    """With no merged remote section, the YAML-seeded registry is kept."""

    async def fake_initialize(self) -> bool:
        return True

    monkeypatch.setattr(ValkeyWorker, "initialize", fake_initialize)
    _write_config(tmp_path, make_settings({"yaml": make_device_settings(address=4)}))
    worker = _make_worker(tmp_path)

    assert await worker.initialize() is True
    assert set(worker.amplifiers) == {"yaml"}
    assert worker.amplifier_settings["yaml"].address == 4
    assert worker._startup_complete is True
    # Boot resumes the poll plan: telemetry that is all-null until someone
    # presses "start" is indistinguishable from a fault.
    assert worker.monitoring == {"yaml": True}
    assert set(worker._poll_tasks) == {"yaml"}
    await worker.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("poll_enabled", "expected"),
    [
        (True, {"polled": True, "on_demand": False}),
        (False, {"polled": False, "on_demand": False}),
    ],
)
async def test_initialize_autostarts_the_poll_plan(tmp_path, monkeypatch, caplog, poll_enabled, expected) -> None:
    """Boot starts monitoring only when ``poll_enabled``; ``poll=false`` stays off."""

    async def fake_initialize(self) -> bool:
        return True

    monkeypatch.setattr(ValkeyWorker, "initialize", fake_initialize)
    _write_config(
        tmp_path,
        make_settings(
            {
                "polled": make_device_settings(address=2, poll=True),
                "on_demand": make_device_settings(address=3, poll=False),
            },
            poll_enabled=poll_enabled,
        ),
    )
    worker = _make_worker(tmp_path)

    with caplog.at_level(logging.INFO):
        assert await worker.initialize() is True

    assert worker.monitoring == expected
    assert set(worker._poll_tasks) == {device for device, active in expected.items() if active}
    messages = [record.getMessage() for record in caplog.records]
    if poll_enabled:
        assert "monitoring resumed for ['polled']" in messages
    else:
        assert not any("monitoring resumed" in message for message in messages)
    await worker.cleanup()


@pytest.mark.asyncio
async def test_rebuild_closes_previous_drivers_once(tmp_path) -> None:
    """``_build_amplifiers`` is idempotent: the old registry is torn down once."""
    worker = _make_worker(tmp_path)
    settings = make_settings({"a": make_device_settings()})

    await worker._build_amplifiers(settings)
    old = worker.amplifiers["a"]
    assert old.close_calls == 0

    await worker._build_amplifiers(settings)

    assert old.close_calls == 1
    assert worker.amplifiers["a"] is not old
    await worker.close_amplifiers()
    assert worker.amplifiers["a"].close_calls == 1


@pytest.mark.asyncio
async def test_registry_maps_every_device_id(tmp_path) -> None:
    """The public maps share the configured device ids and start zeroed."""
    worker = _make_worker(tmp_path)
    settings = make_settings({"a": make_device_settings(address=2), "b": make_device_settings(address=3)})

    await worker._build_amplifiers(settings)

    expected = {"a", "b"}
    assert set(worker.amplifiers) == expected
    assert set(worker.amplifier_settings) == expected
    assert set(worker.monitoring) == expected
    assert set(worker.connected) == expected
    assert set(worker.stats) == expected
    assert worker.monitoring == {"a": False, "b": False}
    assert worker.connected == {"a": False, "b": False}

    for device in expected:
        stats = worker.stats[device]
        assert stats.reading_count == 0
        assert stats.error_count == 0
        assert stats.last_state is None
        assert stats.last_reading_at is None
        assert stats.last_error is None
        assert stats.consecutive_failures == 0

    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_poll_loop_publishes_one_reading_per_iteration(tmp_path, monkeypatch) -> None:
    """One successful poll writes the full stream entry to the device's key.

    The key segment is the device id, not the display label, so the label is
    set to a different string to prove which one is used.
    """
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(
        make_settings({"a": make_device_settings(label="Photodiode A", address=2, poll_interval=0.5)})
    )
    worker.amplifiers["a"].state = AmplifierState(
        output_voltage_v=1.25,
        output_current_a=2.5e-3,
        input_current_a=2.5e-6,
        boost_gain=3.0,
        feedback_resistor_ohm=1_000_000.0,
        dc_bias_enabled=True,
        dc_bias_level=0.5,
        bandwidth_hz=None,
        filters=(FilterSetting(type=FilterType.LOW_PASS, enabled=True, high_cutoff_hz=2000.0),),
        input_overcurrent=True,
        output_overload=False,
        input_compensation_enabled=None,
        input_compensation_level=1.5,
        inverted=None,
    )
    # The startup restore has its own tests; this one measures the published
    # reading, so drop the pending scope and keep the state exactly as set.
    worker._restore_pending.clear()

    client = _FakeClient()
    monkeypatch.setattr(worker, "_client", client)

    async def cancel_after_one(_delay: float) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(worker, "_sleep", cancel_after_one)

    with pytest.raises(asyncio.CancelledError):
        await _start_recorded_poll(worker, "a")

    assert len(client.calls) == 1
    key, values, options = client.calls[0]
    assert key == f"scietex:{worker.service_name}:{worker.instance_id}:current_amplifier:a:readings"

    fields = dict(values)
    assert list(fields) == [
        b"ts",
        b"output_voltage_v",
        b"output_current_a",
        b"input_current_a",
        b"boost_gain",
        b"feedback_resistor_ohm",
        b"preamp_range",
        b"dc_bias_level",
        b"bandwidth_hz",
        b"input_compensation_level",
        b"dc_bias_enabled",
        b"input_compensation_enabled",
        b"input_overcurrent",
        b"output_overload",
        b"inverted",
        b"filters",
        b"transconductance_v_per_a",
    ]

    # The timestamp is a tz-aware ISO-8601 instant.
    assert datetime.fromisoformat(fields[b"ts"].decode()).tzinfo is not None

    # Both tooltip spellings carry the selected feedback resistor.
    assert fields[b"preamp_range"] == fields[b"feedback_resistor_ohm"] == b"1000000.0"

    # Flags stay tri-state: reported True/False and unknown None.
    assert fields[b"dc_bias_enabled"] == b"1"
    assert fields[b"output_overload"] == b"0"
    assert fields[b"input_overcurrent"] == b"1"
    assert fields[b"input_compensation_enabled"] == b""
    assert fields[b"inverted"] == b""
    assert fields[b"bandwidth_hz"] == b""

    # Filters are one JSON string, not a struct sequence.
    decoded_filters = json.loads(fields[b"filters"])
    assert decoded_filters == [{"type": "low_pass", "enabled": True, "low_cutoff_hz": None, "high_cutoff_hz": 2000.0}]

    assert fields[b"transconductance_v_per_a"] == b"3000000.0"

    assert worker.stats["a"].reading_count == 1
    assert worker.stats["a"].last_error is None
    assert options.trim.exact is False
    assert options.trim.threshold == 10000
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_failure_of_one_device_does_not_stop_another(tmp_path, monkeypatch) -> None:
    """Device A failing reads never escapes its task and leaves B publishing."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(
        make_settings(
            {
                "a": make_device_settings(address=2, poll_interval=0.001),
                "b": make_device_settings(address=4, poll_interval=0.001),
            },
            failure_threshold=2,
        )
    )

    client = _FakeClient()
    monkeypatch.setattr(worker, "_client", client)

    async def short_sleep(_delay: float) -> None:
        await asyncio.sleep(0.001)

    monkeypatch.setattr(worker, "_sleep", short_sleep)

    task_a = _start_recorded_poll(worker, "a")
    task_b = _start_recorded_poll(worker, "b")
    try:
        await _wait_for(lambda: worker.stats["a"].reading_count >= 1 and worker.stats["b"].reading_count >= 1)
        assert worker.connected["a"] is True

        published_before_failure = worker.stats["a"].reading_count
        worker.amplifiers["a"].read_exc = RuntimeError("bus down")

        await _wait_for(lambda: worker.stats["a"].consecutive_failures >= 2 and worker.stats["b"].reading_count >= 3)

        assert not task_a.done()
        assert not task_b.done()

        assert worker.connected["a"] is False
        assert worker.stats["a"].reading_count == published_before_failure
        assert worker.stats["a"].error_count >= 2
        assert worker.stats["a"].last_error == "bus down"

        assert worker.connected["b"] is True
        assert worker.stats["b"].consecutive_failures == 0
        assert worker.stats["b"].error_count == 0

        # Device A published only the readings it completed before the bus
        # failed; B kept publishing throughout.
        a_key = f"scietex:{worker.service_name}:{worker.instance_id}:current_amplifier:a:readings"
        b_key = f"scietex:{worker.service_name}:{worker.instance_id}:current_amplifier:b:readings"
        assert [key for key, _, _ in client.calls].count(a_key) == worker.stats["a"].reading_count
        assert [key for key, _, _ in client.calls].count(b_key) == worker.stats["b"].reading_count
        assert worker.stats["b"].reading_count >= 3
    finally:
        task_a.cancel()
        task_b.cancel()
        await asyncio.gather(task_a, task_b, return_exceptions=True)
        await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_poll_loop_recovers_after_failed_reads(tmp_path, monkeypatch) -> None:
    """A successful read resets the failure streak and reconnects the device."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(poll_interval=0.001)}, failure_threshold=2))
    amplifier = worker.amplifiers["a"]
    amplifier.read_exc = RuntimeError("bus down")

    monkeypatch.setattr(worker, "_client", _FakeClient())

    async def short_sleep(_delay: float) -> None:
        await asyncio.sleep(0.001)

    monkeypatch.setattr(worker, "_sleep", short_sleep)

    task = _start_recorded_poll(worker, "a")
    try:
        await _wait_for(lambda: worker.stats["a"].consecutive_failures >= 2)
        assert worker.connected["a"] is False

        amplifier.read_exc = None

        await _wait_for(lambda: worker.stats["a"].reading_count >= 1)
        assert worker.stats["a"].consecutive_failures == 0
        assert worker.connected["a"] is True
        assert worker.stats["a"].last_error is None
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_failed_polls_back_off_exponentially_and_reset_on_success(tmp_path, monkeypatch) -> None:
    """A failing device backs off to 10x the interval; one success returns to base."""
    worker = _make_worker(tmp_path)
    interval = 0.01
    await worker._build_amplifiers(make_settings({"a": make_device_settings(poll_interval=interval)}, failure_threshold=1))
    amplifier = worker.amplifiers["a"]
    amplifier.read_exc = RuntimeError("bus down")

    delays: list[float] = []

    async def record(delay: float) -> None:
        delays.append(delay)
        if len(delays) == 4:
            # The device answers again; the next poll must not wait for the backoff.
            amplifier.read_exc = None
        if len(delays) >= 6:
            raise asyncio.CancelledError

    monkeypatch.setattr(worker, "_sleep", record)

    with pytest.raises(asyncio.CancelledError):
        await _start_recorded_poll(worker, "a")

    assert delays == [
        pytest.approx(2 * interval),
        pytest.approx(4 * interval),
        pytest.approx(8 * interval),
        pytest.approx(10 * interval),
        pytest.approx(interval),
        pytest.approx(interval),
    ]
    assert worker.stats["a"].consecutive_failures == 0
    assert worker.connected["a"] is True
    await worker.close_amplifiers()


def test_poll_delay_stays_capped_for_a_long_outage(tmp_path) -> None:
    """A device down for thousands of polls stays at the cap instead of overflowing."""
    worker = _make_worker(tmp_path)
    stats = AmplifierStats(consecutive_failures=5000)

    delay = worker._poll_delay(make_device_settings(poll_interval=1.0), stats)

    assert delay == pytest.approx(10.0)


@pytest.mark.asyncio
async def test_gateway_busy_backs_off_without_marking_the_device_disconnected(tmp_path, monkeypatch) -> None:
    """A contended gateway is retried with backoff but the device stays connected."""
    worker = _make_worker(tmp_path)
    interval = 0.01
    await worker._build_amplifiers(make_settings({"a": make_device_settings(poll_interval=interval)}, failure_threshold=1))
    worker.amplifiers["a"].read_exc = GatewayBusy("busy")
    worker._connected["a"] = True

    delays: list[float] = []

    async def record(delay: float) -> None:
        delays.append(delay)
        if len(delays) >= 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(worker, "_sleep", record)

    with pytest.raises(asyncio.CancelledError):
        await _start_recorded_poll(worker, "a")

    assert worker.stats["a"].consecutive_failures == 3
    assert worker.stats["a"].error_count == 3
    assert worker.connected["a"] is True
    assert delays == [pytest.approx(2 * interval), pytest.approx(4 * interval), pytest.approx(8 * interval)]
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_start_and_stop_monitoring(tmp_path) -> None:
    """Monitoring selection is per device id, idempotent, and rejects unknown ids."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2), "b": make_device_settings(address=3)}))

    assert worker.start_monitoring("a") == ["a"]
    task_a = worker._poll_tasks["a"]
    assert worker.monitoring["a"] is True
    assert worker.monitoring["b"] is False

    # Already monitoring: nothing new is started.
    assert worker.start_monitoring("a") == []

    with pytest.raises(KeyError):
        worker.start_monitoring("unknown")
    with pytest.raises(KeyError):
        worker.stop_monitoring("unknown")

    # Start all: only the not-yet-monitoring devices are returned.
    assert worker.start_monitoring() == ["b"]
    task_b = worker._poll_tasks["b"]

    assert worker.stop_monitoring("a") == ["a"]
    assert worker.monitoring["a"] is False
    assert worker.connected["a"] is False

    # Stopping an already stopped device is a no-op.
    assert worker.stop_monitoring("a") == []

    assert worker.stop_monitoring() == ["b"]
    assert worker._poll_tasks == {}
    assert worker.monitoring == {"a": False, "b": False}

    await asyncio.gather(task_a, task_b, return_exceptions=True)
    assert task_a.cancelled() is True
    assert task_b.cancelled() is True
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_start_monitoring_skips_devices_out_of_the_poll_plan(tmp_path) -> None:
    """A ``poll=false`` device is never started, even when named explicitly."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(
        make_settings(
            {
                "polled": make_device_settings(address=2, poll=True),
                "on_demand": make_device_settings(address=3, poll=False),
            }
        )
    )

    assert worker.start_monitoring() == ["polled"]
    assert worker.start_monitoring("on_demand") == []
    assert worker._poll_tasks.keys() == {"polled"}
    assert worker.monitoring == {"polled": True, "on_demand": False}
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_poll_enabled_false_starts_nothing(tmp_path) -> None:
    """``poll_enabled=false`` gates the whole poll plan."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(
        make_settings({"a": make_device_settings(), "b": make_device_settings(address=3)}, poll_enabled=False)
    )

    assert worker.start_monitoring() == []
    assert worker.start_monitoring("a") == []
    assert worker._poll_tasks == {}
    assert worker.monitoring == {"a": False, "b": False}
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_on_demand_read_of_a_poll_false_device_still_works(tmp_path, monkeypatch) -> None:
    """A device outside the poll plan publishes a reading when polled explicitly."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"on_demand": make_device_settings(address=3, poll=False)}))

    client = _FakeClient()
    monkeypatch.setattr(worker, "_client", client)

    async def cancel_after_one(_delay: float) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(worker, "_sleep", cancel_after_one)

    with pytest.raises(asyncio.CancelledError):
        await _start_recorded_poll(worker, "on_demand")

    assert worker.stats["on_demand"].reading_count == 1
    assert [key for key, _, _ in client.calls] == [
        f"scietex:{worker.service_name}:{worker.instance_id}:current_amplifier:on_demand:readings"
    ]
    await worker.close_amplifiers()


def test_apply_settings_before_startup_only_stores(tmp_path) -> None:
    """A settings apply during startup only stores; ``initialize`` builds the registry."""
    worker = _make_worker(tmp_path)
    assert worker.restart_required is False

    worker._apply_settings(make_settings({"a": make_device_settings()}))

    assert worker.restart_required is False
    assert worker._rebuild_task is None
    assert worker.amplifiers == {}


@pytest.mark.asyncio
async def test_live_field_change_needs_no_registry_rebuild(tmp_path) -> None:
    """Threshold and retention changes are stored live; drivers are not rebuilt."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings()}))
    worker._startup_complete = True

    task = await _apply_runtime_settings(
        worker, make_settings({"a": make_device_settings()}, failure_threshold=5, stream_maxlen=25)
    )

    assert task is None
    assert worker.restart_required is False
    assert worker.settings is not None
    assert worker.settings.failure_threshold == 5
    assert worker._failure_threshold() == 5
    assert worker._stream_maxlen() == 25
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_poll_enabled_flip_starts_monitoring_live(tmp_path, caplog) -> None:
    """``poll_enabled=false -> true`` starts the poll plan without a rebuild."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"amp": make_device_settings()}, poll_enabled=False))
    worker._startup_complete = True
    assert worker._poll_tasks == {}

    with caplog.at_level(logging.INFO):
        task = await _apply_runtime_settings(worker, make_settings({"amp": make_device_settings()}, poll_enabled=True))

    assert task is None
    assert worker.monitoring == {"amp": True}
    assert set(worker._poll_tasks) == {"amp"}
    messages = [record.getMessage() for record in caplog.records]
    assert "monitoring started for ['amp'] after poll_enabled=true" in messages
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_poll_enabled_flip_stops_monitoring_live(tmp_path, caplog) -> None:
    """``poll_enabled=true -> false`` cancels the running poll tasks at once."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"amp": make_device_settings()}))
    assert worker.start_monitoring() == ["amp"]
    poll_task = worker._poll_tasks["amp"]
    worker._startup_complete = True

    with caplog.at_level(logging.INFO):
        task = await _apply_runtime_settings(worker, make_settings({"amp": make_device_settings()}, poll_enabled=False))

    assert task is None
    assert worker._poll_tasks == {}
    assert worker.monitoring == {"amp": False}
    await asyncio.sleep(0)
    assert poll_task.cancelled() is True
    messages = [record.getMessage() for record in caplog.records]
    assert "monitoring stopped for ['amp'] after poll_enabled=false" in messages


@pytest.mark.asyncio
async def test_reapplying_poll_enabled_leaves_the_poll_task_untouched(tmp_path) -> None:
    """An unrelated apply with the same ``poll_enabled`` does not churn the task."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"amp": make_device_settings()}))
    assert worker.start_monitoring() == ["amp"]
    poll_task = worker._poll_tasks["amp"]
    worker._startup_complete = True

    task = await _apply_runtime_settings(worker, make_settings({"amp": make_device_settings()}, failure_threshold=5))

    assert task is None
    assert worker._poll_tasks["amp"] is poll_task
    assert worker.monitoring == {"amp": True}
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_poll_enabled_flip_respects_the_per_device_poll_flag(tmp_path) -> None:
    """Enabling the plan live still skips a device with ``poll=false``."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(
        make_settings(
            {
                "polled": make_device_settings(address=2, poll=True),
                "on_demand": make_device_settings(address=3, poll=False),
            },
            poll_enabled=False,
        )
    )
    worker._startup_complete = True

    await _apply_runtime_settings(
        worker,
        make_settings(
            {
                "polled": make_device_settings(address=2, poll=True),
                "on_demand": make_device_settings(address=3, poll=False),
            },
            poll_enabled=True,
        ),
    )

    assert worker.monitoring == {"polled": True, "on_demand": False}
    assert set(worker._poll_tasks) == {"polled"}
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_poll_enabled_flip_and_device_add_start_both_devices(tmp_path) -> None:
    """A flip bundled with a device addition polls the restored and the new device."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"amp": make_device_settings(address=2)}, poll_enabled=False))
    worker._startup_complete = True

    task = await _apply_runtime_settings(
        worker,
        make_settings(
            {
                "amp": make_device_settings(address=2),
                "added": make_device_settings(address=3),
            },
            poll_enabled=True,
        ),
    )

    assert task is not None
    assert set(worker.amplifiers) == {"amp", "added"}
    assert worker.monitoring == {"amp": True, "added": True}
    assert set(worker._poll_tasks) == {"amp", "added"}
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_rebuild_without_a_flip_keeps_a_manually_stopped_device_stopped(tmp_path) -> None:
    """An unrelated rebuild restores only what was running, never an explicit stop."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(
        make_settings(
            {
                "a": make_device_settings(address=2),
                "b": make_device_settings(address=3),
            }
        )
    )
    assert worker.start_monitoring() == ["a", "b"]
    assert worker.stop_monitoring("b") == ["b"]
    worker._startup_complete = True

    task = await _apply_runtime_settings(
        worker,
        make_settings(
            {
                "a": make_device_settings(address=2),
                "b": make_device_settings(address=3),
                "c": make_device_settings(address=4),
            },
            failure_threshold=5,
        ),
    )

    assert task is not None
    assert worker.monitoring == {"a": True, "b": False, "c": False}
    assert set(worker._poll_tasks) == {"a"}
    assert worker._poll_flip_start_pending is False
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_poll_enabled_flip_off_and_device_add_leave_nothing_polling(tmp_path) -> None:
    """Turning the plan off in an apply that also rebuilds stops every device."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"amp": make_device_settings(address=2)}))
    assert worker.start_monitoring() == ["amp"]
    worker._startup_complete = True

    task = await _apply_runtime_settings(
        worker,
        make_settings(
            {
                "amp": make_device_settings(address=2),
                "added": make_device_settings(address=3),
            },
            poll_enabled=False,
        ),
    )

    assert task is not None
    assert set(worker.amplifiers) == {"amp", "added"}
    assert worker.monitoring == {"amp": False, "added": False}
    assert worker._poll_tasks == {}
    assert worker._poll_flip_start_pending is False
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_poll_enabled_flip_after_a_failed_rebuild_leaves_no_poll_tasks(tmp_path, monkeypatch, caplog) -> None:
    """A flip bundled with a failed rebuild rolls back and leaves nothing polling."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"amp": make_device_settings(address=2)}, poll_enabled=False))
    worker._startup_complete = True
    previous_transport = worker._registry_transport
    previous_devices = dict(worker._registry_devices)

    async def failing_build(settings, **_kwargs):
        # Match the real failure point: ``_build_amplifiers`` records the new
        # map before it can raise, so the rollback has to restore the old one.
        worker._registry_transport = settings.transport
        worker._registry_devices = dict(settings.devices)
        raise RuntimeError("rebuild failed")

    monkeypatch.setattr(worker, "_build_amplifiers", failing_build)

    with caplog.at_level(logging.ERROR):
        task = await _apply_runtime_settings(
            worker,
            make_settings(
                {
                    "amp": make_device_settings(address=2),
                    "added": make_device_settings(address=3),
                },
                poll_enabled=True,
            ),
        )

    assert task is not None
    assert worker.restart_required is True
    assert worker._applied_poll_enabled is True
    assert worker._registry_transport is previous_transport
    assert worker._registry_devices == previous_devices
    assert worker._poll_tasks == {}
    assert "added" not in worker._poll_tasks
    messages = [record.getMessage() for record in caplog.records]
    assert any("Failed to rebuild the amplifier registry" in message for message in messages)
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_rebuild_on_device_add_keeps_stats_and_monitoring(tmp_path, caplog) -> None:
    """A device added at runtime joins the registry without re-creating the worker."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2)}))
    stats_a = worker.stats["a"]
    stats_a.reading_count = 7
    assert worker.start_monitoring("a") == ["a"]

    with caplog.at_level(logging.INFO):
        task = await _apply_runtime_settings(
            worker,
            make_settings({"a": make_device_settings(address=2), "b": make_device_settings(address=3)}),
        )

    assert task is not None
    assert set(worker.amplifiers) == {"a", "b"}
    assert worker.amplifier_settings["b"].address == 3
    assert worker.monitoring == {"a": True, "b": False}
    assert set(worker._poll_tasks) == {"a"}
    # The surviving device keeps its counters object, not a reset one. The live
    # poll task may have added readings before it was stopped, hence >=.
    assert worker.stats["a"] is stats_a
    assert stats_a.reading_count >= 7
    assert worker.stats["b"].reading_count == 0
    assert worker.restart_required is False
    messages = [record.getMessage() for record in caplog.records]
    assert "registry rebuilt: +['b'] -[] monitoring restored=['a']" in messages
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_rebuild_on_device_removal_stops_its_poll_task(tmp_path) -> None:
    """A device removed at runtime leaves the registry and its poll task stops."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2), "b": make_device_settings(address=3)}))
    assert worker.start_monitoring() == ["a", "b"]
    removed_task = worker._poll_tasks["b"]

    await _apply_runtime_settings(worker, make_settings({"a": make_device_settings(address=2)}))

    assert set(worker.amplifiers) == {"a"}
    assert "b" not in worker.amplifier_settings
    assert set(worker.monitoring) == {"a"}
    assert set(worker.stats) == {"a"}
    assert set(worker._poll_tasks) == {"a"}
    assert removed_task.cancelled() is True
    assert worker.monitoring == {"a": True}
    assert worker.restart_required is False
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_queued_rebuild_builds_the_latest_settings_not_the_scheduled_snapshot(tmp_path) -> None:
    """A revert applied before the queued rebuild runs wins over the snapshot it was scheduled with."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2)}))
    worker._startup_complete = True

    # Envelope A grows the device map, queueing a rebuild; envelope B reverts to
    # the built map before the rebuild acquires the lock, so B itself needs no
    # rebuild. Building A's captured snapshot would leave the registry on a map
    # the operator already reverted.
    worker._apply_settings(make_settings({"a": make_device_settings(address=2), "b": make_device_settings(address=3)}))
    worker._apply_settings(make_settings({"a": make_device_settings(address=2)}))
    task = worker._rebuild_task
    assert task is not None

    await task

    assert set(worker.amplifiers) == {"a"}
    assert worker.settings is not None
    assert set(worker.settings.devices) == {"a"}
    assert set(worker.amplifier_settings) == {"a"}
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_superseded_rebuild_matching_the_registry_closes_no_driver(tmp_path, caplog) -> None:
    """A rebuild whose settings were reverted stops neither poll tasks nor drivers."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2)}))
    existing = worker.amplifiers["a"]
    worker._startup_complete = True

    worker._apply_settings(make_settings({"a": make_device_settings(address=2), "b": make_device_settings(address=3)}))
    worker._apply_settings(make_settings({"a": make_device_settings(address=2)}))
    task = worker._rebuild_task
    assert task is not None

    with caplog.at_level(logging.INFO):
        await task

    assert existing.close_calls == 0
    assert worker.amplifiers["a"] is existing
    assert set(worker.amplifiers) == {"a"}
    messages = [record.getMessage() for record in caplog.records]
    assert "registry rebuild skipped: the current settings match the built registry" in messages
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_three_rapid_applies_leave_the_registry_matching_the_last(tmp_path) -> None:
    """Three queued rebuilds settle on the third apply: the newest build wins."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2)}))
    worker._startup_complete = True

    worker._apply_settings(make_settings({"a": make_device_settings(address=2), "b": make_device_settings(address=3)}))
    first = worker._rebuild_task
    worker._apply_settings(
        make_settings(
            {
                "a": make_device_settings(address=2),
                "b": make_device_settings(address=3),
                "c": make_device_settings(address=4),
            }
        )
    )
    second = worker._rebuild_task
    worker._apply_settings(
        make_settings(
            {
                "a": make_device_settings(address=2),
                "b": make_device_settings(address=3),
                "c": make_device_settings(address=4),
                "d": make_device_settings(address=5),
            }
        )
    )
    third = worker._rebuild_task

    assert first is not None
    assert second is not None
    assert third is not None
    assert len({first, second, third}) == 3
    await asyncio.gather(first, second, third)

    assert set(worker.amplifiers) == {"a", "b", "c", "d"}
    assert worker.settings is not None
    assert set(worker.settings.devices) == {"a", "b", "c", "d"}
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_rebuild_is_serialized_on_the_registry_lock(tmp_path, monkeypatch) -> None:
    """A second rebuild waits for the first: no close or construct interleaves."""
    _GatedAmplifier.events = []
    _GatedAmplifier.close_started = asyncio.Event()
    _GatedAmplifier.close_gate = asyncio.Event()
    _GatedAmplifier.read_started = None
    _GatedAmplifier.read_gate = None
    _GatedAmplifier.in_read = False
    _GatedAmplifier.close_saw_read = []
    register_fake_driver(monkeypatch, factory=_GatedAmplifier)

    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2)}))
    _GatedAmplifier.events.clear()
    worker._startup_complete = True

    worker._apply_settings(make_settings({"a": make_device_settings(address=2), "b": make_device_settings(address=3)}))
    first = worker._rebuild_task
    assert first is not None
    await asyncio.wait_for(_GatedAmplifier.close_started.wait(), 2)

    # The first rebuild is mid-close, holding the lock.
    assert worker._registry_lock.locked() is True
    events_while_closing = list(_GatedAmplifier.events)

    worker._apply_settings(
        make_settings(
            {
                "a": make_device_settings(address=2),
                "b": make_device_settings(address=3),
                "c": make_device_settings(address=4),
            }
        )
    )
    second = worker._rebuild_task
    assert second is not None
    assert second is not first
    await asyncio.sleep(0.01)
    assert second.done() is False
    assert _GatedAmplifier.events == events_while_closing

    _GatedAmplifier.close_gate.set()
    await asyncio.gather(first, second)

    assert worker._registry_lock.locked() is False
    assert set(worker.amplifiers) == {"a", "b", "c"}
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_rebuild_stops_the_poll_task_before_closing_the_driver(tmp_path, monkeypatch) -> None:
    """A rebuild cancels and awaits a live poll read before it closes the driver."""
    _GatedAmplifier.events = []
    _GatedAmplifier.close_started = None
    _GatedAmplifier.close_gate = None
    _GatedAmplifier.read_started = asyncio.Event()
    _GatedAmplifier.read_gate = asyncio.Event()
    _GatedAmplifier.in_read = False
    _GatedAmplifier.close_saw_read = []
    register_fake_driver(monkeypatch, factory=_GatedAmplifier)

    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2)}))
    worker._startup_complete = True
    assert worker.start_monitoring("a") == ["a"]
    await asyncio.wait_for(_GatedAmplifier.read_started.wait(), 2)
    assert _GatedAmplifier.in_read is True

    # The address changes, so the registry is rebuilt while the read is frozen
    # inside ``read_data``.
    task = await _apply_runtime_settings(worker, make_settings({"a": make_device_settings(address=3)}))

    assert task is not None
    # ``close`` ran only after the cancelled read unwound, never underneath it.
    # The restarted poll task may already be inside a fresh read by now.
    assert _GatedAmplifier.close_saw_read == [False]
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_rebuild_reports_a_driver_that_fails_to_construct(tmp_path, monkeypatch, caplog) -> None:
    """A bad driver is logged and skipped; the worker and the other boards survive."""
    register_fake_driver(monkeypatch, factory=_BrokenAddressAmplifier)
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2)}))
    worker.stats["a"].reading_count = 3

    with caplog.at_level(logging.ERROR):
        task = await _apply_runtime_settings(
            worker,
            make_settings(
                {
                    "a": make_device_settings(address=2),
                    "broken": make_device_settings(address=3),
                }
            ),
        )

    assert task is not None
    assert set(worker.amplifiers) == {"a"}
    assert "broken" not in worker.monitoring
    assert worker.stats["a"].reading_count >= 3
    assert worker.restart_required is False
    messages = [record.getMessage() for record in caplog.records]
    assert any("Failed to construct amplifier 'broken'" in message for message in messages)

    # The device map the registry was built from still records the failed device,
    # so re-applying the same config is a no-op rather than another rebuild.
    repeated = make_settings(
        {
            "a": make_device_settings(address=2),
            "broken": make_device_settings(address=3),
        }
    )
    worker._apply_settings(repeated)
    assert worker._rebuild_task is task
    await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_cleanup_cancels_poll_tasks_and_closes_drivers(tmp_path) -> None:
    """The shutdown path cancels every poll task and closes each driver once."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2), "b": make_device_settings(address=3)}))
    amplifier_a = worker.amplifiers["a"]
    amplifier_b = worker.amplifiers["b"]

    assert worker.start_monitoring() == ["a", "b"]
    tasks = list(worker._poll_tasks.values())

    await worker.cleanup()

    assert worker._poll_tasks == {}
    assert worker.monitoring == {"a": False, "b": False}
    assert amplifier_a.close_calls == 1
    assert amplifier_b.close_calls == 1

    await asyncio.gather(*tasks, return_exceptions=True)
    assert all(task.cancelled() for task in tasks)


@pytest.mark.asyncio
async def test_monitoring_start_during_a_rebuild_never_orphans_a_poll_task(tmp_path, monkeypatch) -> None:
    """A start landing inside a rebuild must not leave an untracked poll loop.

    ``monitoring:start`` tasks and a second settings apply run on the same loop,
    so either can execute at any await point of ``_build_amplifiers``. A start
    that lands while the outgoing drivers are being closed must poll the new
    registry, or be absorbed by the rebuild's restore — never create a task that
    ``_poll_tasks`` no longer holds, because every stop path iterates that map
    and a task missing from it polls forever.
    """
    _GatedAmplifier.events = []
    _GatedAmplifier.close_started = asyncio.Event()
    _GatedAmplifier.close_gate = asyncio.Event()
    _GatedAmplifier.read_started = None
    _GatedAmplifier.read_gate = None
    _GatedAmplifier.in_read = False
    _GatedAmplifier.close_saw_read = []
    register_fake_driver(monkeypatch, factory=_GatedAmplifier)

    worker = _make_worker(tmp_path)
    loops: dict[str, list[asyncio.Task[None]]] = {}
    original_poll = worker._poll_amplifier

    async def recording_poll(device: str) -> None:
        task = asyncio.current_task()
        assert task is not None
        loops.setdefault(device, []).append(task)
        await original_poll(device)

    monkeypatch.setattr(worker, "_poll_amplifier", recording_poll)

    await worker._build_amplifiers(make_settings({"amp": make_device_settings(address=2, poll_interval=0.01)}))
    outgoing_amp = worker.amplifiers["amp"]
    worker._startup_complete = True
    assert worker.start_monitoring() == ["amp"]

    # Adding a device queues a rebuild, which blocks inside the close of the
    # outgoing driver — an await point on the worker's own loop.
    worker._apply_settings(
        make_settings(
            {
                "amp": make_device_settings(address=2, poll_interval=0.01),
                "added": make_device_settings(address=3, poll_interval=0.01),
            }
        )
    )
    rebuild = worker._rebuild_task
    assert rebuild is not None
    await asyncio.wait_for(_GatedAmplifier.close_started.wait(), 2)

    # A dispatched ``monitoring:start`` lands in the middle of that close.
    worker.start_monitoring()

    _GatedAmplifier.close_gate.set()
    await rebuild

    live = {device: [task for task in tasks if not task.done()] for device, tasks in loops.items()}
    assert {device: len(tasks) for device, tasks in live.items()} == {"amp": 1, "added": 1}
    monitored = {device for device, active in worker.monitoring.items() if active}
    assert monitored == set(live)
    assert set(worker._poll_tasks) == monitored

    # Stopping the plan must silence every loop, the interleaved one included:
    # the outgoing driver is only reachable through the very task that leaked.
    worker.stop_monitoring()
    await asyncio.sleep(0.02)
    reads = outgoing_amp.read_calls + worker.amplifiers["amp"].read_calls
    await asyncio.sleep(0.1)
    assert outgoing_amp.read_calls + worker.amplifiers["amp"].read_calls == reads

    await _wait_for(lambda: all(task.done() for tasks in loops.values() for task in tasks))
    assert worker._poll_tasks == {}
    assert worker.monitoring == {"amp": False, "added": False}
    await worker.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize("trigger", ["poll_enabled_flip", "monitoring_stop"])
async def test_stop_silences_the_board_after_the_switch_turns_off(tmp_path, trigger) -> None:
    """After either stop path the driver sees no further reads."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"amp": make_device_settings(poll_interval=0.01)}))
    worker._startup_complete = True
    assert worker.start_monitoring() == ["amp"]
    amplifier = worker.amplifiers["amp"]
    await _wait_for(lambda: amplifier.read_calls >= 2)

    if trigger == "poll_enabled_flip":
        await _apply_runtime_settings(
            worker, make_settings({"amp": make_device_settings(poll_interval=0.01)}, poll_enabled=False)
        )
    else:
        assert worker.stop_monitoring() == ["amp"]

    reads = amplifier.read_calls
    await asyncio.sleep(0.1)
    assert amplifier.read_calls == reads
    await worker.cleanup()


@pytest.mark.asyncio
async def test_stop_then_start_without_await_restarts_the_device(tmp_path) -> None:
    """A cancelled task is forgotten at once, so an immediate restart wins.

    The done callback that drops a task's record runs later on the loop. A stop
    must therefore clear the record synchronously, or a legitimate double flip
    (stop then start, no await between) would see the cancelled task as live,
    refuse to start, and leave the device silently stopped.
    """
    worker = _make_worker(tmp_path)
    settings = make_settings({"amp": make_device_settings(address=2)})
    await worker._build_amplifiers(settings)
    worker._startup_complete = True
    assert worker.start_monitoring("amp") == ["amp"]
    first = worker._poll_tasks["amp"]

    assert worker.stop_monitoring("amp") == ["amp"]
    # The old task is cancelled but has not run its done callback yet.
    assert first.done() is False
    assert worker.start_monitoring("amp") == ["amp"]
    second = worker._poll_tasks["amp"]
    assert second is not first

    # The old task's late callback must not evict the new record.
    await asyncio.gather(first, return_exceptions=True)
    await asyncio.sleep(0)
    assert first.cancelled() is True
    assert worker._poll_tasks["amp"] is second
    assert worker.monitoring["amp"] is True

    # The same window through the switch: false then true, no await between.
    worker._apply_settings(make_settings({"amp": make_device_settings(address=2)}, poll_enabled=False))
    worker._apply_settings(settings)
    assert worker.monitoring["amp"] is True
    assert worker._poll_tasks["amp"] is not second
    await worker.cleanup()


@pytest.mark.asyncio
async def test_stop_silences_a_loop_whose_driver_swallowed_the_cancellation(tmp_path, monkeypatch) -> None:
    """A cancellation turned into a read error must not keep the loop polling.

    pymodbus converts a cancellation that lands inside an outstanding request
    into ``ModbusIOException("Request cancelled outside library.")``. The fake
    driver reproduces that deterministically: the cancelled read raises a plain
    ``Exception``. The stop still wins because ``_poll_tasks`` no longer holds
    the loop, so the loop exits at its next ownership check.
    """
    register_fake_driver(monkeypatch, factory=_CancelSwallowingAmplifier)
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"amp": make_device_settings(poll_interval=0.005)}))
    worker._startup_complete = True
    amplifier = worker.amplifiers["amp"]
    assert worker.start_monitoring("amp") == ["amp"]
    task = worker._poll_tasks["amp"]
    await _wait_for(lambda: len(amplifier.read_tasks) == 1)

    try:
        assert worker.stop_monitoring("amp") == ["amp"]
        reads_at_stop = amplifier.read_calls

        # Enough time for the loop to finish its error branch, sleep one
        # interval and reach another read, if it were still polling.
        await asyncio.sleep(0.1)

        assert amplifier.read_calls == reads_at_stop
        assert task.done() is True
    finally:
        await _drain_poll_task(amplifier, task)
        await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_immediate_stop_then_start_leaves_one_read_timeline(tmp_path, monkeypatch) -> None:
    """Stop then start with no await leaves one live loop and one read timeline.

    The old loop is cancelled inside its read, where the fake turns the
    cancellation into an ordinary error; without an ownership check it would
    wake, poll again, and double the read timeline. Its one in-flight read is
    the last read it may make.
    """
    register_fake_driver(monkeypatch, factory=_CancelSwallowingAmplifier)
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"amp": make_device_settings(poll_interval=0.005)}))
    worker._startup_complete = True
    amplifier = worker.amplifiers["amp"]
    assert worker.start_monitoring("amp") == ["amp"]
    first = worker._poll_tasks["amp"]
    await _wait_for(lambda: len(amplifier.read_tasks) == 1)

    try:
        assert worker.stop_monitoring("amp") == ["amp"]
        assert worker.start_monitoring("amp") == ["amp"]
        second = worker._poll_tasks["amp"]
        assert second is not first

        # The retired loop reports the error and exits at the ownership check;
        # only its in-flight read appears in the timeline.
        await asyncio.wait_for(asyncio.shield(first), 2)
        assert first.done() is True
        assert amplifier.read_tasks.count(first) == 1

        # Let the new loop run; every further read belongs to it alone.
        reads_before = amplifier.read_calls
        amplifier.gate.set()
        await _wait_for(lambda: amplifier.read_calls >= reads_before + 2)
        assert set(amplifier.read_tasks[reads_before:]) == {second}
    finally:
        await _drain_poll_task(amplifier, first)
        await worker.close_amplifiers()


@pytest.mark.asyncio
async def test_cancel_poll_tasks_leaves_no_live_task_for_the_device(tmp_path, monkeypatch) -> None:
    """``_cancel_poll_tasks`` returns only once the retired loop is dead."""
    register_fake_driver(monkeypatch, factory=_CancelSwallowingAmplifier)
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"amp": make_device_settings(poll_interval=0.005)}))
    worker._startup_complete = True
    assert worker.start_monitoring("amp") == ["amp"]
    amplifier = worker.amplifiers["amp"]
    task = worker._poll_tasks["amp"]
    await _wait_for(lambda: len(amplifier.read_tasks) == 1)

    try:
        await worker._cancel_poll_tasks()

        assert task.done() is True
        assert worker._poll_tasks == {}
        assert worker.monitoring == {"amp": False}
        reads_at_stop = amplifier.read_calls
        await asyncio.sleep(0.05)
        assert amplifier.read_calls == reads_at_stop
    finally:
        await _drain_poll_task(amplifier, task)
        await worker.close_amplifiers()


# ---------------------------------------------------------------------------
# Startup relay-state restore
# ---------------------------------------------------------------------------


def _with_state(amplifier, **overrides):
    """Replace fields on the fake's snapshot without touching its live attributes."""
    amplifier.state = msgspec.structs.replace(amplifier.state, **overrides)
    return amplifier.state


@pytest.mark.asyncio
async def test_startup_restore_disables_bias_and_compensation_then_applies_source(tmp_path, caplog) -> None:
    """A cold start opens both enabling relays before switching the selector."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    state = _with_state(
        amplifier,
        bias_compensation_source=BiasCompensationSource.MANUAL,
        dc_bias_enabled=True,
        input_compensation_enabled=True,
    )

    with caplog.at_level(logging.INFO):
        restored = await worker._apply_restore("preamp", state)

    assert amplifier.control_calls == [
        ("set_dc_bias", False),
        ("set_input_compensation", False),
        ("set_bias_compensation_source", BiasCompensationSource.DAC),
    ]
    assert amplifier.select_feedback_resistor_calls == []
    assert amplifier.set_boost_gain_calls == []
    assert restored.bias_compensation_source is BiasCompensationSource.DAC
    assert restored.dc_bias_enabled is False
    assert restored.input_compensation_enabled is False
    assert worker._restore_pending == {}
    messages = [record.getMessage() for record in caplog.records]
    assert (
        "Startup relay state applied for amplifier 'preamp': dc_bias on->off, input_compensation on->off, source manual->dac"
    ) in messages


@pytest.mark.asyncio
async def test_startup_restore_is_idempotent_when_the_board_already_matches(tmp_path, caplog) -> None:
    """A board already in the safe state costs zero writes and zero extra reads."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]

    with caplog.at_level(logging.INFO):
        restored = await worker._apply_restore("preamp", amplifier.state)

    assert amplifier.control_calls == []
    assert amplifier.read_calls == 1
    assert restored is amplifier.state
    assert worker._restore_pending == {}
    messages = [record.getMessage() for record in caplog.records]
    assert "Startup relay state for amplifier 'preamp' already matches config" in messages


@pytest.mark.asyncio
async def test_startup_restore_runs_once_per_generation_after_reconnect(tmp_path, caplog) -> None:
    """Consuming the pending scope makes a later contact a pure read."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    _with_state(
        amplifier,
        bias_compensation_source=BiasCompensationSource.MANUAL,
        dc_bias_enabled=True,
        input_compensation_enabled=True,
    )

    with caplog.at_level(logging.INFO):
        await worker._apply_restore("preamp", amplifier.state)
        # A reconnect reports the power-on state again; without a pending scope
        # the worker must not re-disable the operator's bias.
        _with_state(
            amplifier,
            bias_compensation_source=BiasCompensationSource.MANUAL,
            dc_bias_enabled=True,
            input_compensation_enabled=True,
        )
        await worker._apply_restore("preamp", amplifier.state)

    assert amplifier.control_calls == [
        ("set_dc_bias", False),
        ("set_input_compensation", False),
        ("set_bias_compensation_source", BiasCompensationSource.DAC),
    ]
    applied = [record.getMessage() for record in caplog.records if "Startup relay state applied" in record.getMessage()]
    assert len(applied) == 1


@pytest.mark.asyncio
async def test_startup_restore_keeps_pending_when_the_read_fails(tmp_path) -> None:
    """A failed contact leaves the scope pending for the next successful one."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    amplifier.read_exc = RuntimeError("bus down")

    await worker._restore_unpolled(["preamp"])

    assert worker._restore_pending == {"preamp": _RestoreScope.FULL}
    assert worker.stats["preamp"].error_count == 1
    assert worker.stats["preamp"].last_error == "bus down"
    assert amplifier.read_calls == 1

    amplifier.read_exc = None
    await worker._restore_unpolled(["preamp"])

    assert worker._restore_pending == {}
    assert amplifier.read_calls == 3
    assert worker.stats["preamp"].last_error is None


@pytest.mark.asyncio
async def test_startup_restore_warns_and_retries_a_failed_write(tmp_path, caplog) -> None:
    """A relay transition failure is contained and counted per generation."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    _with_state(amplifier, bias_compensation_source=BiasCompensationSource.MANUAL)
    amplifier.control_exc = RuntimeError("relay stuck")

    with caplog.at_level(logging.WARNING):
        await worker._apply_restore("preamp", amplifier.state)
        await worker._apply_restore("preamp", amplifier.state)

    assert worker._restore_pending == {"preamp": _RestoreScope.FULL}
    assert worker.stats["preamp"].error_count == 2
    assert worker.stats["preamp"].last_error == "relay stuck"
    messages = [record.getMessage() for record in caplog.records]
    assert "Failed to restore startup relay state for amplifier 'preamp' (attempt 1/3): relay stuck" in messages
    assert "Failed to restore startup relay state for amplifier 'preamp' (attempt 2/3): relay stuck" in messages


@pytest.mark.asyncio
async def test_startup_restore_keeps_retrying_after_the_attempt_limit(tmp_path, caplog) -> None:
    """The cap logs once at ERROR, then retries quietly without inflating errors."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    _with_state(amplifier, bias_compensation_source=BiasCompensationSource.MANUAL)
    amplifier.control_exc = RuntimeError("relay stuck")

    with caplog.at_level(logging.DEBUG):
        for _ in range(RESTORE_MAX_ATTEMPTS + 2):
            await worker._apply_restore("preamp", amplifier.state)

    assert worker._restore_pending == {"preamp": _RestoreScope.FULL}
    assert worker._restore_attempts == {"preamp": RESTORE_MAX_ATTEMPTS + 2}
    stats = worker.stats["preamp"]
    assert stats.error_count == RESTORE_MAX_ATTEMPTS
    assert stats.last_error == "relay stuck"
    records = [record for record in caplog.records if "startup relay state" in record.getMessage().lower()]
    errors = [record.getMessage() for record in records if record.levelno == logging.ERROR]
    warnings = [record.getMessage() for record in records if record.levelno == logging.WARNING]
    debugs = [record.getMessage() for record in records if record.levelno == logging.DEBUG]
    assert errors == [
        f"Startup relay state for amplifier 'preamp' reached {RESTORE_MAX_ATTEMPTS} failed attempts; "
        "continuing to retry: relay stuck"
    ]
    assert len(warnings) == RESTORE_MAX_ATTEMPTS - 1
    assert debugs == [
        f"Failed to restore startup relay state for amplifier 'preamp' (attempt {RESTORE_MAX_ATTEMPTS + 1}): relay stuck",
        f"Failed to restore startup relay state for amplifier 'preamp' (attempt {RESTORE_MAX_ATTEMPTS + 2}): relay stuck",
    ]


@pytest.mark.asyncio
async def test_rebuild_preserves_an_unconsumed_restore_scope_and_its_attempts(tmp_path) -> None:
    """A rebuild that changes no relay setting must not lose a failed FULL."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    worker._startup_complete = True
    worker._restore_pending["preamp"] = _RestoreScope.FULL
    worker._restore_attempts["preamp"] = 2

    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))

    assert worker._restore_pending == {"preamp": _RestoreScope.FULL}
    assert worker._restore_attempts == {"preamp": 2}


@pytest.mark.asyncio
async def test_startup_restore_returns_a_fresh_snapshot_after_a_failed_write(tmp_path) -> None:
    """A failed write re-reads once so the published state is not stale."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    stale = _with_state(amplifier, dc_bias_enabled=True)
    fresh = _with_state(
        amplifier,
        dc_bias_enabled=False,
        bias_compensation_source=BiasCompensationSource.MANUAL,
    )
    amplifier.control_exc = RuntimeError("relay stuck")

    restored = await worker._apply_restore("preamp", stale)

    assert restored is fresh
    assert restored.dc_bias_enabled is False
    assert restored.bias_compensation_source is BiasCompensationSource.MANUAL
    assert worker._restore_pending == {"preamp": _RestoreScope.FULL}
    assert worker.stats["preamp"].error_count == 1


@pytest.mark.parametrize(
    ("stale_bias", "fresh_bias", "expected_calls"),
    [
        (True, False, []),
        (False, True, [("set_dc_bias", False)]),
    ],
)
@pytest.mark.asyncio
async def test_startup_restore_decides_on_a_fresh_read_under_the_lock(
    tmp_path, stale_bias, fresh_bias, expected_calls
) -> None:
    """An enable flipped after the caller's read must not skew the restore."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    stale = _with_state(amplifier, dc_bias_enabled=stale_bias)
    amplifier.state = msgspec.structs.replace(amplifier.state, dc_bias_enabled=fresh_bias)

    restored = await worker._apply_restore("preamp", stale)

    assert amplifier.control_calls == expected_calls
    assert restored.dc_bias_enabled is False
    assert worker._restore_pending == {}


@pytest.mark.asyncio
async def test_source_change_does_not_downgrade_an_unconsumed_full_scope(tmp_path) -> None:
    """A selector change after a failed start keeps the enables-off duty."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings(bias_compensation_source="manual")}))
    worker._startup_complete = True
    worker._restore_pending["preamp"] = _RestoreScope.FULL
    worker._restore_attempts["preamp"] = 2

    await worker._build_amplifiers(make_settings({"preamp": make_device_settings(bias_compensation_source="dac")}))

    assert worker._restore_pending == {"preamp": _RestoreScope.FULL}
    assert worker._restore_attempts == {"preamp": 2}


@pytest.mark.asyncio
async def test_startup_restore_source_only_when_the_configured_source_changes(tmp_path) -> None:
    """A live selector change re-drives only the selector; bias stays on."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings(bias_compensation_source="manual")}))
    worker._startup_complete = True
    # The cold-start FULL was consumed; only a live change of the selector
    # remains, so the enables must be left alone.
    worker._restore_pending.clear()
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings(bias_compensation_source="dac")}))
    amplifier = worker.amplifiers["preamp"]
    state = _with_state(
        amplifier,
        bias_compensation_source=BiasCompensationSource.MANUAL,
        dc_bias_enabled=True,
        input_compensation_enabled=True,
    )

    restored = await worker._apply_restore("preamp", state)

    assert amplifier.control_calls == [("set_bias_compensation_source", BiasCompensationSource.DAC)]
    assert restored.bias_compensation_source is BiasCompensationSource.DAC
    assert restored.dc_bias_enabled is True
    assert restored.input_compensation_enabled is True


@pytest.mark.asyncio
async def test_startup_restore_ignores_unrelated_settings_changes(tmp_path) -> None:
    """A relabel is not a reason to touch a relay."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings(label="old")}))
    worker._startup_complete = True
    # The cold-start FULL was consumed by the first contact; only a fresh
    # generation can arm one again.
    worker._restore_pending.clear()
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings(label="new")}))
    amplifier = worker.amplifiers["preamp"]
    state = _with_state(
        amplifier,
        bias_compensation_source=BiasCompensationSource.MANUAL,
        dc_bias_enabled=True,
        input_compensation_enabled=True,
    )

    restored = await worker._apply_restore("preamp", state)

    assert worker._restore_pending == {}
    assert amplifier.control_calls == []
    assert restored.bias_compensation_source is BiasCompensationSource.MANUAL
    assert restored.dc_bias_enabled is True


@pytest.mark.asyncio
async def test_startup_restore_is_full_for_a_newly_added_device(tmp_path) -> None:
    """An added board gets the full safe state; the untouched board gets nothing."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"a": make_device_settings(address=2)}))
    worker._startup_complete = True
    # ``a``'s cold-start restore already happened, so the rebuild owes it nothing.
    worker._restore_pending.clear()

    await worker._build_amplifiers(
        make_settings(
            {
                "a": make_device_settings(address=2),
                "b": make_device_settings(address=4),
            }
        )
    )

    assert worker._restore_pending == {"b": _RestoreScope.FULL}


@pytest.mark.asyncio
async def test_startup_restore_warns_when_the_board_lacks_a_source_selector(tmp_path, caplog) -> None:
    """Without the selector the worker says so and still applies the safe enables."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    amplifier.capabilities = replace(
        amplifier.capabilities,
        bias_compensation_source=SelectableCapabilities(access=Access(read=True, write=False), options=()),
    )
    state = _with_state(
        amplifier,
        bias_compensation_source=BiasCompensationSource.MANUAL,
        dc_bias_enabled=True,
        input_compensation_enabled=True,
    )

    with caplog.at_level(logging.WARNING):
        restored = await worker._apply_restore("preamp", state)

    assert amplifier.control_calls == [
        ("set_dc_bias", False),
        ("set_input_compensation", False),
    ]
    assert restored.bias_compensation_source is BiasCompensationSource.MANUAL
    messages = [record.getMessage() for record in caplog.records]
    assert ("Amplifier 'preamp' does not support bias compensation source; startup relay state left unchanged") in messages


@pytest.mark.asyncio
async def test_startup_restore_writes_an_unknown_source(tmp_path, caplog) -> None:
    """An unreadable selector counts as a mismatch and is driven to config."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    state = _with_state(amplifier, bias_compensation_source=None)

    with caplog.at_level(logging.INFO):
        restored = await worker._apply_restore("preamp", state)

    assert amplifier.control_calls == [("set_bias_compensation_source", BiasCompensationSource.DAC)]
    assert restored.bias_compensation_source is BiasCompensationSource.DAC
    messages = [record.getMessage() for record in caplog.records]
    assert "Startup relay state applied for amplifier 'preamp': source unknown->dac" in messages


@pytest.mark.asyncio
async def test_poll_loop_applies_startup_restore_before_publishing(tmp_path, monkeypatch) -> None:
    """The published reading and stats describe the board after the restore."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    _with_state(
        amplifier,
        bias_compensation_source=BiasCompensationSource.MANUAL,
        dc_bias_enabled=True,
        input_compensation_enabled=True,
    )
    client = _FakeClient()
    monkeypatch.setattr(worker, "_client", client)

    async def cancel_after_one(_delay: float) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(worker, "_sleep", cancel_after_one)

    with pytest.raises(asyncio.CancelledError):
        await _start_recorded_poll(worker, "preamp")

    assert len(client.calls) == 1
    fields = dict(client.calls[0][1])
    assert fields[b"dc_bias_enabled"] == b"0"
    assert fields[b"input_compensation_enabled"] == b"0"
    stats = worker.stats["preamp"]
    assert stats.last_state is not None
    assert stats.last_state.bias_compensation_source is BiasCompensationSource.DAC
    assert stats.last_state.dc_bias_enabled is False
    assert stats.last_state.input_compensation_enabled is False
    assert worker._restore_pending == {}


@pytest.mark.asyncio
async def test_initialize_restores_a_device_outside_the_poll_plan_once(tmp_path, monkeypatch, caplog) -> None:
    """``poll=false`` gets one explicit restore pass instead of a poll loop."""
    from scietex.service import ValkeyWorker

    async def fake_initialize(self) -> bool:
        return True

    monkeypatch.setattr(ValkeyWorker, "initialize", fake_initialize)
    _write_config(tmp_path, make_settings({"preamp": make_device_settings(poll=False)}))
    worker = _make_worker(tmp_path)

    with caplog.at_level(logging.INFO):
        assert await worker.initialize() is True
        assert worker._restore_tasks
        await asyncio.gather(*worker._restore_tasks)

    amplifier = worker.amplifiers["preamp"]
    assert amplifier.read_calls == 2
    assert worker._restore_pending == {}
    messages = [record.getMessage() for record in caplog.records]
    assert "Startup relay state will be restored for ['preamp']" in messages
    assert "Amplifier 'preamp' is outside the poll plan; applying startup relay state once" in messages
    assert "Startup relay state for amplifier 'preamp' already matches config" in messages
    await worker.cleanup()


@pytest.mark.asyncio
async def test_poll_loop_survives_a_failed_startup_restore(tmp_path, monkeypatch) -> None:
    """A failed relay transition is a warning, not a dead poll loop."""
    worker = _make_worker(tmp_path)
    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    amplifier = worker.amplifiers["preamp"]
    _with_state(amplifier, bias_compensation_source=BiasCompensationSource.MANUAL)
    amplifier.control_exc = RuntimeError("relay stuck")

    async def cancel_after_one(_delay: float) -> None:
        raise asyncio.CancelledError

    monkeypatch.setattr(worker, "_sleep", cancel_after_one)

    with pytest.raises(asyncio.CancelledError):
        await _start_recorded_poll(worker, "preamp")

    stats = worker.stats["preamp"]
    assert stats.reading_count == 1
    assert stats.error_count == 1
    assert stats.last_error == "relay stuck"
    assert stats.last_state is not None
    assert stats.last_state.bias_compensation_source is BiasCompensationSource.MANUAL
    assert worker._restore_pending == {"preamp": _RestoreScope.FULL}


@pytest.mark.asyncio
async def test_device_lock_is_stable_across_registry_rebuilds(tmp_path) -> None:
    """The handler and the restore must always meet on the same lock object."""
    worker = _make_worker(tmp_path)
    lock = worker.device_lock("preamp")

    await worker._build_amplifiers(make_settings({"preamp": make_device_settings()}))
    assert worker.device_lock("preamp") is lock
    assert lock.locked() is False
