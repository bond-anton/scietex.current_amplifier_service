"""Current amplifier worker: a Valkey-backed service that polls and controls
current amplifier boards.

`CurrentAmplifierWorker` extends `ValkeyWorker` and drives one or more EBIC
v1.0 current-amplifier boards behind a single service-wide transport: one RS485
segment or one Modbus/TCP gateway. A board is driven by a
`scietex.hal.current_amplifier` class selected by entry point name;
the worker seeds its in-memory device registry from the service-owned
``current_amplifier.yml`` at startup and reconciles it against the framework's
merged remote-config section (the L3 ``current_amplifier`` section replaces the
YAML device map wholesale, it is never merged by device id). A ``Telemetry``
manager publishes a service snapshot every 2 s so the UI can observe the
configured/live state, and one long-lived poll task per polled device publishes
readings to a per-device Valkey stream. A runtime settings change to the device
map or the transport rebuilds the registry in place instead of asking for a
container restart.

Unlike `scietex.vfd_service.vfd_worker`, this worker has no persistent transport
to open: the EBIC driver connects the serial port or the TCP gateway once per
operation, so ``connect()`` is a documented no-op. There is therefore no
transport-open flag, no connect stage, and no reconnect branch in the poll loop
— a failed read is only a failed read, and ``_connected`` means "the recent
reads succeeded". Protocol failures are also ``OSError`` subclasses in this HAL,
so inferring a dead bus from the exception type would be wrong.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from datetime import datetime, timezone
from enum import Enum
from typing import Any, cast

import msgspec
from glide import ConnectionError as GlideConnectionError
from glide import ExpirySet, ExpiryType, RequestError
from glide import TimeoutError as GlideTimeoutError
from scietex.hal.current_amplifier.base import BiasCompensationSource
from scietex.hal.current_amplifier.base.data import AmplifierState
from scietex.hal.current_amplifier.base.protocol import CurrentAmplifierProtocol
from scietex.hal.current_amplifier.registry import ENTRY_POINT_GROUP, resolve_driver
from scietex.hal.current_amplifier.scietex.ebic.modbus.v1 import GatewayBusy
from scietex.hal.serial import ModbusSerialConnectionConfig
from scietex.service import Manager, ValkeyWorker, ValkeyWorkerConfig
from scietex.service.valkey._glide import StreamAddOptions, TrimByMaxLen

from .config import (
    CURRENT_AMPLIFIER_SECTION,
    CURRENT_AMPLIFIER_SETTINGS_DEFAULTS,
    AmplifierDeviceSettings,
    AmplifierTransportSettings,
    CurrentAmplifierServiceSettings,
    read_current_amplifier_config,
    transport_for_driver,
)
from .task_handlers import AmplifierControlHandler, MonitoringHandler
from .telemetry import TELEMETRY_INTERVAL, TELEMETRY_TTL, build_telemetry

#: Entry point group under which ``scietex.hal.current_amplifier`` advertises
#: its drivers. A board configuration stores the entry point name.
DRIVER_ENTRY_POINT_GROUP: str = ENTRY_POINT_GROUP

#: Default cap on the number of entries retained per board's readings stream.
#: The effective value comes from ``CurrentAmplifierServiceSettings.stream_maxlen``.
STREAM_MAXLEN: int = 10000

#: Default number of consecutive failed reads before a board is reported as
#: disconnected. The effective value comes from
#: ``CurrentAmplifierServiceSettings.failure_threshold``.
CONNECTED_FAILURE_THRESHOLD: int = 3

#: Cap on the poll backoff, as a multiple of ``poll_interval``. A board that
#: keeps failing must stop consuming poll slots without being abandoned.
MAX_BACKOFF_FACTOR: float = 10.0

#: Largest exponent used when doubling the poll delay. ``2**8`` already exceeds
#: ``MAX_BACKOFF_FACTOR``, so a long outage stays clamped instead of overflowing.
_MAX_BACKOFF_EXPONENT: int = 8

#: Multiplier applied to a device's poll interval to bound how long a stop waits
#: for the cancelled loop to unwind. A cancellation that lands inside a
#: pymodbus request is converted to an ordinary error, so the loop only notices
#: the popped record at its next ownership check, one iteration later.
POLL_STOP_GRACE_FACTOR: float = 2.0

#: Floor for that bound, so a short-interval device still gets real time to
#: unwind instead of a scheduler tick.
MIN_POLL_STOP_GRACE: float = 5.0

#: Grace given after a second cancellation to a loop that outlived the first
#: bound. The second cancellation lands between iterations, where asyncio
#: delivers it as a real ``CancelledError``.
SECOND_CANCEL_GRACE: float = 1.0

#: How many failed startup-relay writes log at WARNING and increment the error
#: counter. The failure that reaches this count logs once at ERROR; later
#: attempts retry at DEBUG without touching the counters. The pending scope is
#: never dropped, because the enabling relays may still be on.
RESTORE_MAX_ATTEMPTS: int = 3


class _RestoreScope(Enum):
    """How much of the startup relay state a generation still has to apply.

    ``FULL`` is a cold start or a newly added board: both enabling relays are
    forced off first and only then is the source driven to the configured
    value, so the node is disconnected before the DAC takes over.
    ``SOURCE_ONLY`` is a live change of ``bias_compensation_source`` on an
    existing board: only the selector is touched, so a running measurement
    keeps its bias.
    """

    FULL = "full"
    SOURCE_ONLY = "source_only"


def _supports(amplifier: object, path: str) -> bool:
    """Whether the driver's capability tree advertises the dotted ``path``.

    A missing capability tree or field counts as unsupported.
    """
    node: Any = amplifier
    for part in path.split("."):
        if node is None:
            return False
        node = getattr(node, part, None)
    return bool(node)


class AmplifierStats(msgspec.Struct):
    """Per-board counters accumulated by the poll loop.

    Mutable (no ``frozen=True``): the poll loop updates the fields in place.
    """

    reading_count: int = 0
    error_count: int = 0
    last_state: AmplifierState | None = None
    last_reading_at: datetime | None = None
    last_error: str | None = None
    # Consecutive failed reads since the last success. A single bus glitch must
    # not flip the board to disconnected, so the poll loop only clears
    # `_connected` once this reaches the configured failure threshold; past that
    # threshold the streak also drives the poll backoff.
    consecutive_failures: int = 0


def _accepts_keyword(driver: type, name: str) -> bool:
    """Whether ``driver.__init__`` accepts a keyword argument called ``name``.

    Drivers differ in what they take: the EBIC v1.0 driver accepts
    ``relay_settle_s`` as a constructor-only knob, while a future driver may
    not. Passing it unconditionally would make that driver's constructor raise
    ``TypeError`` and the whole board registry fail to build, so the worker
    asks first.

    A driver that declares ``**kwargs`` accepts anything, which is why the
    variadic check comes before the named-parameter check.

    Args:
        driver: The resolved driver class.
        name: The keyword argument name to look for.

    Returns:
        bool: ``True`` when the constructor can be called with ``name=...``.
    """
    try:
        parameters = inspect.signature(driver.__init__).parameters.values()
    except (TypeError, ValueError):
        # A C-level or otherwise uninspectable constructor: assume it does not
        # take the optional keyword rather than risk a TypeError at build time.
        return False
    return any(
        parameter.kind is inspect.Parameter.VAR_KEYWORD
        or (parameter.name == name and parameter.kind is not inspect.Parameter.POSITIONAL_ONLY)
        for parameter in parameters
    )


def _consume_task_outcome(task: asyncio.Task[None]) -> None:
    """Retrieve a finished task's exception so asyncio does not report it as lost.

    A stop does not care how the loop ended: one that died from a read error is
    as dead as one that was cancelled. ``exception()`` raises
    ``CancelledError`` for a cancelled task, which is why that case is excluded.
    """
    if task.done() and not task.cancelled():
        task.exception()


class CurrentAmplifierWorker(ValkeyWorker):
    """A `ValkeyWorker` that polls and controls one or more current amplifier boards.

    Settings resolve through the framework's four-layer merge: constructor
    default (L0) < ``current_amplifier.yml`` bootstrap patch (L1, read directly
    here) < framework ``config.yml`` snapshot (L2) < remote
    ``current_amplifier`` section (L3). The section is registered with
    ``bootstrap=None``, so L1 never enters the framework's layer stack; the
    worker reads the YAML itself to seed the initial registry and then
    reconciles against the merged section after ``super().initialize()``. The
    merged ``devices`` map replaces the YAML map entirely — it is not merged by
    device id.

    A device is polled by one long-lived task; it is never connected during
    startup, so an offline board does not block the service. A runtime change to
    the device map or the transport rebuilds the registry in place: poll tasks
    are stopped before their drivers are closed, and the rebuild is serialised
    on ``_registry_lock`` so concurrent applies cannot interleave. Monitoring
    starts by itself at boot when ``poll_enabled`` is true, so a restarted
    container does not publish all-null telemetry until an operator presses
    "start".
    """

    def __init__(self, config: ValkeyWorkerConfig | None = None, *, client_factory=None, theme=None) -> None:
        super().__init__(config, client_factory=client_factory, theme=theme)
        self._settings: CurrentAmplifierServiceSettings | None = None
        # The last ``poll_enabled`` value the hook applied. A runtime flip is an
        # action (start/stop the poll plan), not a field the poll loop re-reads,
        # so the previous value must survive the store of the settings that
        # replace it. ``None`` until settings are first applied.
        self._applied_poll_enabled: bool | None = None
        # One-shot: the rebuild scheduled by this apply must start the whole
        # permitted poll plan, not only what was running before. Set only when
        # the apply both flips ``poll_enabled`` on and changes the registry; a
        # plain flip is already reconciled by the hook, and an unrelated rebuild
        # must leave manually stopped devices stopped.
        self._poll_flip_start_pending: bool = False
        self._amplifiers: dict[str, CurrentAmplifierProtocol] = {}
        self._amplifier_settings: dict[str, AmplifierDeviceSettings] = {}
        # The single record of the poll plan: a device is monitored exactly while
        # its live task is here. ``monitoring`` derives from it rather than from
        # a parallel flag dict, so the reported state cannot drift from the tasks
        # that actually exist.
        self._poll_tasks: dict[str, asyncio.Task[None]] = {}
        self._connected: dict[str, bool] = {}
        self._stats: dict[str, AmplifierStats] = {}
        # The transport and device map the live registry was built from. Kept
        # apart from ``_settings`` because the settings hook stores the incoming
        # settings before the rebuild that applies them runs. The device map
        # includes a device whose driver failed to construct; comparing against
        # the constructed subset would make every later apply look like a change
        # and re-run the rebuild.
        self._registry_transport: AmplifierTransportSettings | None = None
        self._registry_devices: dict[str, AmplifierDeviceSettings] = {}
        # Serialises rebuilds. The config hook only schedules a rebuild and
        # returns, so a second apply can schedule a second rebuild while the
        # first is still closing and constructing drivers; without the lock the
        # two would interleave and corrupt the registry.
        self._registry_lock = asyncio.Lock()
        # ``_rebuild_task`` is the newest rebuild handle, for a caller that wants
        # to await it. The set carries every rebuild still scheduled or running,
        # so shutdown can cancel one that a later apply has superseded.
        self._rebuild_task: asyncio.Task[None] | None = None
        self._rebuild_tasks: set[asyncio.Task[None]] = set()
        # Startup relay restoration, armed per registry generation. A pending
        # scope is consumed by the first successful contact with the board: the
        # poll loop applies it after a read, while a board outside the poll plan
        # gets one one-shot task. ``_restore_attempts`` counts failed writes in
        # that generation; it never drops the pending scope, and past
        # ``RESTORE_MAX_ATTEMPTS`` retries continue silently at DEBUG so a
        # permanently failing board does not warn or inflate its error counter
        # at the poll rate.
        self._restore_pending: dict[str, _RestoreScope] = {}
        self._restore_attempts: dict[str, int] = {}
        self._restore_tasks: set[asyncio.Task[None]] = set()
        # One lock per device id, shared by the poll loop's restore and the
        # control handler. It serialises a command's write+read-back against the
        # startup restore so the two cannot interleave relay transitions. It is
        # never replaced (only lazily created), so a handler that looked a lock
        # up keeps holding the same object across registry rebuilds.
        self._device_locks: dict[str, asyncio.Lock] = {}
        # Startup guard: the config apply hook runs both during
        # ``super().initialize()`` (L2/L3 delivery, where ``initialize`` itself
        # builds the registry) and at runtime (where a device-map or transport
        # change is applied by a rebuild). False until ``initialize`` returns.
        self._startup_complete: bool = False
        self._restart_required: bool = False
        # Telemetry encoding is done with an encoder owned here (the framework's
        # ``__encoder`` is private), and the key is resolved once at
        # construction.
        self._telemetry_encoder = msgspec.msgpack.Encoder()
        self._telemetry_key = f"scietex:{self.service_name}:{self.instance_id}:telemetry"
        self.register_config_settings(
            CURRENT_AMPLIFIER_SECTION,
            CurrentAmplifierServiceSettings,
            apply=self._apply_settings,
            defaults=CURRENT_AMPLIFIER_SETTINGS_DEFAULTS,
            # bootstrap=None is deliberate: the worker reads the YAML itself and
            # seeds L0 from it, so L1 never enters the layer stack and the
            # remote L3 config cleanly replaces it (see config.py module
            # docstring).
            bootstrap=None,
        )
        # Control-lane monitoring switch and data-lane board commands. Both
        # handlers receive the worker by constructor injection: the handler
        # context carries no worker reference.
        self.add_task_handler(MonitoringHandler, worker=self)
        self.add_task_handler(AmplifierControlHandler, worker=self)

    @property
    def amplifiers(self) -> dict[str, CurrentAmplifierProtocol]:
        """The live board registry keyed by device id (the dict itself, not a copy).

        Mutating callers share the worker's registry; read-only consumers should
        iterate without changing it.
        """
        return self._amplifiers

    @property
    def amplifier_settings(self) -> dict[str, AmplifierDeviceSettings]:
        """The per-device settings the registry was built from, keyed by device id."""
        return self._amplifier_settings

    @property
    def monitoring(self) -> dict[str, bool]:
        """Per-device poll-loop activity: True while a poll task is running.

        Derived from ``_poll_tasks``, never stored: a task that ends — cancelled
        or crashed — stops counting at once, and no device can report monitoring
        without a task behind it.
        """
        return {device: self._live_poll_task(device) is not None for device in self._amplifiers}

    @property
    def connected(self) -> dict[str, bool]:
        """Per-device read state tracked by the poll loop."""
        return self._connected

    @property
    def stats(self) -> dict[str, AmplifierStats]:
        """Per-device counters accumulated by the poll loop."""
        return self._stats

    @property
    def restart_required(self) -> bool:
        """Whether a runtime change could not be applied and needs a restart.

        A device-map or transport change is applied by rebuilding the registry,
        so this stays `False` unless that rebuild failed as a whole.
        """
        return self._restart_required

    @property
    def settings(self) -> CurrentAmplifierServiceSettings | None:
        """The effective service settings, or `None` before the first apply.

        The transport is service-wide, so consumers that render an endpoint or a
        transport kind read it from here rather than from per-device settings.
        """
        return self._settings

    def device_lock(self, device: str) -> asyncio.Lock:
        """The lock serialising relay writes for one device.

        Both the startup restore and the control handler take it around their
        write sequence, always before the HAL's own ``_write_lock``. The same
        object is returned for the same id and is never replaced, so a caller
        may hold a reference across a registry rebuild.
        """
        lock = self._device_locks.get(device)
        if lock is None:
            lock = asyncio.Lock()
            self._device_locks[device] = lock
        return lock

    def _failure_threshold(self) -> int:
        """Consecutive failed reads before a board is reported as disconnected.

        Falls back to the module default before settings are applied, so a poll
        task that starts early still has a usable bound.
        """
        settings = self._settings
        return settings.failure_threshold if settings is not None else CONNECTED_FAILURE_THRESHOLD

    def _stream_maxlen(self) -> int:
        """Entries retained per board's readings stream.

        Falls back to the module default before settings are applied.
        """
        settings = self._settings
        return settings.stream_maxlen if settings is not None else STREAM_MAXLEN

    async def initialize(self) -> bool:
        """Seed the registry from the YAML, then reconcile against the merged settings.

        The service-owned YAML is read before ``super().initialize()`` so the
        registry is populated even when no remote config exists; the merged
        section read back afterwards replaces it wholesale when it differs. A
        bad YAML or a board that fails to resolve/construct fails startup: a
        half-working registry must not run.

        Returns:
            `True` if the framework initialized and the registry is built;
            `False` on any configuration or startup failure.
        """
        self._startup_complete = False
        try:
            raw = read_current_amplifier_config(self.conf_dir)
        except RuntimeError as exc:
            self.logger.error("Failed to read current amplifier configuration: %s", exc)
            return False
        try:
            settings = msgspec.convert(raw, CurrentAmplifierServiceSettings)
        except (msgspec.ValidationError, ValueError) as exc:
            self.logger.error("Invalid current amplifier configuration: %s", exc)
            return False
        try:
            await self._build_amplifiers(settings)
        except ValueError as exc:
            self.logger.error("Failed to build current amplifier registry: %s", exc)
            return False

        if not await super().initialize():
            return False

        resolved = self.current_config_settings(CURRENT_AMPLIFIER_SECTION)
        if resolved is not None:
            resolved_settings = cast(CurrentAmplifierServiceSettings, resolved)
            if resolved_settings != settings:
                # L3 wins wholesale: the merged ``devices`` map replaces the
                # YAML-seeded map entirely, it is not merged by device id.
                self._apply_settings(resolved_settings)
                try:
                    await self._build_amplifiers(resolved_settings)
                except ValueError as exc:
                    self.logger.error("Failed to rebuild current amplifier registry from merged settings: %s", exc)
                    return False

        self._startup_complete = True
        self.logger.info("Current amplifier service started: %d device(s)", len(self._amplifiers))
        # Telemetry that is all-null until an operator presses "start" is
        # indistinguishable from a fault, so a boot with polling enabled
        # resumes the poll plan by itself. ``start_monitoring`` still honours
        # the per-device ``poll`` flag, and ``poll_enabled=false`` stays the
        # explicit "manual only" mode.
        if self._settings is not None and self._settings.poll_enabled:
            resumed = self.start_monitoring(None)
            if resumed:
                self.logger.info("monitoring resumed for %s", sorted(resumed))
        # A board outside the poll plan (``poll=false`` or ``poll_enabled=false``)
        # is never contacted by a loop, so its startup restore needs one explicit
        # pass. Polled boards consume their pending scope on the first read.
        pending = sorted(self._restore_pending)
        if pending:
            self.logger.info("Startup relay state will be restored for %s", pending)
        unpolled = [device for device in pending if self._live_poll_task(device) is None]
        if unpolled:
            self._schedule_restore_unpolled(unpolled)
        return True

    async def cleanup(self) -> None:
        """Cancel poll tasks and close boards, then the framework resources."""
        await self._cancel_rebuild()
        await self.close_amplifiers()
        await super().cleanup()

    async def _cancel_rebuild(self) -> None:
        """Cancel scheduled and running rebuilds so shutdown cannot resurrect boards."""
        tasks = [task for task in self._rebuild_tasks if not task.done()]
        for task in tasks:
            task.cancel()
        self._rebuild_tasks.clear()
        self._rebuild_task = None
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _cancel_restore_tasks(self) -> None:
        """Cancel one-shot restore passes of the current or a retired generation."""
        tasks = [task for task in self._restore_tasks if not task.done()]
        for task in tasks:
            task.cancel()
        self._restore_tasks.clear()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _build_amplifiers(
        self,
        settings: CurrentAmplifierServiceSettings,
        *,
        tolerate_failures: bool = False,
        adopt_settings: bool = True,
    ) -> None:
        """(Re)build the board registry from the given settings.

        The replacement registry is constructed first and swapped in with no
        await in between, so a failure leaves the live registry untouched and no
        code path can observe — or start a poll task against — a half-built one.
        The outgoing poll tasks are cancelled and awaited before their drivers are
        closed, so no close races a live read. A start that lands from the event
        loop while the old drivers close records its task against the new
        registry; the rebuild's monitoring restore is idempotent and keeps it.

        Every registry dict is keyed by the device id, which is also the
        readings-stream key segment.

        Args:
            settings: The authoritative settings to build from.
            tolerate_failures: Log a device whose driver cannot be constructed
                and keep the rest of the registry. A runtime rebuild uses this
                so one bad device cannot take the worker down; startup stays
                strict, because a half-working registry must not run.
            adopt_settings: Store ``settings`` as the effective settings. A
                runtime rebuild passes ``False``: ``_apply_settings`` already
                stored the newest apply, which a rebuild that ran late must not
                overwrite with the older snapshot it built.

        Raises:
            ValueError: On a driver whose family contradicts the transport,
                invalid serial settings, an unresolvable driver, or an instance
                that does not satisfy `CurrentAmplifierProtocol`. Only with
                ``tolerate_failures=False``; otherwise the device is skipped.
        """
        amplifiers: dict[str, CurrentAmplifierProtocol] = {}
        amplifier_settings: dict[str, AmplifierDeviceSettings] = {}
        stats: dict[str, AmplifierStats] = {}
        try:
            for device_id, device in settings.devices.items():
                try:
                    amplifier = self._create_amplifier(device_id, device, settings.transport)
                except Exception as exc:
                    if not tolerate_failures:
                        raise
                    # A failed driver must degrade to "that device is missing"
                    # rather than aborting the rebuild: the surviving boards keep
                    # polling and the operator sees one ERROR per bad device.
                    self.logger.error("Failed to construct amplifier %r: %s", device_id, exc)
                    continue

                amplifiers[device_id] = amplifier
                amplifier_settings[device_id] = device
                stats[device_id] = AmplifierStats()
        except Exception:
            # The live registry was not touched, but the drivers built so far
            # are unreachable: close them rather than leak them to the failure.
            for device_id, amplifier in amplifiers.items():
                try:
                    await amplifier.close()
                except Exception as exc:
                    self.logger.warning("Failed to close amplifier %r: %s", device_id, exc)
            raise

        # Arm the startup restore for this generation. A cold start or a newly
        # added board gets the full safe state; a live change of the selector
        # alone only re-drives the selector, so a running measurement keeps its
        # bias. Any other settings change (a relabel, a poll interval) must not
        # touch a relay at all, which is why it assigns no new scope — but an
        # unconsumed scope from the previous generation is carried over, so a
        # failed restore does not silently lose the "enables off" guarantee
        # across a rebuild. The carried failure count survives too, keeping the
        # attempt cap tied to the generation rather than to a rebuild.
        if self._startup_complete:
            previous_settings = self._amplifier_settings
            previous_pending = self._restore_pending
            previous_attempts = self._restore_attempts
            restore_pending: dict[str, _RestoreScope] = {}
            restore_attempts: dict[str, int] = {}
            for device_id, device in amplifier_settings.items():
                previous = previous_settings.get(device_id)
                if previous is None:
                    restore_pending[device_id] = _RestoreScope.FULL
                elif previous.bias_compensation_source != device.bias_compensation_source:
                    # A source change must not downgrade an unconsumed FULL:
                    # the enables may still be on, so keep the full safe state
                    # and its failure history. Without a pending FULL the
                    # selector alone is touched, as before.
                    if previous_pending.get(device_id) is _RestoreScope.FULL:
                        restore_pending[device_id] = _RestoreScope.FULL
                        if device_id in previous_attempts:
                            restore_attempts[device_id] = previous_attempts[device_id]
                    else:
                        restore_pending[device_id] = _RestoreScope.SOURCE_ONLY
                elif device_id in previous_pending:
                    restore_pending[device_id] = previous_pending[device_id]
                    if device_id in previous_attempts:
                        restore_attempts[device_id] = previous_attempts[device_id]
        else:
            restore_pending = {device_id: _RestoreScope.FULL for device_id in amplifier_settings}
            restore_attempts = {}
        await self._cancel_restore_tasks()

        # Detach without yielding: the records and the registry change in one
        # synchronous step, so a poll task created from here on belongs to the
        # new registry and can never be overwritten by the restore below. The
        # detached tasks are awaited after the swap; their records are gone, so
        # a loop that swallowed the cancellation exits at its ownership check.
        retiring = self._detach_poll_tasks()
        retired = list(self._amplifiers.items())
        self._amplifiers = amplifiers
        self._amplifier_settings = amplifier_settings
        self._connected = {device_id: False for device_id in amplifiers}
        self._stats = stats
        self._restore_pending = restore_pending
        self._restore_attempts = restore_attempts
        # Startup adopts the settings it builds from, so the poll loop reads the
        # failure threshold and the stream retention from here rather than from
        # the module defaults.
        if adopt_settings:
            self._settings = settings
        self._registry_transport = settings.transport
        self._registry_devices = dict(settings.devices)

        if retiring:
            await self._await_poll_tasks(retiring)
        for device_id, amplifier in retired:
            try:
                await amplifier.close()
            except Exception as exc:
                self.logger.warning("Failed to close amplifier %r: %s", device_id, exc)

    def _create_amplifier(
        self, device_id: str, device: AmplifierDeviceSettings, transport: AmplifierTransportSettings
    ) -> CurrentAmplifierProtocol:
        """Instantiate one device's driver from its settings.

        Raises:
            ValueError: If the driver family contradicts the transport, the
                driver cannot be resolved, or the instance does not satisfy
                `CurrentAmplifierProtocol`.
        """
        driver = resolve_driver(device.driver)
        # The transport decides the constructor shape: the serial driver takes
        # a connection config, the TCP driver takes the gateway endpoint. The
        # driver family is re-checked against the transport here, before any
        # instance is created, so a settings object built outside the
        # validated config path cannot put a TCP driver on a serial segment.
        kwargs = self._driver_kwargs(device_id, device, transport)
        # Only pass the settle delay when configured and when the driver
        # takes it: a driver that declares no such parameter would raise
        # TypeError on construction.
        if device.relay_settle_s is not None:
            if _accepts_keyword(driver, "relay_settle_s"):
                kwargs["relay_settle_s"] = device.relay_settle_s
            else:
                self.logger.warning(
                    "Driver %r for amplifier %r does not accept relay_settle_s; "
                    "the configured %s s is ignored and the driver keeps its own default.",
                    device.driver,
                    device_id,
                    device.relay_settle_s,
                )
        amplifier = cast(Any, driver)(**kwargs)
        if not isinstance(amplifier, CurrentAmplifierProtocol):
            raise ValueError(f"Driver {device.driver!r} for amplifier {device_id!r} is not a CurrentAmplifierProtocol")
        return amplifier

    def _driver_kwargs(
        self, device_id: str, device: AmplifierDeviceSettings, transport: AmplifierTransportSettings
    ) -> dict[str, Any]:
        """Build one device's driver constructor keyword arguments.

        The service-wide transport decides the shape: an ``rs485`` segment passes
        one serial connection config as ``con_params``, a ``tcp`` gateway passes
        ``host``/``tcp_port`` as ``port`` plus ``tcp_timeout``/``tcp_retries`` as
        ``timeout``/``retries``. The driver family is checked against the
        transport kind first, so a mismatch fails before any driver is
        instantiated. The driver's ``label`` is logging-only, so a device without
        one falls back to its id.

        Raises:
            ValueError: If the driver family contradicts the transport kind, or
                if the transport for that kind is incomplete.
        """
        driver_transport = transport_for_driver(device.driver)
        if driver_transport is not None and driver_transport != transport.kind:
            raise ValueError(
                f"device {device_id!r}: driver {device.driver!r} is a {driver_transport} driver "
                f"but transport kind is {transport.kind!r}"
            )
        label = device.label or device_id
        if transport.kind == "tcp":
            return {
                "host": transport.host,
                "port": transport.tcp_port,
                "address": device.address,
                "label": label,
                "timeout": transport.tcp_timeout,
                "retries": transport.tcp_retries,
                "logger": self.logger,
            }
        return {
            "con_params": self._connection_config(device_id, transport),
            "address": device.address,
            "label": label,
            "logger": self.logger,
        }

    def _connection_config(self, device_id: str, transport: AmplifierTransportSettings) -> ModbusSerialConnectionConfig:
        """Build the serial connection config for the service's RS485 segment.

        The serial model validates its own field domains (baud rate, parity,
        framer, stop bits) and raises `ValueError` for an unsupported value;
        that error is re-raised with the device id so a bad config names the
        device instead of failing anonymously. ``stopbits`` is a float, while the
        serial model accepts only integer stop-bit counts and rejects an
        integral float as the wrong type, so an integral value is narrowed back
        to `int` first.

        ``write_timeout``/``inter_byte_timeout`` are only forwarded when set.
        The installed `scietex.hal.serial` may not carry them on its Modbus
        config (this release accepts them as unused kwargs and drops them), so
        the built config is checked field by field: a value the HAL could not
        retain raises a `ValueError` naming the field instead of silently
        configuring a timeout that never takes effect.
        """
        stopbits = int(transport.stopbits) if float(transport.stopbits).is_integer() else transport.stopbits
        optional: dict[str, float] = {}
        if transport.write_timeout is not None:
            optional["write_timeout"] = transport.write_timeout
        if transport.inter_byte_timeout is not None:
            optional["inter_byte_timeout"] = transport.inter_byte_timeout
        try:
            config = ModbusSerialConnectionConfig(
                port=transport.port,
                baudrate=transport.baudrate,
                bytesize=transport.bytesize,
                parity=transport.parity,
                stopbits=stopbits,
                timeout=transport.timeout,
                framer=transport.framer,
                **optional,
            )
        except TypeError as exc:
            field = next((name for name in optional if name in str(exc)), None)
            if field is None:
                raise ValueError(f"device {device_id!r}: invalid serial settings: {exc}") from exc
            raise ValueError(
                f"device {device_id!r}: the installed scietex.hal.serial does not accept transport.{field}: {exc}"
            ) from exc
        except ValueError as exc:
            raise ValueError(f"device {device_id!r}: invalid serial settings: {exc}") from exc

        for field, value in optional.items():
            if getattr(config, field, None) != value:
                raise ValueError(
                    f"device {device_id!r}: the installed scietex.hal.serial does not honour "
                    f"transport.{field} on its Modbus serial config"
                )
        return config

    async def close_amplifiers(self) -> None:
        """Cancel all poll tasks and close every board, swallowing close errors.

        Used by ``cleanup``. Poll tasks and one-shot restore passes are cancelled
        and their death is awaited before the drivers close, so no close races a
        live read; a close error is logged and swallowed so a teardown failure
        never aborts shutdown.
        """
        await self._cancel_restore_tasks()
        await self._cancel_poll_tasks()
        for device, amplifier in list(self._amplifiers.items()):
            try:
                await amplifier.close()
            except Exception as exc:
                self.logger.warning("Failed to close amplifier %r: %s", device, exc)

    def _detach_poll_tasks(self) -> list[tuple[str, asyncio.Task[None], float]]:
        """Cancel and forget every recorded poll task, returning them to await.

        Synchronous on purpose: popping the records, cancelling the tasks and
        marking the devices disconnected happen without a yield, so no caller
        can observe a task that is still recorded but no longer owned, or a
        record pointing at a task about to be replaced. The popped record is
        also what makes a loop that swallowed the cancellation exit at its next
        ownership check.

        Each entry carries the device id and the bounded grace derived from
        that device's poll interval, ready for ``_await_poll_tasks``.
        """
        retiring: list[tuple[str, asyncio.Task[None], float]] = []
        for device, task in list(self._poll_tasks.items()):
            if device in self._connected:
                self._connected[device] = False
            if task.done():
                continue
            settings = self._amplifier_settings.get(device)
            interval = settings.poll_interval if settings is not None else 0.0
            timeout = max(POLL_STOP_GRACE_FACTOR * interval, MIN_POLL_STOP_GRACE)
            task.cancel()
            retiring.append((device, task, timeout))
        self._poll_tasks.clear()
        return retiring

    async def _cancel_poll_tasks(self) -> None:
        """Stop every poll task and confirm that each one actually died.

        ``cancel()`` alone is not a sound stop primitive: a library may convert
        the cancellation into an ordinary exception, which the poll loop catches
        as a read failure, leaving a task alive with no record left to stop it.
        The records are popped first (``_detach_poll_tasks``), then the death of
        every task is awaited with a bound derived from its poll interval. A
        survivor is cancelled again and given a short grace; one still alive
        after that is reported at ERROR, and the ownership check keeps it away
        from the driver.
        """
        await self._await_poll_tasks(self._detach_poll_tasks())

    async def _await_poll_tasks(self, retiring: list[tuple[str, asyncio.Task[None], float]]) -> None:
        """Await the death of every detached poll task, escalating once per survivor."""
        await asyncio.gather(*(self._await_poll_task(device, task, timeout) for device, task, timeout in retiring))

    async def _await_poll_task(self, device: str, task: asyncio.Task[None], timeout: float) -> None:
        """Wait ``timeout`` for one detached poll task, then cancel it again once."""
        _, pending = await asyncio.wait({task}, timeout=timeout)
        if not pending:
            _consume_task_outcome(task)
            return
        self.logger.warning(
            "Poll task for amplifier %r survived cancellation for %.1f s; cancelling again",
            device,
            timeout,
        )
        task.cancel()
        _, pending = await asyncio.wait({task}, timeout=SECOND_CANCEL_GRACE)
        if pending:
            self.logger.error(
                "Poll task for amplifier %r is still alive after a second cancellation; "
                "it will exit at its next ownership check without reading the driver",
                device,
            )
            return
        _consume_task_outcome(task)

    def _apply_settings(self, settings: CurrentAmplifierServiceSettings) -> None:
        """Apply merged current amplifier settings (sync hook, invoked inline).

        During startup the hook only stores: `initialize` builds the registry
        from the final merged settings. At runtime the fields the poll loop
        reads live (thresholds, retention) are stored directly; a change to the
        device map or the transport is applied by scheduling a registry rebuild
        on the running loop. ``poll_enabled`` is the exception among the
        live-applied fields: it gates starting and stopping poll tasks, so a
        flip is reconciled here before the early return for an unchanged
        registry. When a structural change is queued too, the rebuild starts the
        whole permitted plan only if the apply that scheduled it turned
        ``poll_enabled`` on; otherwise it restores only what was running. The
        hook stays synchronous so the config-apply handler is not blocked, and
        the rebuild itself is awaitable through ``_rebuild_task``.

        The framework's ``_restart_required_fields`` only inspects core
        settings, so this service tracks its own restart-required state; it is
        only raised when a rebuild cannot be completed at all.
        """
        if not self._startup_complete:
            self._settings = settings
            self._applied_poll_enabled = settings.poll_enabled
            self.logger.info("Stored current amplifier settings for startup")
            return
        # The tracked value is the authority; the fallback covers a startup
        # that only adopted settings through ``_build_amplifiers``. Either way
        # it is read before ``_settings`` is overwritten below.
        previous_poll_enabled = self._applied_poll_enabled
        if previous_poll_enabled is None and self._settings is not None:
            previous_poll_enabled = self._settings.poll_enabled
        # Store the incoming settings here rather than in the rebuild: the
        # rebuild reads the settings to build from ``self._settings`` under the
        # lock, so the latest apply must be visible even while an earlier
        # rebuild is still queued or running.
        self._settings = settings
        self._applied_poll_enabled = settings.poll_enabled
        # Before the registry check: a pure flip leaves the registry unchanged,
        # and must still start or stop the poll plan. When a structural change
        # is also queued, the rebuild restores what was monitoring and starts
        # the whole plan only if this apply turned the switch on (see the
        # one-shot mark below).
        if previous_poll_enabled is not None and previous_poll_enabled != settings.poll_enabled:
            self._reconcile_poll_enabled(settings.poll_enabled)
        if not self._registry_change_required(settings):
            # No rebuild will run to consume a pending autostart; a rebuild
            # queued earlier would now skip because the settings match the
            # built registry.
            self._poll_flip_start_pending = False
            self.logger.info("Current amplifier settings applied; the amplifier registry is unchanged")
            return
        # A rebuild is scheduled. Mark it for a full start only when this apply
        # turned the service-wide switch on; a superseding apply with the same
        # switch on keeps an already pending mark, so the newest rebuild still
        # honours the flip.
        if not settings.poll_enabled:
            self._poll_flip_start_pending = False
        elif previous_poll_enabled is not None and previous_poll_enabled != settings.poll_enabled:
            self._poll_flip_start_pending = True
        # The hook contract is synchronous, so the rebuild is scheduled rather
        # than awaited: the caller (the config-apply handler) returns at once and
        # the rebuild runs under ``_registry_lock``. If no loop is running,
        # ``create_task`` raises and the framework rejects the apply with the
        # live registry untouched — no half-applied settings.
        task = asyncio.get_running_loop().create_task(self._rebuild_registry())
        self._rebuild_task = task
        self._rebuild_tasks.add(task)
        task.add_done_callback(self._rebuild_tasks.discard)

    def _reconcile_poll_enabled(self, enabled: bool) -> None:
        """Start or stop the whole poll plan after a live ``poll_enabled`` flip.

        ``start_monitoring`` still honours the per-device ``poll`` flag and skips
        devices already polling, so enabling only starts what is permitted and
        not running. ``stop_monitoring`` cancels without awaiting, the same
        accepted path the monitoring task handler uses. Nothing is logged when
        the plan was already in the requested state.
        """
        if enabled:
            affected = self.start_monitoring(None)
            if affected:
                self.logger.info("monitoring started for %s after poll_enabled=true", sorted(affected))
        else:
            affected = self.stop_monitoring(None)
            if affected:
                self.logger.info("monitoring stopped for %s after poll_enabled=false", sorted(affected))

    def _registry_change_required(self, settings: CurrentAmplifierServiceSettings) -> bool:
        """Whether ``settings`` differs from the live registry in a rebuilt field.

        Only the device map and the service-wide transport reach a driver
        constructor, so only their change needs new driver instances. The other
        fields are read from `_settings` by the poll loop and telemetry on every
        use, so storing them is enough.
        """
        return settings.devices != self._registry_devices or settings.transport != self._registry_transport

    async def _rebuild_registry(self) -> None:
        """Rebuild the registry for a runtime settings change.

        Runs under ``_registry_lock`` so two rebuilds cannot interleave. The
        settings to build from are read from ``self._settings`` under the lock,
        not captured when the rebuild was scheduled: a second apply can land
        before this rebuild runs, and building the snapshot it was scheduled
        with would leave the registry serving a device map the operator has
        already reverted. Poll tasks of the old registry are cancelled and
        awaited before the drivers are closed, stats of devices that survive by
        id are carried over, and monitoring is restarted for exactly the devices
        that were monitoring before, subject to the same rules as the boot
        autostart (``poll_enabled`` and the per-device ``poll`` flag). When the
        apply that scheduled this rebuild also flipped ``poll_enabled`` on, the
        whole permitted plan is started after the restore, so devices that were
        not permitted before the flip join it too.

        A single device that fails to construct is logged at ERROR and left out
        of the registry; only a failure of the rebuild as a whole marks the
        change restart-required.
        """
        async with self._registry_lock:
            task = asyncio.current_task()
            if self._rebuild_task is not None and self._rebuild_task is not task:
                # A later apply queued a newer rebuild while this one waited on
                # the lock. That one reads the newest settings, so this one must
                # not run to completion and undo it.
                self.logger.info("registry rebuild superseded by a newer settings apply")
                return
            settings = self._settings
            if settings is None or not self._registry_change_required(settings):
                # The current settings match the built registry: the apply that
                # queued this rebuild was reverted before it ran, so tearing the
                # registry down to rebuild it identically would drop every poll
                # task for nothing. No rebuild remains to consume a pending
                # autostart, so drop it rather than let it fire later.
                self._poll_flip_start_pending = False
                self.logger.info("registry rebuild skipped: the current settings match the built registry")
                return
            # Consume the one-shot autostart mark while the lock is held: a
            # superseded rebuild returned above and left it for the newer one,
            # which reads the newest settings. ``start_monitoring`` still gates
            # on ``poll_enabled``, so a mark left over a later flip-off is inert.
            start_poll_plan = self._poll_flip_start_pending and settings.poll_enabled
            self._poll_flip_start_pending = False
            previous_devices = set(self._amplifier_settings)
            previous_stats = dict(self._stats)
            previous_monitoring = {device for device in self._poll_tasks if self._live_poll_task(device) is not None}
            previous_transport = self._registry_transport
            previous_registry_devices = dict(self._registry_devices)
            # Take the poll plan down before the rebuild: a task started by the
            # flip that scheduled it polls the outgoing registry, and a rebuild
            # that fails must not leave a poll plan running against a
            # half-applied change. A start landing from the event loop during
            # this await is recorded and polls the outgoing registry; the swap
            # in ``_build_amplifiers`` cancels it, and the restore below
            # re-creates it against the new registry.
            await self._cancel_poll_tasks()
            try:
                # ``_build_amplifiers`` cancels and awaits the outgoing poll
                # tasks before it closes their drivers, then swaps in the new
                # registry in one synchronous step.
                await self._build_amplifiers(settings, tolerate_failures=True, adopt_settings=False)
            except Exception as exc:
                # A failed rebuild may already have recorded its map (a partial
                # implementation, or a construction that recorded before
                # raising), so restore the old one: a later apply must retry the
                # change. The autostart mark is cleared too: a failed rebuild
                # must not leave it to start polling right after the rollback.
                self._poll_flip_start_pending = False
                self._registry_transport = previous_transport
                self._registry_devices = previous_registry_devices
                self._restart_required = True
                self.logger.error(
                    "Failed to rebuild the amplifier registry; restart required to apply the device map/transport: %s",
                    exc,
                )
                return
            for device, stats in previous_stats.items():
                if device in self._stats:
                    self._stats[device] = stats
            restored: list[str] = []
            for device in sorted(previous_monitoring & set(self._amplifier_settings)):
                restored.extend(self.start_monitoring(device))
            # The restore loop only resumes what was monitoring before. A flip
            # of ``poll_enabled`` in the scheduling apply makes every permitted
            # device eligible, so start the whole plan once after the restore:
            # idempotent for the devices just restored, and it starts the ones
            # the flip adds. Without a flip, a device the operator stopped stays
            # stopped.
            if start_poll_plan:
                self.start_monitoring(None)
            # A newly added board that the restored plan does not poll (because
            # it is ``poll=false`` or the plan did not include it yet) still gets
            # its safe state once.
            unpolled = [device for device in sorted(self._restore_pending) if self._live_poll_task(device) is None]
            if unpolled:
                self._schedule_restore_unpolled(unpolled)
            self._restart_required = False
            self.logger.info(
                "registry rebuilt: +%s -%s monitoring restored=%s",
                sorted(set(self._amplifier_settings) - previous_devices),
                sorted(previous_devices - set(self._amplifier_settings)),
                sorted(restored),
            )

    def _devices(self, device: str | None) -> list[str]:
        """Resolve a device selector to the list of affected device ids.

        ``None`` selects all devices; an unknown id raises `KeyError`.
        """
        if device is None:
            return list(self._amplifiers)
        if device not in self._amplifiers:
            raise KeyError(f"Unknown amplifier device {device!r}")
        return [device]

    def start_monitoring(self, device: str | None = None) -> list[str]:
        """Start a poll task for the selected device(s), returning affected ids.

        ``device=None`` starts every device that is in the poll plan. Nothing
        starts when ``poll_enabled`` is false, and a device with ``poll=false``
        is skipped — it stays readable on demand. A device that is already
        monitoring is a no-op and is not returned. Each started device gets one
        long-lived poll task scheduled on the running loop.
        """
        settings = self._settings
        if settings is not None and not settings.poll_enabled:
            return []
        affected: list[str] = []
        for candidate in self._devices(device):
            if not self._amplifier_settings[candidate].poll:
                continue
            if self._start_poll_task(candidate):
                affected.append(candidate)
        return affected

    def _start_poll_task(self, device: str) -> bool:
        """Create and record the device's poll task; the only creation site.

        The record is written in the same synchronous step as the ``create_task``
        call, and a live task is never replaced, so a poll task cannot exist
        without being reachable from ``_poll_tasks`` — the very map every stop
        path iterates.
        """
        if self._live_poll_task(device) is not None:
            return False
        task = asyncio.get_running_loop().create_task(self._poll_amplifier(device))
        self._poll_tasks[device] = task
        task.add_done_callback(lambda done, device=device: self._forget_poll_task(device, done))
        return True

    def _forget_poll_task(self, device: str, task: asyncio.Task[None]) -> None:
        """Drop a finished task's record; a newer task's record is left alone."""
        if self._poll_tasks.get(device) is task:
            self._poll_tasks.pop(device, None)

    def _live_poll_task(self, device: str) -> asyncio.Task[None] | None:
        """The device's running poll task, or `None` when it is not polling."""
        task = self._poll_tasks.get(device)
        return task if task is not None and not task.done() else None

    def stop_monitoring(self, device: str | None = None) -> list[str]:
        """Cancel the poll task for the selected device(s), returning affected ids.

        ``device=None`` stops every device. The task is cancelled (sync — the
        loop is not awaited), removed from ``_poll_tasks``, and the device marked
        not monitoring. Stopping a device that is not monitoring is a no-op.
        """
        affected: list[str] = []
        for candidate in self._devices(device):
            task = self._poll_tasks.pop(candidate, None)
            if task is not None and not task.done():
                task.cancel()
                self._connected[candidate] = False
                affected.append(candidate)
        return affected

    async def _sleep(self, delay: float) -> None:
        """Sleep for ``delay``; a separate method so tests can short-circuit the poll loop."""
        await asyncio.sleep(delay)

    def _poll_delay(self, amplifier_settings: AmplifierDeviceSettings, stats: AmplifierStats) -> float:
        """Delay before the next poll: the base interval, or an exponential backoff.

        The first failures in a streak retry at ``poll_interval``. The failure
        that reaches the connected threshold — the same one that clears
        ``_connected`` — and every further consecutive failure doubles the
        delay (2x, 4x, 8x, ...), capped at ``MAX_BACKOFF_FACTOR`` x
        ``poll_interval``, so a device that keeps losing the bus stops consuming
        poll slots. A successful read zeroes the streak, so the next delay is
        the base interval again.
        """
        base = amplifier_settings.poll_interval
        excess = stats.consecutive_failures - self._failure_threshold() + 1
        if excess <= 0:
            return base
        # Clamp the exponent: 2**excess overflows a float once a board has been
        # down for long enough, and anything past the cap is clamped anyway.
        return min(base * 2.0 ** min(excess, _MAX_BACKOFF_EXPONENT), base * MAX_BACKOFF_FACTOR)

    def _schedule_restore_unpolled(self, devices: list[str]) -> None:
        """Run one restore pass for boards the poll plan does not contact."""
        if not devices:
            return
        task = asyncio.get_running_loop().create_task(self._restore_unpolled(devices))
        self._restore_tasks.add(task)
        task.add_done_callback(self._restore_tasks.discard)

    async def _restore_unpolled(self, devices: list[str]) -> None:
        """Apply the pending startup state once to boards outside the poll plan.

        A board excluded by ``poll=false`` or ``poll_enabled=false`` has no loop
        to consume its pending scope, so startup drives it once here. A failed
        read is a failed read: the scope stays pending and the worker keeps
        running, exactly as a polled board would keep its pending scope.
        """
        for device in devices:
            if self._restore_pending.get(device) is None:
                continue
            amplifier = self._amplifiers.get(device)
            if amplifier is None:
                continue
            self.logger.info("Amplifier %r is outside the poll plan; applying startup relay state once", device)
            try:
                state = await amplifier.read_data()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._record_error(device, exc, "read")
                continue
            stats = self._stats.get(device)
            if stats is not None:
                stats.last_error = None
            await self._apply_restore(device, state)

    async def _apply_restore(self, device: str, state: AmplifierState) -> AmplifierState:
        """Apply the device's pending startup relay state, returning the state to publish.

        The desired selector is the configured ``bias_compensation_source``. A
        ``FULL`` scope first opens both enabling relays — DC bias, then input
        compensation — and only then switches the selector, so the node is
        disconnected from its sources before the DAC takes over; switching the
        selector first would let a stale DAC level drive a still-closed bias or
        compensation relay for the duration of the remaining writes. A
        ``SOURCE_ONLY`` scope (an operator changing the selector on a running
        setup) touches the selector alone and leaves the enables as they are.

        The passed snapshot is only a hint: it was read before ``device_lock``
        was acquired, so a control command may have flipped an enable in
        between. The state is therefore read again under the lock and every
        decision uses that snapshot — a restore must never switch the selector
        on the strength of a stale "already off". The extra read costs once per
        registry generation because the scope is consumed on the first success.

        Only differences are written, so a board that already matches produces
        zero bus writes. The snapshot is refreshed after any write so the
        caller's stats and published reading describe what the board now
        reports.

        A failure is contained: the poll loop must not die because a relay
        transition (or the under-lock read) failed. The pending scope is never
        dropped, so a board that keeps failing is retried on every contact. The
        first ``RESTORE_MAX_ATTEMPTS`` failures increment the error counters and
        log at WARNING; the failure that reaches the cap logs once at ERROR;
        later attempts continue quietly at DEBUG without inflating
        ``stats.error_count``. Any failure also attempts one fresh read, so the
        next published snapshot reflects any relay that did transition before
        the failure.
        """
        scope = self._restore_pending.get(device)
        if scope is None:
            return state
        amplifier = self._amplifiers.get(device)
        settings = self._amplifier_settings.get(device)
        if amplifier is None or settings is None:
            self._restore_pending.pop(device, None)
            return state

        async with self.device_lock(device):
            # A rebuild may have swapped the registry while this call waited on
            # the lock; acting on the retired driver would be a write the new
            # registry never sees. Another contact may also have consumed the
            # scope first.
            if self._amplifiers.get(device) is not amplifier or self._restore_pending.get(device) is None:
                return state
            changes: list[str] = []
            try:
                # The caller's snapshot predates this lock: a command may have
                # flipped an enable while the restore waited. Re-read so the
                # skip decisions below reflect the board as it is now.
                state = await amplifier.read_data()
                if scope is _RestoreScope.FULL:
                    # SAFETY: open both sources before switching the selector,
                    # so a stale DAC level cannot drive a still-closed relay.
                    if state.dc_bias_enabled is not False and _supports(amplifier, "capabilities.dc_bias.enabled.write"):
                        await amplifier.set_dc_bias(False)
                        changes.append("dc_bias on->off")
                    if state.input_compensation_enabled is not False and _supports(
                        amplifier, "capabilities.input_compensation.enabled.write"
                    ):
                        await amplifier.set_input_compensation(False)
                        changes.append("input_compensation on->off")
                desired = settings.bias_compensation_source
                if _supports(amplifier, "capabilities.bias_compensation_source.access.write"):
                    current = state.bias_compensation_source
                    if current is None or current.value != desired:
                        previous = current.value if current is not None else "unknown"
                        await amplifier.set_bias_compensation_source(BiasCompensationSource(desired))
                        changes.append(f"source {previous}->{desired}")
                else:
                    self.logger.warning(
                        "Amplifier %r does not support bias compensation source; startup relay state left unchanged",
                        device,
                    )
                if changes:
                    state = await amplifier.read_data()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                attempts = self._restore_attempts.get(device, 0) + 1
                self._restore_attempts[device] = attempts
                stats = self._stats.get(device)
                if attempts <= RESTORE_MAX_ATTEMPTS:
                    if stats is not None:
                        stats.error_count += 1
                        stats.last_error = str(exc)
                    if attempts == RESTORE_MAX_ATTEMPTS:
                        self.logger.error(
                            "Startup relay state for amplifier %r reached %d failed attempts; continuing to retry: %s",
                            device,
                            attempts,
                            exc,
                        )
                    else:
                        self.logger.warning(
                            "Failed to restore startup relay state for amplifier %r (attempt %d/%d): %s",
                            device,
                            attempts,
                            RESTORE_MAX_ATTEMPTS,
                            exc,
                        )
                else:
                    self.logger.debug(
                        "Failed to restore startup relay state for amplifier %r (attempt %d): %s",
                        device,
                        attempts,
                        exc,
                    )
                # The scope stays pending: the enables may still be on until a
                # later contact succeeds, so abandoning it would lose the
                # "relays off" guarantee.
                try:
                    return await amplifier.read_data()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # WHY: the read is diagnostic only; the pre-write snapshot
                    # is no worse than the previous behaviour.
                    return state
            self._restore_pending.pop(device, None)
            self._restore_attempts.pop(device, None)
            if changes:
                self.logger.info("Startup relay state applied for amplifier %r: %s", device, ", ".join(changes))
            else:
                self.logger.info("Startup relay state for amplifier %r already matches config", device)
            return state

    async def _poll_amplifier(self, device: str) -> None:
        """Poll one device forever: read, publish, repeat.

        The loop never dies on a board error: a read failure increments the
        device's error counters, logs at WARNING, and continues after a delay
        that backs off exponentially once the failure streak is established (see
        ``_poll_delay``). A successful reading updates the stats, resets the
        streak and publishes a stream entry.

        A `GatewayBusy` read failure is a contended bus, not a dead board: it
        backs off like any other failure but does not clear ``_connected``, so a
        healthy board behind a busy gateway is not reported as disconnected.

        The task is expected to be stopped by the caller, not by returning:
        ``stop_monitoring``/``cleanup`` pop the device's record synchronously, so
        every iteration begins by checking that this task still owns the device.
        A loop whose record is gone returns before its next driver call, even
        when the driver swallowed the cancellation — pymodbus converts a
        cancellation that lands inside a request into an ordinary exception
        (``"Request cancelled outside library."``), which the read-failure branch
        below would otherwise treat as a retry.

        There is no connect stage: the EBIC driver opens its connection once per
        operation, so the loop reads directly.
        """
        amplifier = self._amplifiers.get(device)
        amplifier_settings = self._amplifier_settings.get(device)
        if amplifier is None or amplifier_settings is None:
            return
        task = asyncio.current_task()
        while True:
            # The record is the ownership token: a stop pops it synchronously,
            # so identity is authoritative even if the cancellation was
            # swallowed. This check precedes every driver call.
            if self._poll_tasks.get(device) is not task:
                return
            try:
                state = await amplifier.read_data()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # `connected` means "the board is answering". A single failed
                # read is not enough to report the board as gone — an RS485
                # segment drops the occasional frame — so the flag clears only
                # after the configured number of failures in a row.
                stats = self._stats[device]
                stats.consecutive_failures += 1
                if stats.consecutive_failures >= self._failure_threshold() and not isinstance(exc, GatewayBusy):
                    self._connected[device] = False
                self._record_error(device, exc, "read")
                await self._sleep(self._poll_delay(amplifier_settings, stats))
                continue

            self._connected[device] = True
            stats = self._stats[device]
            stats.consecutive_failures = 0
            stats.reading_count += 1
            stats.last_error = None
            # The first successful contact of a generation restores the startup
            # relay state; a reconnect afterwards has no pending scope and is
            # therefore a pure read. Clearing the last error first keeps a
            # restore failure recorded by the call below.
            state = await self._apply_restore(device, state)
            now = datetime.now(timezone.utc)
            stats.last_state = state
            stats.last_reading_at = now
            await self._publish_reading(device, state, now)

            await self._sleep(amplifier_settings.poll_interval)

    def _record_error(self, device: str, exc: Exception, stage: str) -> None:
        """Increment a device's error counters and log a WARNING."""
        stats = self._stats[device]
        stats.error_count += 1
        stats.last_error = str(exc)
        self.logger.log(logging.WARNING, "Failed to %s amplifier %r: %s", stage, device, exc)

    async def _publish_reading(self, device: str, state: AmplifierState, now: datetime) -> None:
        """Publish one reading to the device's stream.

        The stream key segment is the device id — the config map key — not the
        display label. The write is guarded on `self.client`; a glide error is
        logged at WARNING and reported to the transport health, mirroring the
        telemetry loop's error handling. ``filters`` is a tuple of structs, which
        ``xadd`` cannot take as a scalar, so it is published as one JSON string.

        ``preamp_range`` and ``feedback_resistor_ohm`` carry the same value (the
        selected Rf in ohm): the API charts neither, but both the older and the
        newer tooltip spelling must decode.
        """
        client = self.client
        if client is None:
            return
        key = f"scietex:{self.service_name}:{self.instance_id}:current_amplifier:{device}:readings"
        try:
            await client.xadd(
                key,
                [
                    (b"ts", now.isoformat().encode()),
                    (b"output_voltage_v", encode_value(state.output_voltage_v)),
                    (b"output_current_a", encode_value(state.output_current_a)),
                    (b"input_current_a", encode_value(state.input_current_a)),
                    (b"boost_gain", encode_value(state.boost_gain)),
                    (b"feedback_resistor_ohm", encode_value(state.feedback_resistor_ohm)),
                    (b"preamp_range", encode_value(state.feedback_resistor_ohm)),
                    (b"dc_bias_level", encode_value(state.dc_bias_level)),
                    (b"bandwidth_hz", encode_value(state.bandwidth_hz)),
                    (b"input_compensation_level", encode_value(state.input_compensation_level)),
                    (b"dc_bias_enabled", encode_flag(state.dc_bias_enabled)),
                    (b"input_compensation_enabled", encode_flag(state.input_compensation_enabled)),
                    (b"input_overcurrent", encode_flag(state.input_overcurrent)),
                    (b"output_overload", encode_flag(state.output_overload)),
                    (b"inverted", encode_flag(state.inverted)),
                    (b"filters", msgspec.json.encode(list(state.filters))),
                    (b"transconductance_v_per_a", encode_value(self._transconductance(device, state))),
                ],
                StreamAddOptions(trim=TrimByMaxLen(exact=False, threshold=self._stream_maxlen())),
            )
        except (GlideConnectionError, RequestError, GlideTimeoutError) as exc:
            self.logger.log(logging.WARNING, "Failed to publish reading for amplifier %r: %s", device, exc)
            self._health.report_failure(exc)

    def _transconductance(self, device: str, state: AmplifierState) -> float | None:
        """``Rf * gain`` for one reading, or ``None`` when either is unknown."""
        feedback = state.feedback_resistor_ohm
        gain = state.boost_gain
        if feedback is None or gain is None:
            return None
        amplifier = self._amplifiers.get(device)
        if amplifier is None:
            return None
        try:
            return amplifier.capabilities.total_transconductance(feedback, gain)
        except ValueError:
            return None

    @Manager(name="Telemetry")
    async def telemetry_loop(self) -> None:
        """Publish service telemetry to Valkey once per iteration.

        The manager runtime repeats this body forever with auto-restart on error.
        The write is guarded on `self.client` and runs even when the worker is
        unconfigured, so the UI observes ``configured=false``. Glide errors are
        logged at WARNING and reported to the transport health, matching the
        heartbeat's error handling.
        """
        client = self.client
        if client is not None:
            payload = build_telemetry(self)
            try:
                await client.set(
                    self._telemetry_key,
                    value=self._telemetry_encoder.encode(payload),
                    expiry=ExpirySet(ExpiryType.SEC, TELEMETRY_TTL),
                )
            except (GlideConnectionError, RequestError, GlideTimeoutError) as exc:
                self.logger.log(logging.WARNING, "Failed to publish current amplifier telemetry: %s", exc)
                self._health.report_failure(exc)
        await asyncio.sleep(TELEMETRY_INTERVAL)


def encode_value(value: float | None) -> bytes:
    """Encode a reading value for the stream: ``b""`` for `None`, otherwise ``repr``.

    ``repr(float)`` round-trips exactly; the API re-parses and computes min/max,
    so truncation (e.g. ``.12g``) would bias every bucket. ``None`` encodes as an
    empty string so a board that does not report a field is distinguishable from
    one reporting zero.
    """
    return b"" if value is None else repr(value).encode()


def encode_flag(value: bool | None) -> bytes:
    """Encode a tri-state flag: ``b"1"``/``b"0"``, or ``b""`` for unknown.

    ``None`` means the driver cannot report the flag, which must stay
    distinguishable from a reported ``False``.
    """
    if value is None:
        return b""
    return b"1" if value else b"0"
