"""Regression tests for the config round trip that poisoned every other boot.

`scietex.service` 6.3.0 persisted `show_declarative()`, whose RFC 7396 merge
pops a `None` value as soon as the parent dict already exists in a lower layer.
With `transport` set at L2 and the L3 `port: null` clear, the written
`config.yml` therefore carried `transport` without `port`; on the next boot L0
filled that key with `/dev/ttyUSB0` beside `kind: tcp`, validation rejected the
file layer, and the same run's rewrite restored the tombstone — the persisted
layer was valid only on alternate boots. `scietex.service` 6.5.0 persists
`applied_patch()`, which unions the layer patches with `patch_merge` and keeps
the tombstone.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from scietex.service.config_manager import ConfigManager
from scietex.service.config_reload import (
    ConfigReloader,
    ConfigSections,
    DeclarativeSections,
    ReloadableSettings,
    encode_config_envelope,
    read_local_config,
    write_local_config,
)

from scietex.current_amplifier_service.config import (
    CURRENT_AMPLIFIER_CONFIG_SUBDIR,
    CURRENT_AMPLIFIER_SECTION,
    CURRENT_AMPLIFIER_SETTINGS_DEFAULTS,
    CurrentAmplifierServiceSettings,
)

#: The framework's local snapshot; the worker points it at
#: ``current_amplifier/config.yml`` (see ``run_worker._build_config``).
CONFIG_FILE = f"{CURRENT_AMPLIFIER_CONFIG_SUBDIR}/config.yml"


def _tcp_transport_patch() -> dict[str, object]:
    """A transport patch that switches to TCP, clears the L0 serial port and sets retries."""
    return {
        "transport": {
            "kind": "tcp",
            "port": None,
            "host": "host.containers.internal",
            "tcp_port": 5020,
            "tcp_retries": 3,
        }
    }


def _reloadable_settings() -> ReloadableSettings:
    """A complete reloadable-core snapshot; the section tests never touch it."""
    return ReloadableSettings(
        max_concurrent_tasks=8,
        task_manager_sleep_time=0.1,
        task_queue_manager_sleep_time=0.1,
        task_handler_start_timeout=10.0,
        task_handler_stop_timeout=10.0,
        task_timeout=30.0,
        task_queue_fetch_timeout=1.0,
        task_cancellation_timeout=5.0,
    )


def _manager(conf_dir: Path) -> ConfigManager:
    """A config manager wired with the current-amplifier section, as the worker does."""
    manager = ConfigManager(
        conf_dir=conf_dir,
        config_file=CONFIG_FILE,
        apply=lambda patch: [],
        current=_reloadable_settings,
        restart_required=lambda: [],
        logger=logging.getLogger(__name__),
        enabled=True,
        apply_declarative=lambda patch: [],
    )
    manager.register_section(
        CURRENT_AMPLIFIER_SECTION,
        CurrentAmplifierServiceSettings,
        apply=lambda settings: None,
        defaults=CURRENT_AMPLIFIER_SETTINGS_DEFAULTS,
    )
    return manager


@pytest.mark.asyncio
async def test_persisted_patch_keeps_the_transport_tombstone_across_a_restart(tmp_path: Path) -> None:
    """The store→restart cycle converges instead of flipping valid/invalid."""
    config_path = tmp_path / CONFIG_FILE
    write_local_config(config_path, DeclarativeSections(services={CURRENT_AMPLIFIER_SECTION: _tcp_transport_patch()}))

    first_boot = _manager(tmp_path)
    file_apply = await first_boot.apply_local_file()
    assert file_apply is not None
    assert file_apply.applied, file_apply.error

    resolved = first_boot.current_settings(CURRENT_AMPLIFIER_SECTION)
    assert isinstance(resolved, CurrentAmplifierServiceSettings)
    assert resolved.transport.kind == "tcp"
    assert resolved.transport.port is None
    assert resolved.transport.tcp_retries == 3

    envelope = encode_config_envelope(
        ConfigSections(services={CURRENT_AMPLIFIER_SECTION: _tcp_transport_patch()}),
        revision=2,
    )
    remote_apply = await first_boot.apply_envelope(envelope, source="inline")
    assert remote_apply.applied, remote_apply.error

    stored = first_boot.write_local()
    assert stored.stored, stored.error

    # The written artifact is the next boot's L2 layer: the explicit clear must
    # survive it, or L0's serial port reappears beside `kind: tcp`.
    persisted = read_local_config(config_path)
    assert persisted is not None
    persisted_transport = persisted.services[CURRENT_AMPLIFIER_SECTION]["transport"]
    assert persisted_transport["kind"] == "tcp"
    assert persisted_transport["port"] is None
    assert persisted_transport["tcp_retries"] == 3

    second_boot = _manager(tmp_path)
    replay = await second_boot.apply_local_file()
    assert replay is not None
    assert replay.applied, replay.error
    replayed = second_boot.current_settings(CURRENT_AMPLIFIER_SECTION)
    assert isinstance(replayed, CurrentAmplifierServiceSettings)
    assert replayed.transport.kind == "tcp"
    assert replayed.transport.port is None
    assert replayed.transport.tcp_retries == 3


@pytest.mark.asyncio
async def test_applied_patch_keeps_the_transport_tombstone() -> None:
    """`applied_patch` unions the layer patches without folding a clear away."""
    reloader = ConfigReloader(
        apply=lambda patch: [],
        current=_reloadable_settings,
        restart_required=lambda: [],
        logger=logging.getLogger(__name__),
        enabled=True,
        apply_declarative=lambda patch: [],
    )
    reloader.register_section(
        CURRENT_AMPLIFIER_SECTION,
        CurrentAmplifierServiceSettings,
        lambda settings: None,
        defaults=CURRENT_AMPLIFIER_SETTINGS_DEFAULTS,
    )

    file_apply = await reloader.apply_declarative_sections(
        DeclarativeSections(services={CURRENT_AMPLIFIER_SECTION: _tcp_transport_patch()}),
        source="file",
    )
    assert file_apply.applied, file_apply.error

    remote_apply = await reloader.apply_envelope(
        encode_config_envelope(
            ConfigSections(services={CURRENT_AMPLIFIER_SECTION: _tcp_transport_patch()}),
            revision=2,
        ),
        source="inline",
    )
    assert remote_apply.applied, remote_apply.error

    transport = reloader.applied_patch().services[CURRENT_AMPLIFIER_SECTION]["transport"]
    assert transport["kind"] == "tcp"
    assert transport["port"] is None
    assert transport["tcp_retries"] == 3
