"""`pynixd.filters.scheduler_focus`, the log filter dynhetz runs: a name it keeps must still log."""

from __future__ import annotations

import importlib.util
from types import SimpleNamespace

import pytest

from pynixd.filters import scheduler_focus


@pytest.mark.parametrize("name", sorted(scheduler_focus.KEEP_LOGGERS | scheduler_focus.KEEP_LOGGERS_DEBUG))
def test_each_kept_logger_is_a_module(name: str) -> None:
    """A logger is its module's `__name__`; a moved module silences the entry."""
    assert importlib.util.find_spec(name) is not None


def test_the_wal_checkpoint_is_kept() -> None:
    """dynhetz dropped it, so the checkpoint looked as if it never ran (nixidae/nixidae#1136)."""
    logger = SimpleNamespace(name="pynixd_store.local_store_db")
    event = {"event": "db_wal_checkpoint", "level": "info"}
    assert scheduler_focus.filter(logger, "info", event) == event


@pytest.mark.parametrize(
    ("name", "event"),
    [("pynixd.provisioning.provisioner", "provisioning_launched"), ("pynixd.provisioning.ec2", "ec2_no_capacity")],
)
def test_a_cloud_builder_launch_is_kept(name: str, event: str) -> None:
    """dynhetz dropped every provisioning line, so a launch left no record (nixidae/nixidae#1198)."""
    record = {"event": event, "level": "info"}
    assert scheduler_focus.filter(SimpleNamespace(name=name), "info", record) == record


def test_who_logs_in_over_ssh_is_kept() -> None:
    """The only record of which key logged in, and with which role."""
    record = {"event": "ssh_key_auth", "level": "info"}
    logger = SimpleNamespace(name="pynixd.ssh_server")
    assert scheduler_focus.filter(logger, "info", record) == record
    assert scheduler_focus.filter(logger, "info", record | {"event": "client_exec"}) is None


@pytest.mark.parametrize("event", ["staging_imported", "staging_left_to_the_pull"])
def test_what_staging_imported_is_kept(event: str) -> None:
    """The only record of which deferred inputs a build imported after all (nixidae/nixidae#2022)."""
    record = {"event": event, "level": "info"}
    assert scheduler_focus.filter(SimpleNamespace(name="pynixd.staging"), "info", record) == record
