"""Which local store the settings give, and that pynixd refuses to guess one.

A store at `/` says who serves it (nixidae/nixidae#2315). `PynixdSettings.to_stores`
and `Server.__init__` agree on that: when each built a default of its own, `pynixd
daemon` ignored its spec (nixidae/nixidae#202).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from nix_daemon_protocol.ids import StoreId
from pynixd.config import LocalSocketStoreSpec, PynixdSettings, UndecidedStoreError
from pynixd.instance import Server
from pynixd.store import local_store_for
from pynixd.store.local_daemon import LocalStore
from pynixd.store.local_engine_store import LocalEngineStore
from pynixd.store.served import ServedLocalStore
from pynixd_store.local_store_db import LocalStoreDB, resolve_db_path
from pynixd_store.store_layout import StoreLayout


@pytest.mark.parametrize(("managed", "store"), [(True, LocalEngineStore), (False, LocalStore)])
def test_a_store_at_root_is_what_its_settings_say(managed: bool, store: type) -> None:
    settings = PynixdSettings(unix_path=None, stores={"local": LocalSocketStoreSpec(managed=managed)})
    assert settings.undecided_store() is None
    assert type(settings.to_stores()[StoreId("local")]) is store


@pytest.mark.parametrize("stores", [{}, {"local": LocalSocketStoreSpec()}])
def test_a_store_at_root_with_no_value_is_refused(stores: dict[str, LocalSocketStoreSpec]) -> None:
    """The text names the setting and says what each value does. The settings still load: a CLI command needs them."""
    settings = PynixdSettings.model_validate({"unix_path": None, "stores": stores})
    said = str(settings.undecided_store())
    with pytest.raises(UndecidedStoreError) as refusal:
        settings.to_stores()
    assert str(refusal.value) == said
    assert "stores.local.managed" in said
    assert "true: pynixd serves the store itself" in said
    assert "false: pynixd relays" in said


@pytest.mark.parametrize("stores", [None, {}])
def test_a_server_refuses_the_implicit_store_too(stores: dict[StoreId, Any] | None) -> None:
    with pytest.raises(UndecidedStoreError, match=r"stores\.local\.managed"):
        Server(stores=stores)


def test_a_store_of_another_type_or_root_needs_no_value() -> None:
    relocated = LocalSocketStoreSpec(store_path=Path("/tmp/pynixd-stores/undecided"))
    assert not relocated.undecided
    assert PynixdSettings(unix_path=None, stores={"local": relocated}).undecided_store() is None


class TestOverlayRefusal:
    """A `local-overlay-store` must never use the SQLite fast paths.

    They read one database. An overlay store keeps its lower store's paths in
    another one, and `LocalOverlayStore::isValidPathUncached` asks `LocalStore`
    first, then `lowerStore`, and only then copies the info up. Reading the
    upper database alone calls a valid path invalid.

    This is a wrong answer and not a slow one, so it is refused rather than
    left to the operator.
    """

    def _store(self, extra_args: list[str]) -> ServedLocalStore:
        return local_store_for(
            LocalSocketStoreSpec(
                store_id=StoreId("local"),
                store_path=Path("/"),
                managed=True,
                extra_args=extra_args,
            )
        )

    def test_an_overlay_store_is_refused(self) -> None:
        store = self._store(["--store", "local-overlay://?lower-store=/nix/lower"])
        refusal = store.refuses_a_database()
        assert refusal is not None
        assert "local-overlay" in refusal

    def test_a_plain_store_is_not_refused(self) -> None:
        assert self._store([]).refuses_a_database() is None

    def test_an_unrelated_argument_is_not_refused(self) -> None:
        assert self._store(["--option", "cores", "4"]).refuses_a_database() is None


@pytest.mark.anyio
async def test_a_store_root_pynixd_cannot_write_yields_an_inactive_instance() -> None:
    """What makes "on by default" safe, and what this test found broken.

    `open` must never raise. A store whose database pynixd cannot read gets
    an inactive instance, and every fast path of the engine store returns
    `None` for that.

    `resolve_db_path` used to `mkdir(parents=True)` the database directory and
    let the `OSError` out, so a store root on a read-only file system -- or
    owned by another user -- raised out of `open` and took the daemon's
    startup with it. A store pynixd manages has to survive that.
    """
    unwritable = Path("/nonexistent-store-root-for-this-test")
    assert not unwritable.exists(), "this test needs a root that is not there"

    assert resolve_db_path(StoreLayout.chroot(unwritable)) is None
    async with await LocalStoreDB.open(StoreLayout.chroot(unwritable)) as db:
        assert not db.active
        assert db.db_path is None


@pytest.mark.anyio
async def test_a_writable_store_root_is_resolved(tmp_path: Path) -> None:
    """The ordinary case still resolves, and still creates the directory.

    A managed daemon writes its database there, so the directory has to exist.
    The correction above is about what happens when it cannot be made.
    """
    db_path = resolve_db_path(StoreLayout.chroot(tmp_path))
    assert db_path is not None
    assert db_path == tmp_path / "nix" / "var" / "nix" / "db" / "db.sqlite"
    assert db_path.parent.is_dir()


def test_the_inactive_constructor_answers_nothing() -> None:
    db = LocalStoreDB.inactive(StoreLayout.chroot(None))
    assert not db.active
    assert db.read_only
