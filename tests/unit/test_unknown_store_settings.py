"""pynixd refuses a store setting it does not know, and ``allow_unknown_store_settings`` skips it."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest
import structlog
from pydantic import TypeAdapter, ValidationError

from pynixd.__main__ import build_parser
from pynixd.config import LocalSocketStoreSpec, PynixdSettings, SSHSocketStoreSpec, StoreSpec
from pynixd.instance import Server

if TYPE_CHECKING:
    from pathlib import Path

_BUILDER = {"type": "ssh-socket", "host": "builder"}


def _unknown(error: ValidationError) -> set[str]:
    return {".".join(map(str, one["loc"])) for one in error.errors() if one["type"] == "unknown_setting"}


_CASES: list[tuple[dict[str, Any], str]] = [
    ({"type": "ssh-socket", "host": "b", "host_publik_key": "k"}, "host_publik_key"),
    ({"type": "ssh-subprocess", "host": "b", "nope": 1}, "nope"),
    ({"type": "local-socket", "nope": 1}, "nope"),
    ({"type": "external-unix", "nope": 1}, "nope"),
    ({"type": "reverse", "nope": 1}, "nope"),
    ({"type": "http-binary-cache", "url": "https://c", "nope": 1}, "nope"),
    ({"type": "local-binary-cache", "path": "/c", "nope": 1}, "nope"),
    ({"type": "s3-binary-cache", "bucket": "b", "nope": 1}, "nope"),
    ({"type": "gha-cache", "nope": 1}, "nope"),
    ({"type": "kubernetes-build-pods", "nope": 1}, "nope"),
    ({"type": "local-socket", "pressure": {"nope": 1}}, "pressure.nope"),
    ({"type": "local-socket", "pressure": {"pod_request": {"nope": 1}}}, "pressure.pod_request.nope"),
    ({"type": "local-socket", "store_path": "/s", "postgres": {"lease": {"nope": 1}}}, "postgres.lease.nope"),
    ({"type": "local-socket", "store_path": "/s", "bucket": {"bucket": "b", "nope": 1}}, "bucket.nope"),
    ({"type": "local-socket", "nix_config": {"max-jops": 1}}, "nix_config.max-jops"),
    (
        {"type": "local-socket", "store_path": "/s", "derivation_plugins": [{"kind": "containerfile", "nope": 1}]},
        "derivation_plugins.0.nope",
    ),
    # pynixd sets this field itself, and would replace what a configuration says.
    ({"type": "local-socket", "settings": {}}, "settings"),
]


@pytest.mark.parametrize(("store", "unknown"), _CASES)
def test_an_unknown_store_setting_is_refused_by_name(store: dict[str, Any], unknown: str) -> None:
    with pytest.raises(ValidationError) as raised:
        PynixdSettings.model_validate({"stores": {"one": store}})
    assert _unknown(raised.value) == {f"stores.one.{unknown}"}
    assert f"unknown setting '{unknown.rpartition('.')[2]}'" in str(raised.value)


def test_the_cases_above_have_every_kind_of_store() -> None:
    adapter: TypeAdapter[StoreSpec] = TypeAdapter(StoreSpec)
    kinds = set(adapter.json_schema()["discriminator"]["mapping"])
    assert {store["type"] for store, _ in _CASES} == kinds


def test_every_unknown_setting_is_named_at_once_and_none_of_their_values() -> None:
    """A misspelt required setting too, which pydantic alone reports as the right one missing."""
    stores = {"a": {"type": "ssh-socket", "hots": "a.example", "x": 1}, "b": {**_BUILDER, "secret_kee": "hunter2"}}
    with pytest.raises(ValidationError) as raised:
        PynixdSettings.model_validate({"stores": stores})
    assert _unknown(raised.value) == {"stores.a.hots", "stores.a.x", "stores.b.secret_kee"}
    assert "hunter2" not in str(raised.value)


def test_a_removed_setting_keeps_its_own_reason_and_no_setting_skips_it() -> None:
    local = {"type": "local-socket", "use_db": True}
    with pytest.raises(ValidationError, match="use_db is gone"):
        PynixdSettings.model_validate({"stores": {"local": local}, "allow_unknown_store_settings": True})


def test_known_settings_load_under_each_of_their_names() -> None:
    settings = PynixdSettings.model_validate(
        {"stores": {"local": {"type": "local-socket", "nix_config": {"max-jobs": 1, "auto_optimise_store": True}}}}
    )
    local = settings.stores["local"]
    assert isinstance(local, LocalSocketStoreSpec)
    assert local.nix_config is not None
    assert (local.nix_config.max_jobs, local.nix_config.auto_optimise_store) == (1, True)
    assert settings.unknown_store_settings == ()


@pytest.mark.parametrize("where", ["file", "environment"])
def test_the_switch_skips_each_unknown_setting_and_the_start_logs_it(
    where: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config: dict[str, Any] = {
        "stores": {"b": {**_BUILDER, "nope": 1, "connect_timeout": 3, "pressure": {"pod_request": {"later": 1}}}}
    }
    # The model it is in forbids an unknown key by itself, and still needs its own required ones.
    config["stores"]["b"]["pressure"]["pod_request"] |= {"selector": "a=b", "container": "c"}
    if where == "file":
        config["allow_unknown_store_settings"] = True
    else:
        monkeypatch.setenv("PYNIXD_ALLOW_UNKNOWN_STORE_SETTINGS", "1")
    path = tmp_path / "pynixd.json"
    path.write_text(json.dumps(config))
    monkeypatch.setenv("PYNIXD_CONFIG", str(path))

    settings = PynixdSettings(unix_path=None)

    builder = settings.stores["b"]
    assert isinstance(builder, SSHSocketStoreSpec)
    assert builder.connect_timeout == 3
    skipped = {"stores.b.nope", "stores.b.pressure.pod_request.later"}
    assert set(settings.unknown_store_settings) == skipped
    with structlog.testing.capture_logs() as logs:
        Server(settings=settings)
    assert {e["setting"] for e in logs if e["event"] == "unknown_store_setting_skipped"} == skipped


def test_check_settings_answers_before_a_daemon_reads_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("PYNIXD_STORES", '{"other": {"type": "gha-cache"}}')
    path = tmp_path / "pynixd.json"

    def check() -> None:
        args = build_parser().parse_args(["check-settings", str(path)])
        args.func(args)

    path.write_text(json.dumps({"stores": {"b": _BUILDER}}))
    check()
    # The file alone: the caller's environment is not the daemon's.
    assert json.loads(capsys.readouterr().out) == {"stores": ["b"], "unknown_store_settings": []}

    path.write_text(json.dumps({"stores": {"b": {**_BUILDER, "nope": "hunter2"}}}))
    with pytest.raises(SystemExit) as ended:
        check()
    assert ended.value.code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "stores.b.nope: unknown setting 'nope'" in captured.err
    assert "hunter2" not in captured.err


def test_the_first_level_still_ignores_an_unknown_name(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "pynixd.json"
    path.write_text('{"nope": 1, "http_port": 8080}')
    monkeypatch.setenv("PYNIXD_CONFIG", str(path))
    assert PynixdSettings().http_port == 8080
