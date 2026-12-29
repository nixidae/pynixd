"""pynixd refuses a setting it does not know, and ``allow_unknown_settings`` skips it."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest
import structlog
from pydantic import TypeAdapter, ValidationError

from pynixd.__main__ import build_parser
from pynixd.config import LocalSocketStoreSpec, PynixdSettings, SSHSocketStoreSpec, StoreSpec, settings_of_file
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
        PynixdSettings.model_validate({"stores": {"local": local}, "allow_unknown_settings": True})


def test_known_settings_load_under_each_of_their_names() -> None:
    settings = PynixdSettings.model_validate(
        {"stores": {"local": {"type": "local-socket", "nix_config": {"max-jobs": 1, "auto_optimise_store": True}}}}
    )
    local = settings.stores["local"]
    assert isinstance(local, LocalSocketStoreSpec)
    assert local.nix_config is not None
    assert (local.nix_config.max_jobs, local.nix_config.auto_optimise_store) == (1, True)
    assert settings.unknown_settings == ()


@pytest.mark.parametrize("where", ["file", "environment"])
def test_the_switch_skips_each_unknown_setting_and_the_start_logs_it(
    where: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config: dict[str, Any] = {
        "stores": {
            "b": {**_BUILDER, "nope": 1, "connect_timeout": 3, "pressure": {"pod_request": {"later": 1}}},
            "local": {"type": "local-socket", "managed": False},
        }
    }
    # The model it is in forbids an unknown key by itself, and still needs its own required ones.
    config["stores"]["b"]["pressure"]["pod_request"] |= {"selector": "a=b", "container": "c"}
    if where == "file":
        config["allow_unknown_settings"] = True
    else:
        monkeypatch.setenv("PYNIXD_ALLOW_UNKNOWN_SETTINGS", "1")
    path = tmp_path / "pynixd.json"
    path.write_text(json.dumps(config))
    monkeypatch.setenv("PYNIXD_CONFIG", str(path))

    settings = PynixdSettings(unix_path=None)

    builder = settings.stores["b"]
    assert isinstance(builder, SSHSocketStoreSpec)
    assert builder.connect_timeout == 3
    skipped = {"stores.b.nope", "stores.b.pressure.pod_request.later"}
    assert set(settings.unknown_settings) == skipped
    with structlog.testing.capture_logs() as logs:
        Server(settings=settings)
    assert {e["setting"] for e in logs if e["event"] == "unknown_setting_skipped"} == skipped


def test_check_settings_answers_before_a_daemon_reads_the_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("PYNIXD_STORES", '{"other": {"type": "gha-cache"}}')
    path = tmp_path / "pynixd.json"

    def check() -> None:
        args = build_parser().parse_args(["check-settings", str(path)])
        args.func(args)

    local = {"type": "local-socket", "managed": True}
    path.write_text(json.dumps({"stores": {"b": _BUILDER, "local": local}}))
    check()
    # The file alone: the caller's environment is not the daemon's.
    assert json.loads(capsys.readouterr().out) == {"stores": ["b", "local"], "unknown_settings": []}

    # The daemon opens a local store that the file does not name.
    path.write_text(json.dumps({"stores": {"b": _BUILDER}}))
    with pytest.raises(SystemExit) as ended:
        check()
    assert ended.value.code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "stores.local.managed is not set" in captured.err

    # The ordinary package has no NEL. The daemon would not start, and the machine would have no Nix daemon.
    path.write_text(json.dumps({"stores": {"local": local}, "rules": {"plugin": {"factory": "pynixd_nle:Nel"}}}))
    with pytest.raises(SystemExit):
        check()
    assert "rules.plugin.factory: cannot import the plugin module" in capsys.readouterr().err

    # The daemon alone would find this one, at its start.
    plugin = {"factory": "tests.unit.test_routes:Configured", "options": {"libb": "hunter2"}}
    path.write_text(json.dumps({"stores": {"local": local}, "rules": {"plugin": plugin}}))
    with pytest.raises(SystemExit):
        check()
    said = capsys.readouterr().err
    assert "rules.plugin.options.libb: unknown setting 'libb'" in said
    assert "hunter2" not in said
    path.write_text(
        json.dumps({"stores": {"local": local}, "rules": {"plugin": plugin}, "allow_unknown_settings": True})
    )
    check()
    assert json.loads(capsys.readouterr().out)["unknown_settings"] == ["rules.plugin.options.libb"]

    path.write_text(json.dumps({"stores": {"b": {**_BUILDER, "nope": "hunter2"}}}))
    with pytest.raises(SystemExit) as ended:
        check()
    assert ended.value.code == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "stores.b.nope: unknown setting 'nope'" in captured.err
    assert "hunter2" not in captured.err


@pytest.mark.parametrize(
    ("config", "unknown"),
    [
        ({"http_htpasword": "/run/keys/htpasswd"}, {"http_htpasword"}),
        ({"http_metrics_no_aut": False}, {"http_metrics_no_aut"}),
        ({"pressure": {"nope": 1}}, {"pressure.nope"}),
        ({"ranking": {"nope": 1}}, {"ranking.nope"}),
        ({"reverse_initiator": {"nope": 1}}, {"reverse_initiator.nope"}),
        ({"more_reverse_initiators": {"b": {"nope": 1}}}, {"more_reverse_initiators.b.nope"}),
        ({"nope": 1, "stores": {"b": {**_BUILDER, "nope": 1}}}, {"nope", "stores.b.nope"}),
    ],
)
def test_an_unknown_setting_outside_the_stores_is_refused(
    config: dict[str, Any], unknown: set[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """nixidae/security#84. By the daemon and by ``check-settings``, and the switch skips each of them."""
    path = tmp_path / "pynixd.json"
    path.write_text(json.dumps({"http_port": 8080, **config}))
    with pytest.raises(ValidationError) as raised:
        settings_of_file(path)
    assert _unknown(raised.value) == unknown

    monkeypatch.setenv("PYNIXD_CONFIG", str(path))
    with pytest.raises(ValidationError) as raised:
        PynixdSettings()
    assert _unknown(raised.value) == unknown

    monkeypatch.setenv("PYNIXD_ALLOW_UNKNOWN_SETTINGS", "true")
    settings = PynixdSettings()
    assert set(settings.unknown_settings) == unknown
    assert settings.http_port == 8080


def test_a_block_in_an_environment_variable_is_held_to_the_same_rule(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PYNIXD_PRESSURE", '{"nope": 1}')
    with pytest.raises(ValidationError) as raised:
        PynixdSettings()
    assert _unknown(raised.value) == {"pressure.nope"}


def test_an_environment_variable_that_is_no_setting_is_no_fault(monkeypatch: pytest.MonkeyPatch) -> None:
    """Kubernetes sets ``PYNIXD_SERVICE_HOST`` in each pod beside a Service of the name ``pynixd``."""
    monkeypatch.setenv("PYNIXD_SERVICE_HOST", "10.0.0.1")
    assert PynixdSettings().unknown_settings == ()
