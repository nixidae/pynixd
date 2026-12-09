"""The machine's own daemon is described by its nix.conf, not probed (#58)."""

from __future__ import annotations

from pynixd.store.local_host import feature_matrix_from_nix_config


def setting(value: object) -> dict[str, object]:
    return {"value": value, "defaultValue": None, "description": ""}


def test_every_platform_gets_every_feature() -> None:
    config = {
        "system": setting("x86_64-linux"),
        "extra-platforms": setting(["i686-linux"]),
        "system-features": setting(["kvm", "nixos-test"]),
    }
    assert feature_matrix_from_nix_config(config) == {
        "x86_64-linux": {"kvm", "nixos-test"},
        "i686-linux": {"kvm", "nixos-test"},
    }


def test_an_experimental_feature_adds_its_system_feature() -> None:
    """`Store::Config::getDefaultSystemFeatures` (`store-api.cc:397`) adds `ca-derivations` and `recursive-nix`
    for their experimental features; `nix config show` names neither in `system-features`."""
    config = {
        "system": setting("x86_64-linux"),
        "extra-platforms": setting([]),
        "system-features": setting(["kvm"]),
        "experimental-features": setting(["ca-derivations", "recursive-nix", "flakes"]),
    }
    assert feature_matrix_from_nix_config(config) == {"x86_64-linux": {"kvm", "ca-derivations", "recursive-nix"}}


def test_no_features_still_names_the_system() -> None:
    config = {
        "system": setting("aarch64-darwin"),
        "extra-platforms": setting([]),
        "system-features": setting([]),
    }
    assert feature_matrix_from_nix_config(config) == {"aarch64-darwin": set()}
