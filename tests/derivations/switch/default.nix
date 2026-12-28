# A running NixOS machine moves to pynixd and back, by `switch-to-configuration`.
#
# `nix build --file . internal.tests.switch` boots one guest with nix-daemon alone and
# switches it through the configurations below, the way an operator does
# with `nixos-rebuild switch`. After each switch the same checks run: the
# switch exited 0, no unit failed, the right process holds each socket, and
# a user's build works. A reboot hides every fault this test is for: it
# starts each socket from the new configuration.
{
  pkgs,
  lib ? pkgs.lib,
  package,
  vivariumLib,
  # Every supported Nix, by attribute name. A relay moves through each
  # and back: a new Nix changes nix-daemon's unit under a running pynixd.
  nixVersions,
}:

let
  # `managed` null leaves the module's own default, which `replace` alone has.
  pynixd = mode: managed: {
    imports = [ ../../../nix/nixos/default.nix ];
    services.pynixd = {
      enable = true;
      inherit mode package;
      settings.stores = lib.optionalAttrs (managed != null) { local = { inherit managed; }; };
      # The guest's store is smaller than the 2 GiB default, which no build
      # would pass.
      settings.ranking.min_free_bytes = 0;
    };
  };

  # pynixd's own cache is a substituter of the machine, as on a machine whose containers read it.
  managed = {
    imports = [ (pynixd "replace" null) ];
    services.pynixd.settings = {
      http_port = 8099;
      http_host = "127.0.0.1";
    };
    nix.settings.substituters = lib.mkOverride 40 [ "http://127.0.0.1:8099" ];
    # The guest has no network, and each query to a cache on the internet would wait for it.
    services.pynixd.fallbackSubstituters = [ ];
  };

  # Each step: the configuration to switch to (null is the booted one), and
  # the mode the machine is in after it. In order; each starts from the last.
  steps = [
    {
      name = "stock";
      to = false;
      mode = "stock";
    }
    {
      name = "stock-to-relay";
      to = "relay";
      mode = "relay";
    }
    {
      name = "relay-to-stock";
      to = null;
      mode = "stock";
    }
    {
      name = "stock-to-beside";
      to = "beside";
      mode = "beside";
    }
    {
      name = "beside-to-relay";
      to = "relay";
      mode = "relay";
    }
    {
      name = "relay-to-beside";
      to = "beside";
      mode = "beside";
    }
  ]
  ++ lib.mapAttrsToList (version: nix: {
    name = "to-relay-${version}";
    to = "relay-${version}";
    mode = "relay";
    nix = nix.version;
  }) nixVersions
  ++ [
    {
      name = "back-to-relay";
      to = "relay";
      mode = "relay";
    }
    # The default, with no nix-daemon, then its fallback and back: each reads what the other built.
    {
      name = "relay-to-replace";
      to = "replace";
      mode = "replace";
    }
    # Nix's own daemon, started by hand while pynixd hangs.
    {
      name = "emergency";
      script = ../../switch/emergency.py;
      to = false;
      mode = "replace";
    }
    {
      name = "replace-to-fallback";
      to = "fallback";
      mode = "stock";
    }
    {
      name = "fallback-to-replace";
      to = "replace";
      mode = "replace";
    }
    # `managed = false` puts nix-daemon behind pynixd again.
    {
      name = "replace-to-relay";
      to = "relay";
      mode = "relay";
    }
  ];
in
vivariumLib.mkTest {
  name = "pynixd-switch";
  backend = "uml";

  pythonPath = [
    ../../daemon/helpers
    ../../switch
  ];

  # Every path `settings` names is one the guests read.
  defaults = vivariumLib.settingsClosure;
  settings = {
    busybox = "${pkgs.busybox}";
    system = pkgs.stdenv.hostPlatform.system;
    # `to = false` is the booted system, checked before any switch.
    steps = map (step: {
      inherit (step) name to mode;
      nix = step.nix or null;
    }) steps;
  };

  phases = lib.listToAttrs (
    lib.imap0 (
      index: step:
      lib.nameValuePair step.name {
        script = step.script or ../../switch/step.py;
        after = if index == 0 then [ "boot" ] else [ (lib.elemAt steps (index - 1)).name ];
        description =
          if step ? script then
            "a build through the fallback nix-daemon"
          else
            "${step.mode} after ${if step.to == false then "boot" else "a switch"}";
      }
    ) steps
  );

  nodes.machine = {
    vivarium.memory = "1024M";
    users.users.tester = {
      isNormalUser = true;
      uid = 1000;
    };
    environment.systemPackages = [ pkgs.iproute2 ];
    nix.settings = {
      experimental-features = [ "nix-command" ];
      # No network; see tests/derivations/guest for the 75 seconds a
      # substituter query costs without this.
      substituters = lib.mkForce [ ];
    };
    vivarium.configurations = {
      beside = pynixd "beside" false;
      relay = pynixd "replace" false;
      replace = {
        imports = [ managed ];
        services.pynixd.fallback = true;
      };
      replace-other-nix = {
        imports = [ managed ];
        nix.package = lib.mkOverride 40 (lib.head (lib.attrValues nixVersions));
      };
    }
    // lib.mapAttrs' (
      version: nix:
      lib.nameValuePair "relay-${version}" {
        imports = [ (pynixd "replace" false) ];
        # Above `tests.switchByNix`'s mkForce on every guest's Nix.
        nix.package = lib.mkOverride 40 nix;
      }
    ) nixVersions;
  };
}
