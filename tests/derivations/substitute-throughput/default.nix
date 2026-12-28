# How fast pynixd substitutes a large closure from an HTTP binary cache, with no Nix daemon under it.
#
# sg1's central fetched the clang toolchain from cache.nixos.org at about 2.2 MB/s, while a plain download from
# the same pod ran at 42-53 MB/s. Here a local HTTP server serves that toolchain as a binary cache, once with
# zstd and once with xz. `curl` of every file and `nix copy` from the same cache are the controls.
# Not a gate on speed: a phase fails only when a substitution fails.
# `nix run --file . internal.tests.substitute-throughput.driver -- --out <abs>`.
{
  vivariumLib,
  src,
  devEnv,
  package,
  pkgs,
  nix,
}:

let
  toolchain = [ pkgs.llvmPackages.clang-unwrapped ];
  cache =
    compression:
    pkgs.mkBinaryCache {
      name = "substitute-throughput-${compression}";
      rootPaths = toolchain;
      inherit compression;
    };
in
vivariumLib.mkTest {
  name = "pynixd-substitute-throughput";
  backend = "qemu";

  defaults = vivariumLib.settingsClosure;
  settings = {
    src = "${src}";
    nix = "${nix}";
    zstd = "${cache "zstd"}";
    xz = "${cache "xz"}";
    paths = map toString toolchain;
  };

  nodes.machine = {
    vivarium.memory = "4096M";
    vivarium.diskFlush = true; # a benchmark's commits wait for the disk, as on a real machine
    vivarium.disks = [
      {
        name = "bench";
        size = 16384;
      }
    ];
    nix.settings = {
      experimental-features = [ "nix-command" ];
      substituters = pkgs.lib.mkForce [ ];
    };
    environment.systemPackages = [
      devEnv
      package
      pkgs.e2fsprogs
      pkgs.curl
    ];
  };

  phases =
    let
      script = ../../benchmark/substitute_throughput_phase.py;
    in
    {
      setup = {
        inherit script;
        after = [ "boot" ];
        description = "a disk, and the caches served over HTTP";
      };
      zstd = {
        inherit script;
        after = [ "setup" ];
        timeout = 3600;
        description = "the toolchain from the zstd cache: curl, nix copy, pynixd";
      };
      xz = {
        inherit script;
        after = [ "zstd" ];
        timeout = 3600;
        description = "the toolchain from the xz cache: curl, nix copy, pynixd";
      };
      zstd-loaded = {
        inherit script;
        after = [ "xz" ];
        timeout = 3600;
        description = "the toolchain from the zstd cache into pynixd, while clients keep its event loop busy";
      };
    };
}
