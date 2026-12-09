# A job that runs pynixd's tests installs the Nix this repository pins.
#
# The version comes from `ciCases` when the workflow runs, through a one-case
# matrix: a rendered version goes stale when the nixpkgs pin moves
# (nixidae/nixidae#1871).
{ lib, ghalib }:
let
  cases = ghalib.dynamicMatrix {
    cases = "ciCases";
    setup = [ ];
  };
  any = import ./bootstrap.nix { inherit lib; };
  pinned = import ./bootstrap.nix {
    inherit lib;
    nixVersion = "\${{ matrix.nix }}";
  };
in
{
  # Any Nix evaluates the cases.
  jobs = lib.recursiveUpdate cases.jobs {
    cases.ghanix = lib.mkMerge [
      any.bootstrap
      { freeDiskSpace.enable = false; }
    ];
  };

  /**
    `job` on the pinned Nix, in a store Nix has diverted
    (`bootstrap.nix`, `divertedStores`).
  */
  divertedJob =
    job:
    cases.forGroup "nix" (
      job
      // {
        strategy.matrix.nix = cases.matrix "nix";
        ghanix = pinned.divertedStores;
      }
    );
}
