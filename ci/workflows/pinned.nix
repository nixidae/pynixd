# A job that runs pynixd's tests installs the Nix this repository pins.
#
# The version comes from `ciCases` when the workflow runs, through a one-case
# matrix: a rendered version goes stale when the nixpkgs pin moves
# (nixidae/nixidae#1871).
{ lib, ghalib }:
let
  # Any Nix evaluates the cases.
  cases = ghalib.dynamicMatrix {
    cases = "ciCases";
    setup = [ ];
    ghanix = any.bootstrap;
  };
  any = import ./bootstrap.nix { inherit lib; };
  pinned = import ./bootstrap.nix {
    inherit lib;
    nixVersion = "\${{ matrix.nix }}";
  };
in
{
  inherit (cases) jobs;

  /**
    `job` on the pinned Nix, in a store Nix has diverted
    (`bootstrap.nix`, `divertedStores`). `job.ghanix` adds to it.
  */
  divertedJob =
    job:
    cases.forGroup "nix" (
      job
      // {
        strategy.matrix.nix = cases.matrix "nix";
        ghanix = lib.mkMerge [
          pinned.divertedStores
          (job.ghanix or { })
        ];
      }
    );
}
