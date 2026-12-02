/**
  A scenario resolved to derivations, as JSON for the driver (`loadtest.py`).

  Evaluating a `drvPath` writes the `.drv` to the evaluating store, so the
  driver evaluates through the store it then builds on.
*/
{
  scenario,
  salt,
  scale ? 1,
  fresh ? false,
  memoryMiB ? 2048,
  pkgs ? import <nixpkgs> { },
  scenarios ? import ./scenarios.nix { inherit scale memoryMiB; },
}:
let
  workloads = import ./workloads.nix { inherit pkgs salt fresh; };
  phases =
    scenarios.${scenario}
      or (throw "loadtest: no scenario '${scenario}'; there are: ${toString (builtins.attrNames scenarios)}");
  build =
    phase: index:
    let
      drv = workloads.${phase.workload} phase.params index;
    in
    {
      inherit (drv) drvPath name;
      inherit (drv.passthru) kind declared;
    };
in
builtins.toJSON {
  inherit
    scenario
    salt
    scale
    fresh
    ;
  nixpkgs = pkgs.lib.version;
  phases = map (
    phase: phase // { builds = map (build phase) (pkgs.lib.range 1 phase.count); }
  ) phases;
}
