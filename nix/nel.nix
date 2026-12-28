/**
  NEL (`pynixd-nel/`, nixidae/nixidae#2410): the plugin of pynixd that reads a client's rule in Nix, on huggorm.

  Its tests run in the build, against the evaluator and pynixd's own side of the interface.
*/
{
  lib,
  # pynixd's fork, which every package of its environment shares.
  anyio,
  huggorm,
  # pynixd as a library, for the tests.
  library,
  python,
  # nixpkgs' `lib`, the one directory that a rule reads.
  nixpkgsLib,
}:
let
  lane = huggorm.lanes.${huggorm.lib.defaultLane};
  onHuggorm = lane.huggorm.override {
    huggorm-generated = lane.huggorm-generated.override {
      python3Packages = lane.python3Packages // {
        inherit anyio;
      };
    };
  };
in
python.pkgs.buildPythonPackage {
  pname = "pynixd-nel";
  version = (lib.importTOML ../pynixd-nel/pyproject.toml).project.version;
  pyproject = true;
  src = lib.fileset.toSource {
    root = ../pynixd-nel;
    fileset = lib.fileset.unions [
      ../pynixd-nel/pyproject.toml
      ../pynixd-nel/README.md
      ../pynixd-nel/LICENSE
      ../pynixd-nel/src
      ../pynixd-nel/tests
    ];
  };
  build-system = [ python.pkgs.hatchling ];
  dependencies = [
    onHuggorm
    python.pkgs.pydantic
  ];
  nativeCheckInputs = [
    python.pkgs.pytestCheckHook
    library
  ];
  env.PYNIXD_NEL_LIB = nixpkgsLib;
  pythonImportsCheck = [ "pynixd_nel" ];
  passthru = { inherit nixpkgsLib; };
  meta = {
    description = "Rules in Nix that send single builds of pynixd to a pool of machines";
    license = lib.licenses.asl20;
  };
}
