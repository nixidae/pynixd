/**
  `pynixd-native`: the per-file work pynixd does in Rust, off the GIL (nixidae/nixidae#2153).

  Call it from a Python set's `callPackage`, so the extension is built against that set's
  interpreter: `python3Packages` for the product, `devPython.pkgs` for the dev set.
*/
{
  lib,
  buildPythonPackage,
  rustPlatform,
}:
buildPythonPackage {
  pname = "pynixd-native";
  version = "0.1.0";
  pyproject = true;

  src = lib.fileset.toSource {
    root = ../pynixd-native;
    fileset = lib.fileset.unions [
      ../pynixd-native/Cargo.toml
      ../pynixd-native/Cargo.lock
      ../pynixd-native/pyproject.toml
      ../pynixd-native/README.md
      ../pynixd-native/LICENSE
      ../pynixd-native/src
      ../pynixd-native/python
    ];
  };

  cargoDeps = rustPlatform.importCargoLock { lockFile = ../pynixd-native/Cargo.lock; };

  nativeBuildInputs = [
    rustPlatform.cargoSetupHook
    rustPlatform.maturinBuildHook
  ];

  pythonImportsCheck = [ "pynixd_native" ];

  meta = {
    description = "pynixd's per-file work in Rust, off the GIL";
    license = lib.licenses.asl20;
  };
}
