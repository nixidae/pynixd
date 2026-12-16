/**
  The builder of a Containerfile derivation (`pynixd-containerfile/`, nixidae/nixidae#1944).

  Built on nixpkgs' Python set: every image build carries its closure, and pynixd's anyio fork is pynixd's alone.
  Its unit tests run in the build.
*/
{
  lib,
  python3Packages,
}:
python3Packages.buildPythonApplication {
  pname = "pynixd-containerfile";
  version = (lib.importTOML ../../pynixd-containerfile/pyproject.toml).project.version;
  pyproject = true;
  src = lib.fileset.toSource {
    root = ../../pynixd-containerfile;
    fileset = lib.fileset.unions [
      ../../pynixd-containerfile/pyproject.toml
      ../../pynixd-containerfile/README.md
      ../../pynixd-containerfile/LICENSE
      ../../pynixd-containerfile/src
      ../../pynixd-containerfile/tests
    ];
  };
  build-system = [ python3Packages.hatchling ];
  dependencies = [ python3Packages.anyio ];
  nativeCheckInputs = [ python3Packages.pytestCheckHook ];
  pythonImportsCheck = [ "pynixd_containerfile" ];
  meta = {
    description = "Builder that runs a container engine in Nix's sandbox and writes an OCI image layout";
    license = lib.licenses.asl20;
    mainProgram = "pynixd-containerfile";
  };
}
