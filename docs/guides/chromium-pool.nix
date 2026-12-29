# chromium-pool.nix
{ drv, lib }:
let
  chromium = [
    "chromium-unwrapped" # nixpkgs' browser; `chromium` is a small wrapper around it
    "domicile-engine-build" # the same source with Domicile's patches
    "chromium-prepared" # its source tree: built elsewhere, all of it travels to the machine first
  ];
  # What nixpkgs' recipe for Chromium has. A small derivation can have the same name.
  large = lib.elem "big-parallel" drv.features && lib.elem "gnFlags" drv.attrs;
in
lib.optionalAttrs (drv.system == "aarch64-linux" && lib.elem drv.pname chromium && large) {
  pool.name = "arm-big";
}
