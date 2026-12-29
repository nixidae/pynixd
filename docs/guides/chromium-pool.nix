# chromium-pool.nix
{ drv, lib }:
let
  chromium = [
    "chromium-unwrapped" # nixpkgs' browser; `chromium` is a small wrapper around it
    "domicile-engine-build" # the same source with Domicile's patches
    "chromium-prepared" # its source tree: built elsewhere, all of it travels to the machine first
  ];
in
lib.optionalAttrs (drv.system == "aarch64-linux" && lib.elem drv.pname chromium) {
  pool.name = "arm-big";
}
