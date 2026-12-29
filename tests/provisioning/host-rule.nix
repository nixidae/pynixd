# The rule of the controller in the provisioning guest, `rules.files`: `nel.py`.
{ drv, lib }:
if lib.hasPrefix "host-refused" drv.name then
  throw "the host builds no ${drv.name}"
else
  lib.optionalAttrs (lib.hasPrefix "host-heavy" drv.name) {
    pool = {
      name = "big";
      timeout = 300;
    };
  }
