# The derivation of one case of `PYNIXD_CONTAINERFILE_CASES` (`tests/derivations/containerfile.nix`): the attributes
# `lib.containerfile.buildAttrs` gave on the host, with the case's inputs as plain store paths. Impure:
# `appendContext` needs each input valid in the store the evaluation writes to.
{
  cases,
  case,
}:
let
  chosen =
    (builtins.fromJSON (builtins.unsafeDiscardStringContext (builtins.readFile cases))).${case};
  inputs = builtins.listToAttrs (
    map (path: {
      name = path;
      value.path = true;
    }) chosen.inputs
  );
in
derivation (chosen.attrs // { builder = builtins.appendContext chosen.attrs.builder inputs; })
