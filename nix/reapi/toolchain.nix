/**
  A package's C compiler that reads nothing from the build's environment.

  A remote action carries no environment, and nixpkgs' cc-wrapper takes its
  flags from there. `bin/clang` and `bin/clang++` (`bin/gcc` and `bin/g++`
  of GCC) set the constant part themselves: the hardening flags, the package's own `NIX_CFLAGS_COMPILE`, a
  fixed random seed, and the include directories the compiler propagates.

  The include directories of the build's inputs are left out. A compile names
  what it reads in its own arguments, so an input that moves changes only the
  actions that name it.

  The linker's variables stay the environment's: links are local.

  # Inputs

  `package`
  : a derivation whose `stdenv` has the compiler
*/
{ lib }:
package:
let
  inherit (package) stdenv;
  inherit (stdenv) cc;
  salt = cc.suffixSalt;
  hardening =
    package.drvAttrs.NIX_HARDENING_ENABLE or (lib.concatStringsSep " " cc.defaultHardeningFlags);
  own = toString (package.env.NIX_CFLAGS_COMPILE or package.NIX_CFLAGS_COMPILE or "");
in
# The package's own stdenv, so the path does not depend on whose nixpkgs asks.
stdenv.mkDerivation {
  name = "${lib.getName cc}-constant";
  preferLocalBuild = true;
  buildCommand = ''
    flags=${lib.escapeShellArg own}
    for path in $(cat ${cc}/nix-support/propagated-target-target-deps 2>/dev/null); do
      [[ -d $path/include ]] || continue
      name=''${path#${builtins.storeDir}/}
      flags+=" -isystem $path/include"
      flags+=" -fmacro-prefix-map=$path/include=${builtins.storeDir}/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-''${name:33}/include"
    done
    mkdir -p $out/bin
    for program in ${if cc.isClang or false then "clang clang++" else "gcc g++"}; do
      cat > $out/bin/$program <<EOF
    #!${stdenv.shell}
    unset NIX_CFLAGS_COMPILE_BEFORE NIX_CFLAGS_COMPILE_FOR_BUILD NIX_CFLAGS_COMPILE_BEFORE_FOR_BUILD NIX_CFLAGS_COMPILE_${salt}
    export NIX_CC_WRAPPER_TARGET_BUILD_${salt}=1 NIX_CC_WRAPPER_TARGET_HOST_${salt}=1
    export NIX_ENFORCE_NO_NATIVE=1
    export NIX_HARDENING_ENABLE=${lib.escapeShellArg hardening}
    export NIX_CFLAGS_COMPILE="$flags -frandom-seed=nixremote"
    exec ${cc}/bin/$program "\$@"
    EOF
      chmod +x $out/bin/$program
    done
  '';
}
