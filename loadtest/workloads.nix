/**
  The derivations a load test builds, by kind. nixidae/nixidae#1813.

  Each kind is a function of its parameters and an index, and gives a
  derivation with a declared cost: `passthru.declared` holds the wall
  seconds, CPU seconds, peak MiB and written MiB it should take. The driver
  compares the build with it, so a kind that builds a thin wrapper shows up:
  `nodejs_22` in nixpkgs is one, and built in 12 s with a 16 MB peak.

  `pname` stays the same from run to run, and `salt` and the index go in
  attribute values. pynixd keys its build history on `pname`, the attribute
  names and the required features (`identity_of` in
  `pynixd_store/build_stats.py`), so a second run is a known build. `fresh`
  puts the salt in `pname`: every build is then one pynixd never saw.
*/
{
  pkgs,
  salt,
  fresh ? false,
}:
let
  inherit (pkgs) lib;

  pnameOf = kind: if fresh then "loadtest-${kind}-${salt}" else "loadtest-${kind}";

  mk =
    {
      kind,
      index,
      declared,
      script,
      inputs ? [ ],
      deps ? [ ],
      preferLocal ? false,
    }:
    pkgs.stdenvNoCC.mkDerivation {
      pname = pnameOf kind;
      version = "0";
      dontUnpack = true;
      nativeBuildInputs = inputs;
      loadSalt = salt;
      loadIndex = toString index;
      loadDeps = deps;
      preferLocalBuild = preferLocal;
      allowSubstitutes = false;
      buildPhase = ''
        runHook preBuild
        ${script}
        runHook postBuild
      '';
      installPhase = ''
        echo ${kind} ${toString index} > $out
      '';
      passthru = { inherit kind declared; };
    };

  stress = "stress-ng --quiet --metrics-brief";
in
{
  /**
    No work: what dispatch alone costs.
  */
  tiny =
    {
      preferLocal ? false,
    }:
    index:
    mk {
      kind = "tiny";
      inherit index preferLocal;
      declared = {
        wallSeconds = 0;
      };
      script = "true";
    };

  /**
    `seconds` of CPU on `cores` cores.
  */
  cpu =
    {
      seconds ? 2,
      cores ? 1,
      preferLocal ? false,
    }:
    index:
    mk {
      kind = "cpu";
      inherit index preferLocal;
      inputs = [ pkgs.stress-ng ];
      declared = {
        wallSeconds = seconds;
        cpuSeconds = seconds * cores;
      };
      script = "${stress} --cpu ${toString cores} --timeout ${toString seconds}s";
    };

  /**
    Holds `mib` MiB, touched, for `seconds`.
  */
  memory =
    {
      mib ? 1024,
      seconds ? 30,
      preferLocal ? false,
    }:
    index:
    mk {
      kind = "memory";
      inherit index preferLocal;
      inputs = [ pkgs.stress-ng ];
      declared = {
        wallSeconds = seconds;
        peakMiB = mib;
      };
      script = "${stress} --vm 1 --vm-bytes ${toString mib}M --vm-keep --vm-populate --timeout ${toString seconds}s";
    };

  /**
    Writes and syncs `mib` MiB at a time in the build directory, for `seconds`.
  */
  io =
    {
      mib ? 512,
      seconds ? 30,
      preferLocal ? false,
    }:
    index:
    mk {
      kind = "io";
      inherit index preferLocal;
      inputs = [ pkgs.stress-ng ];
      declared = {
        wallSeconds = seconds;
        writeMiB = mib;
      };
      script = "${stress} --hdd 1 --hdd-bytes ${toString mib}M --hdd-opts sync --temp-path \"$TMPDIR\" --timeout ${toString seconds}s";
    };

  /**
    Exits 1: a failure the driver must report as failed.
  */
  fail =
    {
      preferLocal ? false,
    }:
    index:
    mk {
      kind = "fail";
      inherit index preferLocal;
      declared = {
        wallSeconds = 0;
        fails = true;
      };
      script = "echo loadtest: this build fails on purpose >&2; exit 1";
    };

  /**
    `depth` tiny builds, each needing the one before: dispatch latency along a chain.
    Only the last one is a target; the driver counts the chain as one build.
  */
  chain =
    {
      depth ? 10,
      preferLocal ? false,
    }:
    index:
    lib.foldl' (
      previous: level:
      mk {
        kind = "chain";
        index = "${toString index}-${toString level}";
        inherit preferLocal;
        deps = lib.optional (previous != null) previous;
        declared = {
          wallSeconds = 0;
          builds = depth;
        };
        script = "true";
      }
    ) null (lib.range 1 depth);

  /**
    A real compile of `package` from nixpkgs, salted so nothing is cached.
    Pick a package that compiles in one derivation: a wrapper over a split
    package builds in seconds. `minimumSeconds` is the least wall time the
    driver accepts before it flags the build.
  */
  compile =
    {
      package ? "sqlite",
      minimumSeconds ? 30,
      preferLocal ? true,
    }:
    index:
    (lib.getAttrFromPath (lib.splitString "." package) pkgs).overrideAttrs (old: {
      pname = pnameOf "compile-${package}";
      loadSalt = salt;
      loadIndex = toString index;
      preferLocalBuild = preferLocal;
      allowSubstitutes = false;
      doCheck = false;
      doInstallCheck = false;
      passthru = (old.passthru or { }) // {
        kind = "compile";
        declared = {
          wallSeconds = minimumSeconds;
        };
      };
    });
}
