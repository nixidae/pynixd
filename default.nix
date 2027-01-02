{
  # Where every dependency lives, as directories. nix/sources.nix says how
  # this repository finds the umbrella that owns them.
  sources ? import ./nix/sources.nix,
  # Another system's derivations build on a builder of it.
  system ? builtins.currentSystem,
  pkgs ? import sources.nixpkgs {
    inherit system;
    config.allowUnfree = true;
    overlays = [ (import ./nix/shared/nix-master.nix sources.nix-master) ];
  },
}:
let
  inherit (pkgs) lib;
  inherit ((import sources.nixvenv { inherit pkgs sources; }).lib) nixvenv ps;

  /*
    anyio from `fixes-4.14.2` of Lillecarl/anyio: the release 4.14.2,
    plus fixes meant for upstream.
    `setup_unix_local_socket` stats and unlinks a stale socket file on the
    event loop upstream (nixidae/nixidae#1547). A unix socket that gets ready as
    its wait is cancelled raised `InvalidStateError` in the loop until 4.17.0
    (nixidae/nixidae#2428); the fork has that fix. Not 4.17.0 itself: it
    moves worker threads to a pool that `operation_parts.py` and
    `worker_threads.py` cannot read, and it imports its modules on first use,
    on the event loop (nixidae/nixidae#2436). The fork's tarball has no
    git history for setuptools-scm, so the version is set here. Its suite is
    not this build's to run. No nixpkgs patch either: a consumer's newer
    nixpkgs patches `tests/streams/test_tls.py` with agronholm/anyio 818e4ac,
    which does not apply to the fork's tree; a fix the fork needs is a commit
    on the fork.
  */
  anyioVersion = "4.14.2+lillecarl.3";
  anyio = pkgs.python3Packages.anyio.overridePythonAttrs {
    version = anyioVersion;
    src = sources.anyio;
    patches = [ ];
    doCheck = false;
  };

  # uvloop 0.23.0 has the change: a cancelled create_connection(sock=...) closed
  # an fd twice (nixidae/nixidae#1858). NixOS 26.11 has 0.22.1.
  uvloopFor =
    python:
    let
      inherit (python.pkgs) uvloop;
    in
    if lib.versionAtLeast uvloop.version "0.23.0" then
      uvloop
    else
      uvloop.overridePythonAttrs (old: {
        patches = (old.patches or [ ]) ++ [ ./nix/uvloop-detach-on-cancel.patch ];
      });
  uvloop = uvloopFor pkgs.python3;

  # aiohttp 3.14.5 has the change; the patch says what it does.
  aiohttpFor =
    python:
    let
      inherit (python.pkgs) aiohttp;
    in
    if lib.versionAtLeast aiohttp.version "3.14.5" then
      aiohttp
    else
      aiohttp.overridePythonAttrs (old: {
        patches = (old.patches or [ ]) ++ [ ./nix/aiohttp-idle-timer-from-connection.patch ];
        doCheck = false;
      });
  aiohttp = aiohttpFor pkgs.python3;

  # The first release whose EC2 model has `NestedVirtualization` (`provisioning/ec2.py`, nixidae/nixidae#2360).
  # boto3 of the pin takes any 1.42. It drops itself with the nixpkgs bump: nixidae/nixidae#2188.
  botocoreFor =
    python:
    let
      inherit (python.pkgs) botocore;
    in
    if lib.versionAtLeast botocore.version "1.42.48" then
      botocore
    else
      botocore.overridePythonAttrs rec {
        version = "1.42.48";
        src = pkgs.fetchFromGitHub {
          owner = "boto";
          repo = "botocore";
          tag = version;
          hash = "sha256-/JBm4pJyXMU1jIg9qhAaJ6f62IspAUvgpMAEcowLuUc=";
        };
        doCheck = false;
      };

  # nixpkgs names it `libseccomp`, its metadata says `seccomp`, and nixpkgs'
  # metadata check refuses the difference.
  seccompFor = python: python.pkgs.seccomp.overridePythonAttrs { pname = "seccomp"; };

  # On darwin without its manual, whose build takes shapely and geos. A test of geos 3.14.1 fails there, so no cache
  # has it, and the macOS installer did not build (nixidae/nixidae#2472). Linux takes nixpkgs' own from the cache.
  psycopg =
    if pkgs.stdenv.hostPlatform.isDarwin then
      pkgs.python3Packages.psycopg.overridePythonAttrs {
        outputs = [ "out" ];
        nativeBuildInputs = [ ];
      }
    else
      pkgs.python3Packages.psycopg;

  # nixpkgs has 2.24.2. In 2.25.0 and older, a client that did not log in can block the server's event loop
  # (GHSA-q6mf-qv34-2qvr, nixidae/nixidae#2483). Goes when nixpkgs has it.
  asyncsshFor =
    python:
    python.pkgs.asyncssh.overridePythonAttrs (old: rec {
      version = "2.26.0";
      src = pkgs.fetchPypi {
        inherit (old) pname;
        inherit version;
        hash = "sha256-xiF7SY00cUBqu8SnJxTZh9Uktx+UQNfvFoUldnBNUCU=";
      };
      # nixpkgs' patches are for the tests of 2.24.2, which run there and not here.
      patches = [ ];
      doCheck = false;
    });

  # Until libfuse/pyfuse3 takes `enable_parallel_dirops`: the patch says why.
  pyfuse3Patches = [ ./nix/pyfuse3-parallel-dirops.patch ];
  pyfuse3 = pkgs.python3Packages.pyfuse3.overridePythonAttrs (old: {
    patches = (old.patches or [ ]) ++ pyfuse3Patches;
  });

  daemon-protocol = pkgs.python3Packages.callPackage ./nix/nix-daemon-protocol.nix {
    pythonBuilder = pkgs.python3Packages.buildPythonPackage;
    inherit anyio;
  };
  native = pkgs.python3Packages.callPackage ./nix/pynixd-native.nix { };
  store = pkgs.python3Packages.callPackage ./nix/pynixd-store.nix {
    pythonBuilder = pkgs.python3Packages.buildPythonPackage;
    nix-daemon-protocol = daemon-protocol;
    pynixd-native = native;
    seccomp = seccompFor pkgs.python3;
    inherit anyio psycopg;
  };

  # Not pkgsCross.musl64: that is x86_64 on every host, and the agent is
  # filed under the host's own system below (#1056).
  agent = pkgs.pkgsStatic.callPackage ./nix/agent.nix { };
  launcher = pkgs.pkgsStatic.callPackage ./nix/launcher.nix { };

  /*
    A venv, not `buildPythonApplication`: pynixd starts its sandbox helper as
    `sys.executable -m pynixd_store.builder.child`, and only a venv's
    interpreter finds pynixd's packages with no PYTHONPATH (#1046). The
    wrapper carries `PYNIXD_AGENTS` (`pynixd/agent.py`, issue #98), and on
    Linux `krunVariables`.
  */
  venv = nixvenv {
    python = pkgs.python3;
    # The trimmed botocore here only: the test environments' moto needs every model.
    packages = _: [ (library.override { inherit botocore; }) ];
    executables = [ "pynixd" ];
  };

  /*
    What the build VM (`build_vm`, #1186) runs: its launcher and its init,
    and the helper inside the guest, which is this venv's interpreter. The
    guest's allowlist shows the helper the venv's closure and nothing else
    of the host's store.
  */
  # mkfs.xfs alone. xfsprogs' `bin` also holds xfs_scrub_all and a Python with dbus-python,
  # which bring icu4c, glib and systemd: 100 MB of the installer (nixidae/nixidae#1472).
  mkfsXfs = pkgs.runCommand "mkfs.xfs-${pkgs.xfsprogs.version}" { } ''
    install -D -m 0555 ${lib.getBin pkgs.xfsprogs}/bin/mkfs.xfs $out/bin/mkfs.xfs
  '';
  # One passt per build VM: each needs its own host UDP ports (nix/passt/0001-*.patch says why).
  # The source is pinned to the release the patch is written against: a consumer's own
  # `pkgs` may carry an older passt, and 2025_09_19 (sg1's nodes) rejects three of its hunks.
  passt = pkgs.passt.overrideAttrs (old: rec {
    version = "2026_07_16.090d739";
    src = pkgs.fetchurl {
      url = "https://passt.top/passt/snapshot/passt-${version}.tar.gz";
      hash = "sha256-UD4fkctSqMDQTmZxpmBjR1uKLV0Lf9QoqtSK1u8EQ+4=";
    };
    patches = (old.patches or [ ]) ++ [ ./nix/passt/0001-udp-kernel-picked-host-port.patch ];
  });
  krunVariables = lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
    PYNIXD_KRUN = lib.getExe krun;
    PYNIXD_KRUN_INIT = "${krun.init}/bin/pynixd-krun-init";
    PYNIXD_KRUN_PYTHON = "${venv}/lib/venv/bin/python";
    PYNIXD_KRUN_CLOSURE = "${pkgs.closureInfo { rootPaths = [ venv ]; }}/store-paths";
    PYNIXD_KRUN_MKFS = "${mkfsXfs}/bin/mkfs.xfs";
    PYNIXD_KRUN_PASST = lib.getExe' passt "passt";
  };
  /*
    The build VM on a Mac: the launcher is this system's, and the guest's
    kernel, init and helper are aarch64-linux builds, which a Linux builder
    makes. Rosetta in the guest runs x86_64-linux builds. No passt, which
    is Linux-only. Not in the package's wrapper: pynixd for a Mac would
    then need a Linux builder to build.
  */
  linuxGuest = import ./. {
    inherit sources;
    system = "aarch64-linux";
  };
  krunDarwinVariables = lib.optionalAttrs (pkgs.stdenv.hostPlatform.system == "aarch64-darwin") {
    PYNIXD_KRUN = lib.getExe krun;
    PYNIXD_KRUN_INIT = "${linuxGuest.internal.krun.init}/bin/pynixd-krun-init";
    PYNIXD_KRUN_KERNEL = "${linuxGuest.internal.krun.kernel}/share/libkrunfw/Image";
    PYNIXD_KRUN_PYTHON = "${linuxGuest.internal.venv}/lib/venv/bin/python";
    PYNIXD_KRUN_CLOSURE = "${
      pkgs.closureInfo { rootPaths = [ linuxGuest.internal.venv ]; }
    }/store-paths";
    PYNIXD_KRUN_MKFS = "${lib.getBin pkgs.e2fsprogs}/bin/mke2fs";
    # Nix's Linux `SANDBOX_SHELL`.
    PYNIXD_KRUN_SANDBOX_SHELL = "${linuxGuest.internal.pkgs.pkgsStatic.busybox}/bin/busybox";
  };
  # For a shell to source: `tests/functional/test_build_vm_darwin.py` runs in the dev shell on a Mac, and builds
  # with a static busybox of each Linux system.
  krunDarwinEnv = pkgs.writeText "pynixd-krun-darwin.env" (
    lib.concatStrings (
      lib.mapAttrsToList (name: value: "export ${name}=${value}\n") (
        krunDarwinVariables
        // {
          PYNIXD_TEST_BUSYBOX_AARCH64_LINUX = krunDarwinVariables.PYNIXD_KRUN_SANDBOX_SHELL;
          PYNIXD_TEST_BUSYBOX_X86_64_LINUX = "${
            (import sources.nixpkgs { system = "x86_64-linux"; }).pkgsStatic.busybox
          }/bin/busybox";
        }
      )
    )
  );
  /*
    What the darwin build VM (`darwin_build_vm`) runs in the guest: this
    venv's interpreter, which the guest reads from the host's store through
    an allowlist of the venv's closure. QEMU and darwin-virtiofsd come from
    the snapshot, which names those it was saved with.
  */
  darwinVmVariables = lib.optionalAttrs pkgs.stdenv.hostPlatform.isDarwin {
    PYNIXD_DARWIN_VM_PYTHON = "${venv}/lib/venv/bin/python";
    PYNIXD_DARWIN_VM_CLOSURE = "${pkgs.closureInfo { rootPaths = [ venv ]; }}/store-paths";
  };
  # The same, for a shell to source: `tests/functional/test_build_darwin_vm.py` runs in the dev shell.
  darwinVmEnv = pkgs.writeText "pynixd-darwin-vm.env" (
    lib.concatStrings (lib.mapAttrsToList (name: value: "export ${name}=${value}\n") darwinVmVariables)
  );

  package = wrapped {
    name = "pynixd";
    inherit venv;
  };
  # `variables`: more defaults for the wrapper.
  wrapped =
    {
      name,
      venv,
      variables ? { },
    }:
    let
      agents.${pkgs.stdenv.hostPlatform.system} = lib.getExe agent;
      wrapperArgs = lib.concatLists (
        lib.mapAttrsToList (name: value: [
          "--set-default"
          name
          value
        ]) ({ PYNIXD_AGENTS = builtins.toJSON agents; } // krunVariables // darwinVmVariables // variables)
      );
    in
    pkgs.runCommand "${name}-${library.version}"
      {
        nativeBuildInputs = [ pkgs.makeBinaryWrapper ];
        passthru = { inherit venv; };
        meta = {
          inherit (library.meta) description;
          mainProgram = "pynixd";
        };
      }
      ''
        makeWrapper ${lib.getExe venv} $out/bin/pynixd ${lib.escapeShellArgs wrapperArgs}
      '';
  /*
    pynixd with NEL, the plugin that reads a client's rule in Nix (`pynixd-nel/`, nixidae/nixidae#2410).

    The product's own packages and three more: huggorm is built for the same interpreter, and its generated half takes
    this anyio, since a venv holds one. The build VM's helper stays the product's (`krunVariables`): it asks no rule.
  */
  nel = import ./nix/nel.nix {
    inherit
      lib
      anyio
      library
      ;
    huggorm = nelHuggorm;
    python = pkgs.python3;
    nixpkgsLib = builtins.path {
      path = pkgs.path + "/lib";
      name = "nixpkgs-lib";
    };
  };
  # For the system of `pkgs`, which a consumer passes with no `system`.
  nelHuggorm = import sources.huggorm {
    inherit sources;
    inherit (pkgs.stdenv.hostPlatform) system;
  };
  # huggorm links the interpreter and the Nix of this repository's pins. For another nixpkgs, Nix itself would compile
  # again, in a combination that no test covers. So a consumer with its own `pkgs` gets the package of the pins.
  nelPackage =
    if pkgs.python3.outPath == nelHuggorm.lanes.${nelHuggorm.lib.defaultLane}.python3.outPath then
      nelOfThesePkgs
    else
      (import ./. {
        inherit sources;
        inherit (pkgs.stdenv.hostPlatform) system;
      }).packages.pynixd-nel;
  nelOfThesePkgs = wrapped {
    name = "pynixd-nel";
    venv = nixvenv {
      python = pkgs.python3;
      packages = _: [
        (library.override { inherit botocore; })
        nel
      ];
      executables = [ "pynixd" ];
    };
    variables.PYNIXD_NEL_LIB = nel.nixpkgsLib;
  };
  # The tarball a machine without Nix unpacks into /nix; nixidae/nixidae#1365.
  installerTarball = import ./nix/installer {
    inherit pkgs package;
    nix = defaultNix;
  };
  /*
    botocore with the service models pynixd loads and no others: EC2 for the provisioner, S3, and
    what botocore's credential chain calls (STS for an assumed role, SSO and SSO-OIDC, sign-in for
    a login session). IAM is the functional suite's, for its S3 server's keys. The other 400
    services are 98 MB of the installer (nixidae/nixidae#1472). A service pynixd starts to call
    goes in this list, or botocore raises UnknownServiceError. The product's `venv` takes it.
  */
  botocore = (botocoreFor pkgs.python3).overridePythonAttrs (old: {
    postInstall = (old.postInstall or "") + ''
      for service in $out/${pkgs.python3.sitePackages}/botocore/data/*/; do
        case $(basename "$service") in
          ec2 | s3 | sts | sso | sso-oidc | signin | iam) ;;
          *) rm -r "$service" ;;
        esac
      done
    '';
    # Its own suite loads every service's model.
    doCheck = false;
  });
  /*
    asyncssh with its libraries named, not searched for. `ctypes.util.find_library` runs
    `ldconfig` and then the compiler, and finds nothing in a Nix store: at import, the
    lookups of nettle (UMAC) and liboqs (post-quantum key exchange) cost 520 ms of
    pynixd's 1.48 s, once for each build pod, and both answered "absent". Named, nettle
    gives UMAC and liboqs gives sntrup761x25519-sha512, which OpenSSH offers first.
  */
  asyncssh = (asyncsshFor pkgs.python3).overridePythonAttrs (old: {
    postPatch =
      let
        so = pkgs.stdenv.hostPlatform.extensions.sharedLibrary;
      in
      (old.postPatch or "")
      + ''
        substituteInPlace asyncssh/crypto/umac.py \
          --replace-fail "_nettle_lib = ctypes.util.find_library(lib)" \
                         "_nettle_lib = '${lib.getLib pkgs.nettle}/lib/libnettle${so}'"
        substituteInPlace asyncssh/crypto/pq.py \
          --replace-fail "_oqs_lib = ctypes.util.find_library(lib)" \
                         "_oqs_lib = '${lib.getLib pkgs.liboqs}/lib/liboqs${so}'"
      '';
  });
  /*
    The kr8s fork kappy packages, on this anyio. httpcore, httpx and
    httpx-ws depend on anyio too; each takes this one, or the venv holds two
    and `pythonCatchConflictsPhase` fails. Their suites are not this build's
    to run.
  */
  onAnyio =
    package: extra:
    (package.override ({ inherit anyio; } // extra)).overridePythonAttrs { doCheck = false; };
  httpcore = onAnyio pkgs.python3Packages.httpcore { };
  httpx = onAnyio pkgs.python3Packages.httpx { inherit httpcore; };
  kr8s = pkgs.python3Packages.callPackage "${sources.kappy}/nix/kr8s.nix" {
    src = sources.kr8s;
    inherit anyio httpx;
    httpx-ws = onAnyio pkgs.python3Packages.httpx-ws { inherit httpcore httpx; };
  };
  containerfileBuilder = pkgs.callPackage ./nix/containerfile/package.nix { };
  containerfile = import ./nix/containerfile {
    inherit (pkgs)
      lib
      stdenv
      runCommand
      buildah
      buildkit
      runc
      skopeo
      cacert
      ;
    pynixd-containerfile = containerfileBuilder;
  };
  reapiProto = pkgs.callPackage ./nix/reapi/proto.nix { };
  reapiRunner = pkgs.callPackage ./nix/reapi/runner.nix { };
  # The same fork for a test's phases, on nixpkgs' anyio: vivarium's runner brings that one.
  phaseKr8s = pkgs.python3Packages.callPackage "${sources.kappy}/nix/kr8s.nix" {
    src = sources.kr8s;
  };
  library = pkgs.python3Packages.callPackage ./nix/pynixd.nix {
    reapi-proto = reapiProto;
    pythonBuilder = pkgs.python3Packages.buildPythonPackage;
    nix-daemon-protocol = daemon-protocol;
    pynixd-store = store;
    botocore = botocoreFor pkgs.python3;
    inherit
      aiohttp
      anyio
      asyncssh
      kr8s
      httpx
      httpcore
      uvloop
      ;
  };

  mkTests =
    {
      name,
      testArgs,
    }:
    pkgs.writeShellApplication {
      inherit name;
      runtimeInputs = [
        (nixvenv {
          python = pkgs.python3;
          packages = ps: [
            library
            ps.pytest
            ps.pyinstrument
          ];
          executables = [ "pytest" ];
        })
      ];
      text = ''
        export NIX_BIN=${lib.getExe defaultNix}
        exec pytest -p no:cacheprovider --timeout=60 ${testArgs} "$@"
      '';
    };

  specifictest = mkTests {
    name = "pynixd-specifictest";
    testArgs = "";
  };
  vivarium = import sources.vivarium { inherit pkgs sources; };
  vivariumLib = vivarium.lib;
  krun = pkgs.callPackage ./nix/krun/package.nix { inherit (vivarium.packages) libkrun libkrunfw; };
  buildbarn = pkgs.callPackages ./nix/buildbarn { };
  inherit (buildbarn) siso;
  remoteCompile = pkgs.callPackage ./nix/buildbarn/remote-compile.nix { };
  sisoChromium = pkgs.callPackage ./nix/buildbarn/chromium.nix {
    inherit (buildbarn) siso;
    inherit remoteCompile;
  };
  # Chromium's //base through sg1's Buildbarn: the first step before a full
  # build (nixidae/nixidae#1574). Its output is Siso's logs and metrics.
  chromiumBase = (sisoChromium { chromium = pkgs.chromium.browser; }).overrideAttrs {
    pname = "chromium-base-siso";
    outputs = [ "out" ];
    buildPhase = ''
      runHook preBuild
      ninja -C out/Release base
      runHook postBuild
    '';
    installPhase = ''
      mkdir -p $out
      cp out/Release/siso_metrics.json out/Release/siso_compile_summary.json out/Release/siso_output $out/
    '';
    dontFixup = true;
    postFixup = "";
    doCheck = false;
    doInstallCheck = false;
  };

  # The Nix pynixd runs against unless a test names another: the newest
  # release, not `pkgs.nix`, which nixpkgs keeps a minor behind. Patched: its
  # builtin:fetchurl of s3:// deadlocked the test guests' builders (Lillecarl/nix#424).
  defaultNixRelease = pkgs.nixVersions.latest;
  # The version is the release's: a CI runner installs the release from releases.nixos.org.
  # `overrideAttrs` drops `appendPatches`, so a Nix that patches further starts here.
  defaultNixPatched = defaultNixRelease.appendPatches [ ./nix/nix-aws-credentials-in-a-child.patch ];
  # Without Nix's own suite: no cache holds a patched Nix, and its `main:build`
  # functional test failed on GitHub's aarch64 runner (run 43652156125).
  defaultNix = defaultNixPatched.overrideAttrs { doCheck = false; };
  # Its name in `nixVersions` and in `nixFunctionalTests`, such as `nix_2_35`.
  defaultNixName =
    "nix_" + lib.replaceStrings [ "." ] [ "_" ] (lib.versions.majorMinor defaultNix.version);
  # Every guest's daemon and client. NixOS defaults `nix.package` to `pkgs.nix`.
  withDefaultNix = test: test.extend { modules = [ { defaults.nix.package = defaultNix; } ]; };
  # The functional suite's Nix: `build-remote.sh` speaks `ssh-ng://` to its first builder there,
  # which needs Lillecarl/nix#413 fixed to pass. Its guests run the same Nix as their system Nix.
  nixftNix = defaultNixPatched.appendPatches [ ./nix/functional-tests/nix-ssh-ng-keep-failed.patch ];
  withNixftNix = test: test.extend { modules = [ { defaults.nix.package = nixftNix; } ]; };
  # Determinate Nix v3.24.0 as it ships: huggorm's component build of the pinned fork, without huggorm's patches.
  determinateNix =
    (import "${sources.huggorm}/nix/determinate.nix" { inherit pkgs sources; }).components.nix-cli;
  vivarium-runner = vivariumLib.runner;

  # Allow-lists, by extension, under the directories that hold source. The run
  # directories of old guests sit beside them (`out-*`, 5.2G in one checkout),
  # and a copy of `./.` took the gates five minutes and filled a QEMU guest's disk.
  sourceDirs = [
    ./pynixd
    ./tests
    ./nix
    ./docs
    ./nix-daemon-protocol
    ./pynixd-store
    ./pynixd-fuse
    ./pynixd-native
    ./pynixd-containerfile
    ./pynixd-nel
    ./loadtest
  ];
  filesOf =
    extensions:
    lib.fileset.unions (
      [
        ./pyproject.toml
        ./ruff.toml
        ./ruff-strict.toml
        ./mypy.ini
      ]
      ++ map (lib.fileset.fileFilter (
        file: lib.any file.hasExt extensions || file.name == "py.typed"
      )) sourceDirs
    );
  pythonExtensions = [
    "pem"
    "py"
    "pyi"
    "toml"
    "ini"
  ];

  # What ruff and zuban read.
  checkSrc = lib.fileset.toSource {
    root = ./.;
    fileset = filesOf pythonExtensions;
  };

  # What the suites read beside it: Nix expressions, the scripts they run, and
  # the documents a test holds to the code.
  testSrc = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      (filesOf (
        pythonExtensions
        ++ [
          "nix"
          "sh"
          "md"
          "dot"
          "c"
        ]
      ))
      # `tests/unit/test_publish_installers.py` loads it.
      ./ci/publish_installers.py
      # `tests/unit/test_cloud_permissions_doc.py` holds it to the code.
      ./docs/guides/cloud-builders-policy.json
    ];
  };

  pynix = import sources.pynix { inherit sources; };
  huggorm = import sources.huggorm { inherit sources; };
  # The interpreter of every Python set here: huggorm's, which its bindings
  # are compiled against.
  devPython = huggorm.lanes.${huggorm.lib.defaultLane}.python3;

  /*
    The interpreter of the development shell, resolved by pyproject.nix.

    **One set, and not a path of several.**  `huggorm` is the oracle of
    `tests/differential`, and it imports the compiled `huggorm_bindings`, so
    a PYTHONPATH assembled from store paths imports
    the packages and then fails on the first attribute.  Only a set that
    resolves the whole closure works, and mixing a package built in one set
    into another set's environment does not resolve either.

    huggorm's `pythonSetWith` and not `pythonSet.overrideScope`: a set lifts
    its nixpkgs packages once, from the roots it was seeded with, so a
    project this repository owns has no way in afterwards.  `projectRoots`
    reads each `pyproject.toml` beside ours and resolves its dependencies the
    same way.

    Every root here is a real pyproject project, which is why this works at
    all: `vivarium-runner` carries one at `pkgs/vivarium-runner`, and it is what
    the phase scripts in `tests/guest/` import.

    **pynixd itself does not depend on any of this, and must not.**  The
    shipped proxy is pure Python and links no C++; `huggorm` carries the
    bindings, built against one version of Nix.  This set builds
    the shell, and `nix/pynixd.nix` still builds the package.

    This repository's two projects are editable, from `root`: the checkout
    for the shell, and `/work` for a guest, which holds a copy of the tree
    there. `lane` is a huggorm lane.
  */
  devPythonSetAt =
    lane: root:
    let
      own = _name: mkEditableProject root;
    in
    huggorm.lanes.${lane}.pythonSetWith {
      python = devPython;
      # The kr8s fork, as for `library`.
      nixpkgsRoots = [
        (devPython.pkgs.callPackage "${sources.kappy}/nix/kr8s.nix" { src = sources.kr8s; })
      ];
      # The overlay's projects. Each directory is a store path named
      # `source` or `python`, so no directory name excludes them.
      exclude = [
        "pynixd"
        "pynixd-native"
        "reapi-proto"
      ];
      projectRoots = [
        ./.
        ./nix-daemon-protocol
        ./pynixd-store
        ./pynixd-fuse
        vivariumLib.runnerSource
        vivariumLib.agentSource
        # For its build system: the overlay builds anyio from this source.
        sources.anyio
        ./nix/reapi/python
      ];
      overlay = pySelf: _pyPrev: {
        aiohttp = ps.liftNixpkgsPackage devPython (aiohttpFor devPython);
        botocore = ps.liftNixpkgsPackage devPython (botocoreFor devPython);
        uvloop = ps.liftNixpkgsPackage devPython (uvloopFor devPython);
        seccomp = ps.liftNixpkgsPackage devPython (seccompFor devPython);
        pyfuse3 = ps.liftNixpkgsPackage devPython (
          devPython.pkgs.pyfuse3.overridePythonAttrs (old: {
            patches = (old.patches or [ ]) ++ pyfuse3Patches;
          })
        );
        # Built by nixpkgs' Rust hooks, as the product's is, against this set's interpreter.
        pynixd-native = ps.liftNixpkgsPackage devPython (
          devPython.pkgs.callPackage ./nix/pynixd-native.nix { }
        );
        asyncssh = ps.liftNixpkgsPackage devPython (asyncsshFor devPython);
        pynixd = pySelf.callPackage (own "pynixd" ./.) { };
        nix-daemon-protocol = pySelf.callPackage (own "nix-daemon-protocol" ./nix-daemon-protocol) { };
        pynixd-store = pySelf.callPackage (own "pynixd-store" ./pynixd-store) { };
        pynixd-fuse = pySelf.callPackage (own "pynixd-fuse" ./pynixd-fuse) { };
        vivarium-runner = pySelf.callPackage (mkProject "vivarium-runner" vivariumLib.runnerSource) { };
        reapi-proto = pySelf.callPackage (ps.mkProject {
          projectRoot = ./nix/reapi/python;
          python = devPython;
          extra = _rendered: {
            src = pkgs.runCommand "reapi-proto-source" { } ''
              mkdir $out
              cp ${./nix/reapi/python/pyproject.toml} $out/pyproject.toml
              cp -r ${reapiProto}/${pkgs.python3.sitePackages}/reapi_proto $out/
            '';
          };
        }) { };
        vivarium-agent = pySelf.callPackage (mkProject "vivarium-agent" vivariumLib.agentSource) { };
        # The fork, as for `library`. Every lifted package names anyio, so this one serves them all.
        anyio = pySelf.callPackage (ps.mkProject {
          projectRoot = sources.anyio;
          python = devPython;
          extra = rendered: {
            env = (rendered.env or { }) // {
              SETUPTOOLS_SCM_PRETEND_VERSION = anyioVersion;
            };
          };
        }) { };
      };
    };

  # The install points at `dir` under `root`, a string, so no store copy.
  # `projectRoot` is the build's `src`, so it holds only the metadata: the
  # whole tree there rebuilds the env on every edit, `__pycache__` included.
  # Each wheel package keeps its `__init__.py`, because hatchling writes no
  # path for a missing directory.
  mkEditableProject =
    root: dir:
    ps.mkEditableProject {
      projectRoot = lib.fileset.toSource {
        root = dir;
        fileset = lib.fileset.unions (
          map (f: lib.fileset.maybeMissing (dir + "/${f}")) (
            [
              "pyproject.toml"
              "README.md"
              "LICENSE"
            ]
            ++
              map (p: "${p}/__init__.py")
                (lib.importTOML (dir + "/pyproject.toml")).tool.hatch.build.targets.wheel.packages
          )
        );
      };
      root = root + lib.removePrefix (toString ./.) (toString dir);
      python = devPython;
    };

  mkProject =
    name: projectRoot:
    ps.mkProject {
      projectRoot = ps.projectSource {
        src = projectRoot;
        name = "${name}-source";
      };
      python = devPython;
    };

  /*
    What `nix develop` puts on the path.  The two extras come from
    `pyproject.toml`, so the shell and the distribution read one list.
  */
  devEnvFrom =
    set:
    set.mkVirtualEnv "pynixd-dev-env" {
      pynixd = [
        "test"
        "docs"
      ];
      huggorm = [ ];
      vivarium-runner = [ ];
      reapi-proto = [ ];
      pynixd-fuse = [ "test" ];
    };
  shellEnv = devEnvFrom (devPythonSetAt huggorm.lib.defaultLane (toString ./.));
  guestEnv = devEnvFrom (devPythonSetAt huggorm.lib.defaultLane "/work");

  # The `nix daemon` of each lane `tests/suites.toml` names: the release that lane's huggorm Nix
  # patches, unpatched (nixidae/nixidae#1249). `defaultNix`, the default lane's, carries one patch
  # for a deadlock of the guests' builders.
  laneNix = {
    inherit (pkgs.nixVersions) nix_2_34 git;
    determinate = determinateNix;
  };
  # A lane's environment and its `nix daemon`, with this repository editable from `root`.
  lanesAt =
    root:
    lib.mapAttrs (lane: nix: {
      devEnv = devEnvFrom (devPythonSetAt lane root);
      inherit nix;
    }) laneNix;

  # The interpreter of `python -m nix_daemon_protocol.wirelog` in the Nix functional suite.
  # Nothing else goes in: vivarium's packages bring nixpkgs' anyio, and one venv holds one anyio
  # (nixidae/nixidae#1898).
  wirelogPython = nixvenv {
    python = pkgs.python3;
    packages = _: [
      daemon-protocol
      anyio
    ];
  };

  # **The type gate does not see huggorm, on purpose.** It reads `tests/`,
  # and `tests/differential` imports the oracle, so the imports there carry
  # `type: ignore[import-not-found]`. Putting `huggorm` in this
  # environment would tie a gate that must run everywhere to a C++
  # closure built against one version of Nix.

  /*
    The load test (`loadtest/`, nixidae/nixidae#1813): a scenario of builds
    against a live daemon, with what it recorded.

      nix run --file . internal.loadtest -- smoke --out ./load

    Its own interpreter with huggorm and no pynixd: it drives a daemon, any
    daemon, as a client does.
  */
  loadtest = pkgs.writeShellApplication {
    name = "pynixd-loadtest";
    runtimeInputs = [
      ((huggorm.lanes.${huggorm.lib.defaultLane}.pythonSetWith { }).mkVirtualEnv "pynixd-loadtest-env" {
        huggorm = [ ];
      })
    ];
    text = ''
      exec python ${
        lib.fileset.toSource {
          root = ./loadtest;
          fileset = ./loadtest;
        }
      }/loadtest.py "$@"
    '';
  };

  /*
    The fixer.  It rewrites files, so it is not named like a gate and nothing
    in CI runs it.

    `ruff format` and `ruff check --fix` exit 0 once they have rewritten what
    they found.  A CI step that calls them therefore passes on code that fails
    the check, and the rewrite is thrown away with the runner.  The gates in
    `checks` below call the non-mutating forms for that reason.
  */
  fix = pkgs.writeShellApplication {
    name = "pynixd-fix";
    runtimeInputs = [ pkgs.ruff ];
    text = ''
      ruff format .
      ruff check --fix .
    '';
  };

  /*
    The third-party packages of pynixd, nix-daemon-protocol and pynixd-store,
    without the three. zuban reads the three from the tree it checks
    (`mypy_path` in each `mypy.ini`), so a changed `.py` file builds no package.
  */
  typeEnv = nixvenv {
    python = pkgs.python3;
    packages =
      ps:
      let
        firstParty = [
          library
          daemon-protocol
          store
        ];
        dependencies = lib.concatMap (package: package.propagatedBuildInputs) firstParty;
      in
      # nixpkgs' anyio and not the fork: vivarium's packages bring nixpkgs' anyio, a venv
      # holds one, and the fork changes no type. The same for botocore, which moto brings.
      lib.subtractLists (
        firstParty
        ++ [
          anyio
          (botocoreFor pkgs.python3)
          kr8s
          httpx
          httpcore
        ]
      ) (lib.filter (package: package ? pythonModule) (lib.unique dependencies))
      ++ [
        ps.anyio
        (ps.callPackage "${sources.kappy}/nix/kr8s.nix" { src = sources.kr8s; })
        ps.pytest
        ps.moto
        ps.hypothesis
        # `docs/conf.py`'s hook takes a `Sphinx`; the docs build has its own environment.
        ps.sphinx
        # pynixd-fuse's: no packaged first-party project carries it.
        pyfuse3
        vivarium-runner
      ];
  };

  # One zuban run for each `mypy.ini`: nix-daemon-protocol and pynixd-store
  # are distributions of their own, each with its own `src/`. Each run's status
  # counts: a loop alone answers the last one's, and `check` runs this where
  # errexit is off.
  typeCheck = ''
    failed=0
    for project in . nix-daemon-protocol pynixd-store pynixd-fuse pynixd-containerfile pynixd-nel; do
      (cd "$project" && env -u PYTHONPATH zuban mypy --python-executable ${typeEnv}/lib/venv/bin/python) || failed=1
    done
    test "$failed" = 0
  '';

  /*
    `checks.format`, `checks.lint` and `checks.types` against the working tree,
    from `pynixd/`: `nix run --file . internal.check`. It runs each gate and
    exits 1 when any failed. `fix` rewrites what ruff can.
  */
  check = pkgs.writeShellApplication {
    name = "pynixd-check";
    runtimeInputs = [
      pkgs.ruff
      pkgs.zuban
    ];
    text = ''
      status=0
      ruff format --check . || status=1
      ruff check . || status=1
      (${typeCheck}) || status=1
      exit "$status"
    '';
  };

  # One derivation per gate, so a failure names which one, and each fails the
  # build rather than reporting into a log nobody reads.
  mkCheck =
    name: deps: text:
    pkgs.runCommand "pynixd-check-${name}" { nativeBuildInputs = deps; } ''
      cp -r ${checkSrc} src
      chmod -R +w src
      cd src
      ${text}
      touch "$out"
    '';

  /*
    Nix's own functional suite, against a plain daemon and against pynixd.

    One program per Nix version, and not one program: the scripts come out of
    a Nix's own source, so the client, the scripts and the control daemon have
    to be the same version.  `nix/functional-tests/README.md` gives the
    commands; `streams` is the mode that records both runs and compares the
    wire.

    Below the floor the suite does not describe a daemon this proxy claims to
    serve.  See the protocol matrix in nixidae's CLAUDE.md.
  */
  supportedNixFloor = "2.34";

  # Every `nixVersions.nix_2_*` at or above the floor, by attribute name.
  supportedNix =
    let
      named = lib.filterAttrs (name: _: lib.hasPrefix "nix_2_" name) pkgs.nixVersions;
    in
    # `tryEval`, because a removed version is still an attribute and reading
    # its `version` throws: `error: nix_2_10 has been removed`.  Asking the
    # floor without this filter fails the whole evaluation of this file.
    lib.filterAttrs (
      _: nix:
      let
        version = builtins.tryEval (lib.versions.majorMinor nix.version);
      in
      version.success && lib.versionAtLeast version.value supportedNixFloor
    ) named;

  # A guest session once for each supported Nix, as every guest's
  # `nix.package`: the daemon pynixd fronts and the client both.
  byNix =
    test:
    lib.mapAttrs (
      _: nix: test.extend { modules = [ { defaults.nix.package = lib.mkForce nix; } ]; }
    ) supportedNix;

  nixftLane = pkgs.callPackage ./nix/functional-tests/package.nix {
    nix = nixftNix;
    version = defaultNixName;
    pynixd = package;
    inherit wirelogPython;
  };

  nixFunctionalTests =
    lib.mapAttrs (
      version: nix:
      pkgs.callPackage ./nix/functional-tests/package.nix {
        inherit nix version;
        pynixd = package;
        inherit wirelogPython;
      }
    ) supportedNix
    // {
      # Determinate Nix as the client, the scripts and the control daemon (nixidae/nixidae#1250).
      determinate = pkgs.callPackage ./nix/functional-tests/package.nix {
        nix = determinateNix;
        testSource = sources.nix-determinate;
        version = "determinate";
        pynixd = package;
        inherit wirelogPython;
      };
    };

  # The workflow schema, the steps a job asks for by name, and the writer
  # that turns a workflow value into YAML. It takes `lib` and nothing else,
  # which is what lets this repository use it while pinning its own nixpkgs.
  ghalib = (import sources.ghanix { inherit lib; }).lib;

  # A workflow as a value.
  ciWorkflowValue = module: import module { inherit lib ghalib; };

  # The Nix a test runner installs: the one this repository pins, read when
  # the workflow runs, so a committed workflow does not name it
  # (nixidae/nixidae#1871). ci/workflows/bootstrap.nix says what a second
  # version on the machine cost.
  #
  # `select` names jobs of the extended workflow. A misspelt one would run no
  # job, and the run would be green.
  ciCases =
    select:
    let
      jobs = lib.remove "cases" (lib.attrNames ciTestWorkflows.extended.jobs);
      unknown = lib.subtractLists ([ "" ] ++ jobs) (lib.splitString "," select);
    in
    lib.throwIf (unknown != [ ])
      "select names no job: ${lib.concatStringsSep ", " unknown}. Jobs: ${lib.concatStringsSep ", " jobs}."
      # Without the `+N` nixpkgs adds for its own patches: no release has it.
      { nix = [ (lib.head (lib.splitString "+" defaultNixRelease.version)) ]; };

  # The workflows that run the tests. nixidae renders each one to
  # `.github/workflows/pynixd-<name>.yml`, with this directory as the working
  # directory of every step.
  ciTestWorkflows = {
    tests = ciWorkflowValue ./ci/workflows/tests.nix;
    extended = ciWorkflowValue ./ci/workflows/extended.nix;
    installer = ciWorkflowValue ./ci/workflows/installer.nix;
    gha-cache-probe = ciWorkflowValue ./ci/workflows/gha-cache-probe.nix;
    builder = ciWorkflowValue ./ci/workflows/builder.nix;
  };

  checks = {
    # The packaged pynixd's `sys.executable` starts the sandbox helper. A
    # `buildPythonApplication` wrapper failed this: every build on pynixd's
    # own route said `No module named 'pynixd_store'`.
    packagedHelper = pkgs.runCommand "pynixd-check-packaged-helper" { } ''
      ${package.venv}/lib/venv/bin/python -c 'import sys, pynixd_store.builder.child; print(sys.executable)'
      touch $out
    '';
    # The packaged daemon imports on every platform it ships to. On darwin a
    # module-level `os.CLONE_*` stopped `import pynixd`, and launchd restarted
    # the daemon for ten days.
    packagedImport = pkgs.runCommand "pynixd-check-packaged-import" { } ''
      ${package.venv}/lib/venv/bin/python -c 'import pynixd, pynixd.instance'
      touch $out
    '';
    # Which cgroup the NixOS module names for the builds, evaluated: no system builds.
    nixosModule =
      let
        eval = pynixd: evalWith { services.pynixd = pynixd; };
        evalWith =
          module:
          (pkgs.nixos {
            imports = [
              ./nix/nixos
              module
            ];
            services.pynixd = {
              enable = true;
              inherit package;
            };
            system.stateVersion = lib.trivial.release;
          }).config;
        buildCgroup =
          mode: local:
          (eval {
            inherit mode;
            settings.stores = lib.optionalAttrs (local != null) { inherit local; };
          }).services.pynixd.settings.pressure.build_cgroup or null;
        slice = "/sys/fs/cgroup/system.slice";
        relocated = {
          type = "local-socket";
          store_path = "/var/lib/pynixd-store";
        };
        # hetztop's store takes its features from nix.conf's settings.
        readsNixSettings =
          (pkgs.nixos (
            { config, ... }:
            {
              imports = [ ./nix/nixos ];
              services.pynixd = {
                enable = true;
                mode = "replace";
                inherit package;
                settings.stores.local = {
                  managed = true;
                  system_features = lib.unique config.nix.settings.system-features;
                };
              };
              system.stateVersion = lib.trivial.release;
            }
          )).config;
        # Where nix-daemon sits behind pynixd, and what waits for it: with a relay all of it, else nothing.
        upstream =
          local:
          let
            inherit
              (eval {
                mode = "replace";
                settings.stores = { inherit local; };
              })
              systemd
              ;
            name = "nix-daemon-upstream";
          in
          [
            (systemd.sockets ? ${name})
            (systemd.services ? ${name})
            (lib.any (p: lib.hasInfix name (p.name or "")) systemd.packages)
            (lib.elem "${name}.socket" systemd.services.pynixd.requires)
            (lib.elem "${name}.socket" systemd.services.pynixd.after)
          ];
        # The daemon that an operator starts when pynixd fails.
        fallbackDaemon =
          module:
          let
            inherit (eval ({ mode = "replace"; } // module)) systemd;
            name = "nix-daemon-fallback";
            socket = systemd.sockets.${name};
            service = systemd.services.${name};
            pulls = unit: unit.wantedBy ++ unit.requiredBy ++ unit.upheldBy;
          in
          {
            exists = systemd.sockets ? ${name} && systemd.services ? ${name};
            pulledIn =
              pulls socket != [ ]
              || pulls service != [ ]
              || lib.any (lib.hasInfix name) (
                systemd.services.pynixd.requires ++ systemd.services.pynixd.wants ++ systemd.services.pynixd.after
              );
          };
        fallbackSubstituters =
          substituters: pynixd:
          (evalWith {
            nix.settings.substituters = lib.mkForce substituters;
            services.pynixd = {
              mode = "replace";
            }
            // pynixd;
          }).systemd.services.nix-daemon-fallback.environment.NIX_CONFIG;
        ownCache = "http://127.0.0.1:8080";
        readsHttp.settings.stores.cachix = {
          type = "http-binary-cache";
          url = "https://example.cachix.org";
        };
        # `pynixd check-settings` runs in the build of each: `managed` alone is enough.
        settingsFiles =
          map
            (
              { mode, local }:
              (eval {
                inherit mode;
                settings.stores = { inherit local; };
              }).environment.etc."pynixd/pynixd.json".source
            )
            (
              lib.cartesianProduct {
                mode = [
                  "beside"
                  "replace"
                ];
                local = [
                  { managed = true; }
                  { managed = false; }
                ];
              }
            );
        nixConf =
          local:
          (eval {
            mode = "replace";
            settings.stores = { inherit local; };
          }).nix.extraOptions;
      in
      assert readsNixSettings.services.pynixd.settings.stores.local.system_features != [ ];
      assert lib.hasInfix "store = daemon" (nixConf {
        managed = true;
        postgres = { };
      });
      assert
        !lib.hasInfix "store = daemon" (nixConf {
          managed = true;
        });
      # A relay's builds run in the daemon's unit. A store that pynixd serves makes a cgroup of its own.
      assert buildCgroup "beside" { managed = false; } == "${slice}/nix-daemon.service";
      assert buildCgroup "replace" { managed = false; } == "${slice}/nix-daemon-upstream.service";
      assert buildCgroup "replace" { managed = true; } == null;
      assert buildCgroup "replace" null == null;
      assert buildCgroup "beside" relocated == null;
      assert lib.all lib.id (upstream {
        managed = false;
      });
      assert !lib.any lib.id (upstream { });
      assert
        !lib.any lib.id (upstream {
          managed = true;
        });
      assert (fallbackDaemon { }).exists;
      assert !(fallbackDaemon { }).pulledIn;
      # Never pynixd's own cache, and never none in its place: then the emergency builds a compiler.
      assert fallbackSubstituters [ ownCache ] { } == "substituters = https://cache.nixos.org";
      assert fallbackSubstituters [ ownCache ] readsHttp == "substituters = https://example.cachix.org";
      assert
        fallbackSubstituters [ "http://localhost/a%2Fb" "https://c.example/a%2Fb" ] { }
        == "substituters = https://c.example/a%%2Fb";
      assert fallbackSubstituters [ ] { } == "substituters = ";
      assert
        fallbackSubstituters [ ownCache ] { fallbackSubstituters = [ "https://mine.example" ]; }
        == "substituters = https://mine.example";
      assert !(fallbackDaemon { settings.stores.local.managed = false; }).exists;
      assert
        !(fallbackDaemon {
          settings.stores.local = {
            managed = true;
            postgres = { };
          };
        }).exists;
      pkgs.runCommand "pynixd-check-nixos-module" { inherit settingsFiles; } "touch $out";
    # `lib.buildbarn.render`'s markers through real Jsonnet: `env` becomes the
    # value of the environment variable, a `*File` option the file's text.
    # The frontend's client-certificate check carries its expression.
    buildbarnRender =
      let
        ca = pkgs.writeText "buildbarn-render-ca.pem" "test-ca";
        bb = import ./nix/buildbarn/lib.nix { inherit lib; };
        rendered = bb.render {
          worker = {
            enable = true;
            id.hostname = bb.env "NODE_NAME";
          };
          frontend = {
            enable = true;
            listen = {
              addresses = [ ":8980" ];
              tls = {
                keyPair = {
                  certificateFile = "/tls/tls.crt";
                  keyFile = "/tls/tls.key";
                };
                clientCertificateAuthoritiesFile = "${ca}";
                clientCertificateValidation = "contains(uris, 'spiffe://test/ci')";
              };
            };
          };
          storage.endpoint.address = "storage:8981";
          scheduler.clientEndpoint.address = "scheduler:8982";
          scheduler.workerEndpoint = {
            address = "scheduler:8983";
            tls.certificateAuthoritiesFile = "${ca}";
          };
        };
      in
      pkgs.runCommand "pynixd-check-buildbarn-render"
        {
          nativeBuildInputs = [
            pkgs.go-jsonnet
            pkgs.jq
          ];
          inherit (rendered) worker frontend;
          passAsFile = [
            "worker"
            "frontend"
          ];
        }
        ''
          jsonnet --ext-str NODE_NAME=n1 "$workerPath" > worker.json
          jq -e '.buildDirectories[0].runners[0].workerId.hostname == "n1"' worker.json
          jq -e '.scheduler.tls.serverCertificateAuthorities == "test-ca"' worker.json
          jsonnet "$frontendPath" > frontend.json
          jq -e '.grpcServers[1].authenticationPolicy.tlsClientCertificate | .clientCertificateAuthorities == "test-ca" and .validationJmespathExpression.expression == "contains(uris, '"'"'spiffe://test/ci'"'"')"' frontend.json
          touch $out
        '';
    # `remoteCompile.writeEnv`: a store path in the compile flags that the
    # worker's closure lacks fails the build, cc-wrapper's scrubbed
    # macro-prefix-map path does not; `check` refuses the same in a ninja
    # flags line; the seed is pinned; link variables stay out.
    buildbarnRemoteCompile =
      let
        rc = pkgs.callPackage ./nix/buildbarn/remote-compile.nix { } { closure = [ pkgs.hello ]; };
        salted = "NIX_CC_WRAPPER_TARGET_HOST_${pkgs.stdenv.cc.suffixSalt}";
      in
      pkgs.runCommand "pynixd-check-buildbarn-remote-compile" { } ''
        export ${salted}=1 NIX_LDFLAGS="-rpath $out/lib"
        scrubbed=${builtins.storeDir}/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-hello
        export NIX_CFLAGS_COMPILE="-isystem ${pkgs.hello}/include -fmacro-prefix-map=${pkgs.hello}=$scrubbed -frandom-seed=abc"
        ${rc.writeEnv} inside.env
        grep -qF "$scrubbed" inside.env
        echo "include_dirs = -I${pkgs.cowsay}/include" > flags.ninja
        if ${rc.check} flags.ninja 2> err; then
          echo "check accepted a flags line outside its closure" >&2
          exit 1
        fi
        grep -q '${pkgs.cowsay}' err
        grep -q 'frandom-seed=nixremote' inside.env
        ! grep -q 'frandom-seed=abc' inside.env
        ! grep -q NIX_LDFLAGS inside.env
        grep -q '^${salted}=1$' inside.env
        export NIX_CFLAGS_COMPILE="-isystem ${pkgs.cowsay}/include"
        if ${rc.writeEnv} outside.env 2> err; then
          echo "writeEnv accepted a store path outside its closure" >&2
          exit 1
        fi
        grep -q '${pkgs.cowsay}' err
        touch $out
      '';
    # A machine store on PostgreSQL needs `mode = "replace"`
    # (nixidae/nixidae#2227); a store under another root does not. The
    # machine's store needs a `managed` value in `beside` (nixidae/nixidae#2315).
    nixosAssertions =
      let
        failed =
          mode: local:
          map (a: a.message) (
            # A bare system fails NixOS's own assertions too: no file systems.
            lib.filter (a: !a.assertion && lib.hasPrefix "services.pynixd" a.message)
              (pkgs.nixos {
                imports = [ ./nix/nixos ];
                system.stateVersion = lib.trivial.release;
                services.pynixd = {
                  enable = true;
                  inherit mode package;
                  settings.stores.local = local;
                };
              }).config.assertions
          );
        postgres.conninfo = "host=db dbname=store";
        refused = failed "beside" {
          inherit postgres;
          managed = true;
        };
        undecided = failed "beside" { };
        cases = {
          beside = refused != [ ] && lib.hasInfix "mode = \"replace\"" (lib.head refused);
          replace = failed "replace" { inherit postgres; } == [ ];
          relocated =
            failed "beside" {
              inherit postgres;
              store_path = "/var/lib/pynixd-ha";
            } == [ ];
          undecided = lib.length undecided == 1 && lib.hasInfix "stores.local.managed" (lib.head undecided);
          managed = failed "beside" { managed = true; } == [ ];
          relay = failed "beside" { managed = false; } == [ ];
          replaceDefault = failed "replace" { } == [ ];
          replaceRelay = failed "replace" { managed = false; } == [ ];
        };
        wrong = lib.attrNames (lib.filterAttrs (_: ok: !ok) cases);
      in
      if wrong == [ ] then
        pkgs.runCommand "pynixd-check-nixos-assertions" { } "touch $out"
      else
        throw "checks.nixosAssertions: wrong in ${lib.concatStringsSep ", " wrong}";
    format = mkCheck "format" [ pkgs.ruff ] "ruff format --check .";
    # The Containerfile builder's unit tests run in its build.
    containerfile = containerfileBuilder;
    # NEL's tests run in its build, with the real evaluator. A gate of its own, as it needs huggorm's C++ closure.
    nel =
      let
        elsewhere = import ./. {
          inherit sources;
          pkgs = pkgs.extend (_: prev: { python3 = prev.python313; });
        };
      in
      lib.throwIf (elsewhere.packages.pynixd-nel.drvPath != nelPackage.drvPath)
        "checks.nel: a consumer with its own nixpkgs gets another pynixd-nel than the one tested here"
        (
          pkgs.linkFarm "pynixd-check-nel" {
            package = nelPackage;
            # Not in the package itself: an edit of the page would be a new pynixd on each host.
            examples = nel.overridePythonAttrs (old: {
              env = old.env // {
                PYNIXD_RULES_PAGE = "${./docs/rules.md}";
              };
            });
          }
        );
    # The shim against the pyfuse3 source it stands in for. The mount tests need /dev/fuse, which the sandbox lacks.
    # pynixd-fuse's tests that need no /dev/fuse; the mount tests skip here. The
    # environment is editable from /build/src, where the build copies the tree.
    fuse =
      pkgs.runCommand "pynixd-check-fuse"
        {
          nativeBuildInputs = [ (devEnvFrom (devPythonSetAt huggorm.lib.defaultLane "/build/src")) ];
          PYFUSE3_SRC = pkgs.python3Packages.pyfuse3.src;
        }
        ''
          if [ "$NIX_BUILD_TOP" != /build ]; then
            echo "the editable environment expects the build at /build, not $NIX_BUILD_TOP" >&2
            exit 1
          fi
          cp -r ${checkSrc} /build/src
          chmod -R +w /build/src
          cd /build/src/pynixd-fuse
          python -m pytest -p no:cacheprovider tests
          touch "$out"
        '';
    lint = mkCheck "lint" [ pkgs.ruff ] "ruff check .";
    types = mkCheck "types" [ pkgs.zuban ] typeCheck;
    # Sphinx treats a warning as an error, and nixidae's site build is the
    # only other build: nixidae/nixidae#1319.
    docs = pynixd-docs;
  };
  # The NixOS options page; docs/options.md reads it.
  optionsJson = import ./nix/shared/options-json.nix { inherit pkgs sources; } {
    source = "pynixd";
    options = ''
      (self.internal.pkgs.nixos {
        imports = [ self.nixosModules.default ];
        system.stateVersion = lib.trivial.release;
      }).options.services.pynixd'';
    inherit system;
  };

  pynixd-docs = pkgs.python3Packages.callPackage ./nix/docs.nix {
    pynixd = library;
    inherit nixvenv optionsJson;
    # The program: `graphviz` in this scope is the Python library.
    inherit (pkgs) graphviz;
  };

  guestArgs = {
    containerfileCases = pkgs.callPackage ./tests/derivations/containerfile.nix {
      inherit containerfile;
      pynixd-containerfile = containerfileBuilder;
    };
    pynixd-lib = library;
    src = testSrc;
    inherit vivariumLib;
    inherit agent krunVariables;
    devEnv = guestEnv;
    lanes = lanesAt "/work";
    nix = defaultNix;
    nixGit = pkgs.nixVersions.git;
    nixMasterSrc = sources.nix-master;
    nixFloor = pkgs.nixVersions."nix_${lib.replaceStrings [ "." ] [ "_" ] supportedNixFloor}";
    # The suites whose lines pynixd names: the guests' Nix, master (`build-remote.sh:113`) and Determinate's
    # (`provenance.sh`).
    nixFunctionalTests = [
      "${defaultNix.src}/tests/functional"
      "${sources.nix-master}/tests/functional"
      "${sources.nix-determinate}/tests/functional"
    ];
  };

  tests = rec {
    simple = pkgs.callPackage ./tests/derivations/simple {
      pynixd-lib = library;
    };
    pytest = pkgs.callPackage ./tests/derivations/pytest {
      pynixd-lib = library;
      nix = defaultNix;
      nixMasterSrc = sources.nix-master;
      inherit nixvenv;
      src = testSrc;
    };

    # The performance benchmarks, in a guest. Not a gate: they print numbers
    # and pass unless the run fails. `nix run --file . internal.tests.benchmark.driver
    # -- --out <abs>`.
    benchmark = withDefaultNix (
      pkgs.callPackage ./tests/derivations/benchmark {
        inherit package;
        src = testSrc;
        inherit vivariumLib;
        devEnv = guestEnv;
      }
    );

    # Each way of writing temporary roots on models of a slow disk, in a QEMU
    # guest. Not a gate on speed. `nix run --file . internal.tests.temp-roots.driver -- --out <abs>`.
    temp-roots = withDefaultNix (
      pkgs.callPackage ./tests/derivations/temp-roots {
        src = testSrc;
        inherit vivariumLib;
        devEnv = guestEnv;
      }
    );

    # Storms of trivial derivations through pynixd with no daemon and through
    # `nix daemon`, in a QEMU guest. Not a gate on speed.
    # `nix run --file . internal.tests.drv-storm.driver -- --out <abs>`.
    drv-storm = withDefaultNix (
      pkgs.callPackage ./tests/derivations/drv-storm {
        inherit package vivariumLib;
        src = testSrc;
        devEnv = guestEnv;
        nix = defaultNix;
      }
    );

    # pynixd's REAPI server, on recorded compiles. Needs `REAPI_RECORD` and more: tests/derivations/reapi.
    reapi = withDefaultNix (
      pkgs.callPackage ./tests/derivations/reapi {
        inherit package vivariumLib;
        src = testSrc;
        nix = defaultNix;
        runner = reapiRunner;
      }
    );

    # Siso inside derivations, over a REAPI socket per build: tests/derivations/reapi-session.
    reapi-session = withDefaultNix (
      pkgs.callPackage ./tests/derivations/reapi-session {
        inherit package vivariumLib siso;
        nix = defaultNix;
        runner = reapiRunner;
      }
    );

    # Each REAPI client inside derivations, on one project: tests/derivations/reapi-clients.
    reapi-clients = withDefaultNix (
      pkgs.callPackage ./tests/derivations/reapi-clients {
        inherit
          package
          vivariumLib
          siso
          reapiProto
          ;
        nix = defaultNix;
        runner = reapiRunner;
      }
    );

    # The same compiles on a builder in a second guest: tests/derivations/reapi-remote.
    reapi-remote = withDefaultNix (
      pkgs.callPackage ./tests/derivations/reapi-remote {
        inherit package vivariumLib;
        src = testSrc;
        nix = defaultNix;
        runner = reapiRunner;
      }
    );

    # A store path's files copied as a NAR stream or by the kernel, on btrfs,
    # XFS and ext4, in a QEMU guest. Not a gate on speed.
    # `nix run --file . internal.tests.copy-offload.driver -- --out <abs>`.
    copy-offload = withDefaultNix (
      pkgs.callPackage ./tests/derivations/copy-offload {
        src = testSrc;
        inherit vivariumLib;
        devEnv = guestEnv;
      }
    );

    # Which cgroup mechanism ends a memory-eating build before its machine stalls, in a
    # QEMU guest: nixidae/nixidae#1544. Not a gate on speed.
    # `nix run --file . internal.tests.memory-floor.driver -- --out <abs>`.
    memory-floor = withDefaultNix (
      pkgs.callPackage ./tests/derivations/memory-floor { inherit vivariumLib; }
    );

    # Whether page cache gives way in time for a build that grows fast, in a QEMU guest: nixidae/nixidae#2522.
    # `nix run --file . internal.tests.free-ahead.driver -- --out <abs>`.
    free-ahead = withDefaultNix (
      pkgs.callPackage ./tests/derivations/free-ahead {
        src = testSrc;
        inherit vivariumLib;
        devEnv = guestEnv;
      }
    );

    # What builds take from work outside their pod, with and without the limits that make them give way, in a
    # QEMU guest: nixidae/nixidae#2208.
    # `nix run --file . internal.tests.best-effort.driver -- --out <abs>`.
    best-effort = withDefaultNix (
      pkgs.callPackage ./tests/derivations/best-effort {
        src = testSrc;
        inherit vivariumLib;
        devEnv = guestEnv;
      }
    );

    # A large closure substituted from a local HTTP binary cache: curl, nix copy, and
    # pynixd with no daemon. Not a gate on speed.
    # `nix run --file . internal.tests.substitute-throughput.driver -- --out <abs>`.
    substitute-throughput = withDefaultNix (
      pkgs.callPackage ./tests/derivations/substitute-throughput {
        src = testSrc;
        inherit vivariumLib package;
        devEnv = guestEnv;
        nix = defaultNix;
      }
    );

    # The same suites in a guest, where cleanup is a poweroff rather than
    # a promise.
    guest = withDefaultNix (pkgs.callPackage ./tests/derivations/guest guestArgs);

    # The extended set (`@pytest.mark.extended`) of the suites `tests/suites.toml` flags, for the schedule
    # and by hand before a risky change (nixidae/nixidae#1247).
    guest-extended = withDefaultNix (
      pkgs.callPackage ./tests/derivations/guest (guestArgs // { extended = true; })
    );

    # The Nix functional suite in a UML guest, where cleanup is a poweroff
    # rather than a promise. `nix run --file . internal.tests.guest-nixft.driver
    # -- --out <abs>`. Issue #45.
    guest-nixft = withNixftNix (
      pkgs.callPackage ./tests/derivations/guest-nixft {
        pynixd-lib = library;
        src = testSrc;
        inherit vivariumLib;
        nixft = nixftLane;
      }
    );

    # The same suite with Determinate Nix as the client, the scripts and the control daemon. The guest's own Nix
    # stays the default one: `build-remote.sh` reaches it over `ssh-ng://localhost` (nixidae/nixidae#1250).
    guest-nixft-determinate = withDefaultNix (
      pkgs.callPackage ./tests/derivations/guest-nixft {
        pynixd-lib = library;
        src = testSrc;
        inherit vivariumLib;
        nixft = nixFunctionalTests.determinate;
        name = "nixft-determinate";
      }
    );

    # pynixd as the Nix daemon of a guest, against nix-daemon on another,
    # over the paths a user takes: a local build, `ssh-ng://` and
    # `--builders`.
    daemon = withDefaultNix (
      pkgs.callPackage ./tests/derivations/daemon {
        inherit package;
        inherit vivariumLib;
      }
    );

    # A sandboxed build runs its compile steps on Buildbarn, through the socket in its sandbox.
    buildbarn = withDefaultNix (
      pkgs.callPackage ./tests/derivations/buildbarn {
        inherit package;
        inherit vivariumLib;
      }
    );

    # The same, with storage and scheduler on a second machine, reached over mTLS.
    buildbarn-split = withDefaultNix (
      pkgs.callPackage ./tests/derivations/buildbarn-split {
        inherit package;
        inherit vivariumLib;
      }
    );

    # A running machine switched to pynixd and back, in each mode.
    switch = pkgs.callPackage ./tests/derivations/switch {
      inherit package;
      inherit vivariumLib;
      nixVersions = supportedNix;
    };

    # What an upgrade does to builds in flight; docs/design/upgrade-handover.md.
    handover = withDefaultNix (
      pkgs.callPackage ./tests/derivations/handover {
        inherit package;
        inherit vivariumLib;
      }
    );

    # An upgrade by switch hands over to the new pynixd, and the work in flight completes.
    upgrade = withDefaultNix (
      pkgs.callPackage ./tests/derivations/upgrade {
        inherit package;
        inherit vivariumLib;
      }
    );

    # nix-daemon, two pynixd and root's own Nix write one store at once. nixidae/nixidae#2317.
    shared-store = withDefaultNix (
      pkgs.callPackage ./tests/derivations/shared-store {
        inherit package;
        inherit vivariumLib;
      }
    );

    # The files of new paths are lost with the power, and the next start finds which. nixidae/nixidae#2404.
    power-loss = withDefaultNix (
      pkgs.callPackage ./tests/derivations/power-loss {
        inherit package;
        inherit vivariumLib;
      }
    );

    # A build no store takes launches a builder through vivarium's cloud API. nixidae/nixidae#1198.
    provisioning = withDefaultNix (
      pkgs.callPackage ./tests/derivations/provisioning {
        inherit package nelPackage;
        inherit vivariumLib;
        inherit (pynix.packages) pynix;
      }
    );

    # A system a store builds slowly goes to a native builder that registers with two controllers.
    last-resort-systems = withDefaultNix (
      pkgs.callPackage ./tests/derivations/last-resort-systems {
        inherit package;
        inherit vivariumLib;
      }
    );

    # A machine with every processor busy still builds, and an idle one fills up to its build limit.
    # nixidae/nixidae#2023.
    busy-machine = withDefaultNix (
      pkgs.callPackage ./tests/derivations/busy-machine {
        inherit package;
        inherit vivariumLib;
      }
    );

    # A build survives the loss of its only builder mid-build: crash, outage, silent address. nixidae/nixidae#1901.
    builder-takeover = withDefaultNix (
      pkgs.callPackage ./tests/derivations/builder-takeover {
        inherit package;
        inherit vivariumLib;
      }
    );

    # Two pynixd on one bucket store on PostgreSQL: the lease, its takeovers and its fences.
    # docs/design/upgrade-handover.md, "The lease"; nixidae/nixidae#1407.
    ha-lease = withDefaultNix (
      pkgs.callPackage ./tests/derivations/ha-lease {
        inherit package;
        inherit vivariumLib;
      }
    );
    # The same with the fence under test off in `pause` and `partition`: both phases must fail.
    ha-lease-control = withDefaultNix (
      pkgs.callPackage ./tests/derivations/ha-lease {
        inherit package;
        inherit vivariumLib;
        control = true;
      }
    );
    # A build survives a lease takeover of the HA pair, whose only builder dials it through a readiness-routed
    # address, as on sg1. nixidae/nixidae#1407.
    ha-builder-takeover = withDefaultNix (
      pkgs.callPackage ./tests/derivations/ha-builder-takeover {
        inherit package;
        inherit vivariumLib;
      }
    );

    # A build on a build pod survives a lease takeover of the HA pair: sg1's shape. nixidae/nixidae#1407.
    ha-build-pods = withDefaultNix (
      pkgs.callPackage ./tests/derivations/ha-build-pods {
        inherit package vivariumLib phaseKr8s;
        k8sModule = vivarium.nixosModules.k8s;
      }
    );

    # Copies between two guests as deltas, against the NAR route, with a collection during an open delta.
    # nixidae/nixidae#1976.
    delta-transfer = withDefaultNix (
      pkgs.callPackage ./tests/derivations/delta-transfer {
        inherit package;
        inherit vivariumLib;
      }
    );

    # A pod on a kubeadm node as a builder: the real provider and API server. nixidae/nixidae#1560.
    provisioning-kubernetes = withDefaultNix (
      pkgs.callPackage ./tests/derivations/provisioning-kubernetes {
        inherit package vivariumLib phaseKr8s;
        k8sModule = vivarium.nixosModules.k8s;
      }
    );
    provisioning-kubernetes-krun = withDefaultNix (
      pkgs.callPackage ./tests/derivations/provisioning-kubernetes {
        inherit package vivariumLib phaseKr8s;
        k8sModule = vivarium.nixosModules.k8s;
        krun = true;
      }
    );
    # The ways to run builds on a Kubernetes node, side by side on the same workloads: nixidae/nixidae#1544.
    # Measurements, by hand. `nix run --file . internal.tests.kubernetes-builders.driver -- --out <abs> --offline`.
    kubernetes-builders = withDefaultNix (
      pkgs.callPackage ./tests/derivations/kubernetes-builders {
        inherit package vivariumLib phaseKr8s;
        k8sModule = vivarium.nixosModules.k8s;
      }
    );
    # Central's local store pynixd's own, every build on a build pod: sg1's mode. nixidae/nixidae#1907.
    provisioning-kubernetes-managed = withDefaultNix (
      pkgs.callPackage ./tests/derivations/provisioning-kubernetes {
        inherit package vivariumLib phaseKr8s;
        k8sModule = vivarium.nixosModules.k8s;
        central = "managed";
      }
    );
    # The same with the store in a bucket. nixidae/nixidae#1908.
    # On RustFS: sg1's mode to be.
    provisioning-kubernetes-s3 = withDefaultNix (
      pkgs.callPackage ./tests/derivations/provisioning-kubernetes {
        inherit package vivariumLib phaseKr8s;
        k8sModule = vivarium.nixosModules.k8s;
        central = "s3";
      }
    );
    # In a directory: the same phase, with no S3 server.
    provisioning-kubernetes-file = withDefaultNix (
      pkgs.callPackage ./tests/derivations/provisioning-kubernetes {
        inherit package vivariumLib phaseKr8s;
        k8sModule = vivarium.nixosModules.k8s;
        central = "file";
      }
    );

    # The EC2 builder's boot path: the real provider, a fake endpoint, a guest with no Nix. nixidae/nixidae#1420.
    provisioning-ec2 = withDefaultNix (
      pkgs.callPackage ./tests/derivations/provisioning-ec2 {
        inherit package vivariumLib;
        tarball = installerTarball;
      }
    );
    provisioning-gha = withDefaultNix (
      pkgs.callPackage ./tests/derivations/provisioning-gha {
        inherit package vivariumLib;
        tarball = installerTarball;
        workflow = ciTestWorkflows.builder;
      }
    );

    # The tarball installed on a guest with no Nix.
    installer = pkgs.callPackage ./tests/derivations/installer {
      inherit package vivariumLib;
      tarball = installerTarball;
    };

    daemonByNix = byNix daemon;
    switchByNix = byNix switch;
  };

  shellWith =
    { devEnv, nix }:
    pkgs.callPackage ./nix/shell.nix {
      inherit agent devEnv nix;
      inherit (vivarium.packages) vivarium;
      nixGit = pkgs.nixVersions.git;
      nixMasterSrc = sources.nix-master;
      nixpkgsPath = pkgs.path;
    };
  shell = shellWith {
    devEnv = shellEnv;
    nix = defaultNix;
  };
  # The shell of each lane in `tests/suites.toml`: `NIX_BIN` and huggorm of that lane, for the scheduled workflow.
  laneShells = lib.mapAttrs (_: shellWith) (lanesAt (toString ./.));
in

{
  packages = {
    default = package;
    pynixd = package;
    pynixd-nel = nelPackage;
    pynixd-lib = library;
    pynixd-agent = agent;
    pynixd-launcher = launcher;
    nix-daemon-protocol = daemon-protocol;
    pynixd-store = store;
    pynixd-containerfile = containerfileBuilder;
    # The seccomp profile of a build pod's sandbox container; nixkube's node DaemonSet installs it.
    builder-seccomp = import ./nix/builder-seccomp.nix { inherit pkgs; };
    inherit (buildbarn) bb-storage bb-remote-execution siso;
  };
  lib.buildbarn = import ./nix/buildbarn/lib.nix { inherit lib; } // {
    inherit remoteCompile;
    chromium = sisoChromium;
  };
  lib.containerfile = containerfile;
  lib.reapi = {
    toolchain = import ./nix/reapi/toolchain.nix { inherit lib; };
    chromium = import ./nix/reapi/chromium.nix {
      inherit lib;
      inherit (buildbarn) siso;
    };
  };
  nixosModules = {
    default = ./nix/nixos;
    buildbarn = ./nix/buildbarn/module.nix;
  };
  easykubenixModules = { };
  inherit checks;
  docs.default = pynixd-docs;
  inherit shell ciTestWorkflows ciCases;

  # Not public: the names may change without notice.
  internal = {
    # `default` is the suite of `defaultNix`, for a command that names no version.
    nixFunctionalTests = nixFunctionalTests // {
      default = nixFunctionalTests.${defaultNixName};
    };
    inherit
      pkgs
      reapiRunner
      krun
      buildbarn
      specifictest
      fix
      check
      loadtest
      tests
      laneShells
      defaultNix
      darwinVmVariables
      darwinVmEnv
      venv
      krunDarwinVariables
      krunDarwinEnv
      chromiumBase
      ;
    installer = installerTarball;
  };
}
