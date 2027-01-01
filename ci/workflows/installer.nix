# pynixd's tarball on GitHub's runners: nixidae/nixidae#1365.
#
# `tarball` builds `internal.installer` per system with Nix from the action.
# `runner` installs that tarball on a fresh runner, with pynixd as the only
# daemon, and builds the same tarball again through it: every path of it is a
# substitution or a build that pynixd serves. Its out path must be the one
# `tarball` built. nixidae renders this to `.github/workflows/pynixd-installer.yml`.
#
# Linux and darwin are separate jobs at each stage, and each publishes its own
# tarballs: a job waits on its whole matrix, and macOS runners queue for half an
# hour or are cancelled, which held back the Linux tarballs that EC2 builders
# install (nixidae/nixidae#1198).
{
  lib,
  ghalib,
}:
let
  # nix-daemon builds the tarball: a pynixd that cannot build must not hold back
  # the tarball that repairs it.
  inherit (import ./bootstrap.nix { inherit lib; }) bootstrap settings;
  tarballBootstrap = lib.mkMerge [
    bootstrap
    { nix.install.daemon = "nix"; }
  ];

  # The daemon of the tarball under test, alone: a builder or a second cache
  # could do the work that a job here proves pynixd does.
  underTest = install: {
    checkout.enable = true;
    nix.cachix.enable = false;
    remoteBuilder.enable = false;
    nix.install = {
      enable = true;
      daemon = "pynixd";
      pynixdGhaCache = false;
      inherit settings;
    }
    // install;
  };
  inherit (ghalib) steps;

  linuxRows = [
    {
      runner = "ubuntu-latest";
      system = "x86_64-linux";
    }
    {
      runner = "ubuntu-24.04-arm";
      system = "aarch64-linux";
    }
  ];
  # pynixd builds darwin derivations with no nix-daemon: nixidae/nixidae#1367.
  darwinRows = [
    {
      runner = "macos-latest";
      system = "aarch64-darwin";
    }
  ];
  artifactName = "pynixd-tarball-\${{ matrix.system }}";
  # One tarball per system, installed on each volume a Mac can give /nix: macOS's
  # case-insensitive default, and the case-sensitive one a Linux builder's names need.
  darwinRunnerRows = map (row: row // { volume = "case-insensitive"; }) darwinRows ++ [
    {
      runner = "macos-latest";
      system = "aarch64-darwin";
      volume = "case-sensitive";
    }
  ];

  tarballJob = rows: {
    runs-on = "\${{ matrix.runner }}";
    strategy = {
      fail-fast = false;
      matrix.include = rows;
    };
    timeout-minutes = 60;
    ghanix = tarballBootstrap;
    steps = [
      {
        name = "Build the tarball";
        run = "nix build --file . internal.installer --print-out-paths --out-link tarball > out-path";
      }
      {
        name = "Collect the tarball";
        # `.tar.zst` on Linux, `.tar.xz` on darwin (`nix/installer/default.nix`).
        # `publish-named` downloads each system's artifact into one directory, so it needs a path file per system.
        env.SYSTEM = "\${{ matrix.system }}";
        run = ''mkdir -p upload && cp -L tarball/pynixd-*.tar.* out-path upload/ && cp out-path "upload/out-path-$SYSTEM"'';
      }
      (steps.uploadArtifact {
        inherit artifactName;
        # Under the working directory, `pynixd/`; download-artifact writes to the workspace's top.
        path = "upload";
        cond = null;
      })
    ];
  };

  runnerJob = needs: rows: {
    inherit needs;
    runs-on = "\${{ matrix.runner }}";
    strategy = {
      fail-fast = false;
      matrix.include = rows;
    };
    timeout-minutes = 60;
    ghanix = underTest {
      pynixdArtifact = artifactName;
      # A Linux row has no `volume`; the step reads it on macOS alone.
      macosVolume = "\${{ matrix.volume }}";
    };
    steps = [
      {
        name = "pynixd is the only daemon";
        # `pgrep -x`, not `pidof`: macOS has no `pidof`.
        run = ''if [ "$RUNNER_OS" = macOS ]; then sudo launchctl print system/org.nixidae.pynixd > /dev/null; else systemctl is-active pynixd.service; fi && ! pgrep -x nix-daemon && nix store info'';
      }
      {
        name = "/nix is the volume asked for, and use-case-hack follows it";
        "if" = "runner.os == 'macOS'";
        env.VOLUME = "\${{ matrix.volume }}";
        run = ''if [ "$VOLUME" = case-sensitive ]; then fs="Case-sensitive APFS" hack=false; else fs=APFS hack=true; fi && test "$(diskutil info -plist /nix | plutil -extract FilesystemName raw -)" = "$fs" && test "$(nix config show use-case-hack)" = "$hack"'';
      }
      {
        name = "Build the tarball through pynixd";
        run = ''nix build --file . internal.installer --print-out-paths --no-link > rebuilt && diff "$RUNNER_TEMP/pynixd-tarball/out-path" rebuilt'';
      }
      {
        name = "pynixd's journal";
        "if" = "\${{ !cancelled() }}";
        # launchd's job writes to the file its plist names (`nix/installer/default.nix`).
        run = ''if [ "$RUNNER_OS" = macOS ]; then sudo cat /var/log/pynixd.log; else sudo journalctl -u pynixd.service --no-pager; fi'';
      }
    ];
  };

  /*
    The release `nix.install.pynixdTarball` names, its tarballs replaced from
    main once their systems' `runner` passed. One tag, moved to the commit each
    time where GitHub allows it. The notes name the commit that built what it holds. `pynixd-`
    names the source: every source shares one tag namespace.
  */
  publishJob = needs: pattern: {
    inherit needs;
    "if" = "github.ref == 'refs/heads/main'";
    runs-on = "ubuntu-latest";
    timeout-minutes = 15;
    permissions.contents = "write";
    # A later run waits, so two jobs never replace the assets at once.
    concurrency = {
      group = "pynixd-installer-publish";
      cancel-in-progress = false;
    };
    ghanix.freeDiskSpace.enable = false;
    steps = [
      {
        name = "Download the tarballs";
        uses = "actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333"; # main
        timeout-minutes = 10;
        "with" = {
          inherit pattern;
          path = "\${{ runner.temp }}/release";
          merge-multiple = true;
        };
      }
      {
        name = "Replace the release";
        timeout-minutes = 10;
        shell = "bash";
        # This job has no checkout, so the workflow-wide `pynixd` directory
        # does not exist, and the runner fails the step before bash starts.
        working-directory = "/";
        env = {
          GH_TOKEN = "\${{ github.token }}";
          # With no checkout, `gh` has no `.git` to read the repository from.
          GH_REPO = "\${{ github.repository }}";
          TAG = "pynixd-installer";
        };
        run = lib.concatStringsSep " && " [
          ''cd "$RUNNER_TEMP/release"''
          # Each call names itself: a 403 says only "not accessible", not which call.
          ''echo "publish: release" >&2''
          ''(gh release view "$TAG" > /dev/null 2>&1 || gh release create "$TAG" --target "$GITHUB_SHA" --prerelease --title "pynixd installer" --notes "pynixd as the only Nix daemon of a machine: nixidae/nixidae#1365")''
          ''echo "publish: move the tag" >&2''
          # GitHub refuses the move when a workflow file changed on main during the run: a job's token never has
          # `workflows=write` (nixidae/nixidae#2474). Only a reader of the tag sees that, and the files are what
          # machines fetch, so the job goes on. A refusal prints GitHub's answer: `X-Accepted-GitHub-Permissions` names what the token lacks.
          ''(gh api -i -X PATCH "repos/$GITHUB_REPOSITORY/git/refs/tags/$TAG" -f sha="$GITHUB_SHA" -F force=true > "$RUNNER_TEMP/tag-move" || { grep -iE "^(HTTP/|x-accepted-github-permissions|x-github-request-id)|message" "$RUNNER_TEMP/tag-move" >&2; echo "::warning title=The tag stays where it was::The notes of the release name the commit."; })''
          ''echo "publish: upload" >&2''
          # `--clobber` deletes the old files first. An upload that fails after that leaves the pools with no installer.
          ''(gh release upload "$TAG" pynixd-*.tar.* --clobber || { sleep 15; gh release upload "$TAG" pynixd-*.tar.* --clobber; } || { sleep 60; gh release upload "$TAG" pynixd-*.tar.* --clobber; })''
          ''echo "publish: notes" >&2''
          ''gh release edit "$TAG" --notes "pynixd as the only Nix daemon of a machine: nixidae/nixidae#1365. Built from $GITHUB_SHA."''
        ];
      }
    ];
  };

  /*
    The same tarballs under names whose content never changes (`ci/publish_installers.py`), in a release of
    their own. Not a step of `publishJob`: a fault here must not hold back the tarballs there.
  */
  publishNamedJob = needs: pattern: {
    inherit needs;
    "if" = "github.ref == 'refs/heads/main'";
    runs-on = "ubuntu-latest";
    timeout-minutes = 15;
    permissions.contents = "write";
    # A later run waits: each run deletes old tarballs from what it read.
    concurrency = {
      group = "pynixd-installers-publish";
      cancel-in-progress = false;
    };
    ghanix = {
      checkout.enable = true;
      freeDiskSpace.enable = false;
    };
    steps = [
      {
        name = "Download the tarballs";
        uses = "actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333"; # main
        timeout-minutes = 10;
        "with" = {
          inherit pattern;
          path = "\${{ runner.temp }}/release";
          merge-multiple = true;
        };
      }
      {
        name = "Publish what has no name yet";
        timeout-minutes = 10;
        env = {
          GH_TOKEN = "\${{ github.token }}";
          GH_REPO = "\${{ github.repository }}";
          TAG = "pynixd-installers";
        };
        run = lib.concatStringsSep " && " [
          ''(gh release view "$TAG" > /dev/null 2>&1 || gh release create "$TAG" --target "$GITHUB_SHA" --prerelease --title "pynixd installers by name" --notes "Each file has the hash of its store path in its name, and its content never changes: nixidae/nixidae#2347. A file is deleted after 90 days, unless it is the newest of its system.")''
          ''python3 ci/publish_installers.py "$TAG" "$RUNNER_TEMP/release"''
        ];
      }
    ];
  };

  # A path no cache holds before this run: its build is this run's alone.
  probe = ''nix build --impure --print-out-paths --no-link --expr '(import ./. { }).internal.pkgs.runCommand "pynixd-gha-cache-probe" { run = builtins.getEnv "RUN"; } "echo $run > $out"' '';
  cacheJob = needs: steps: {
    inherit needs;
    runs-on = "ubuntu-latest";
    timeout-minutes = 30;
    env.RUN = "\${{ github.run_id }}-\${{ github.run_attempt }}";
    ghanix = underTest {
      pynixdArtifact = "pynixd-tarball-x86_64-linux";
      pynixdGhaCache = true;
    };
    steps = steps ++ [
      {
        name = "pynixd's journal";
        "if" = "\${{ !cancelled() }}";
        run = "sudo journalctl -u pynixd.service --no-pager";
      }
    ];
  };
in
{
  name = "installer";

  on = {
    push.branches = [ "**" ];
    workflow_dispatch = null;
  };

  jobs = {
    tarball = tarballJob linuxRows;
    tarball-darwin = tarballJob darwinRows;
    runner = runnerJob "tarball" linuxRows;
    runner-darwin = runnerJob "tarball-darwin" darwinRunnerRows;

    /*
      The GitHub Actions cache store (nixidae/nixidae#1377): `cache-write`
      builds a path of this run and uploads it, and `cache-read`, on a fresh
      runner, substitutes it and builds nothing. The fake service of the
      unit tests holds pynixd's reading of the protocol; this is the proof.
    */
    cache-write = cacheJob "tarball" [
      {
        name = "Build a path of this run";
        run = "${probe}> probe";
      }
    ];
    cache-read =
      cacheJob
        [ "tarball" "cache-write" ]
        [
          {
            name = "Substitute the path of this run";
            run = "${probe}--max-jobs 0";
          }
        ];

    publish = publishJob "runner" "pynixd-tarball-*-linux";
    publish-darwin = publishJob "runner-darwin" "pynixd-tarball-*-darwin";
    publish-named = publishNamedJob "runner" "pynixd-tarball-*-linux";
    publish-named-darwin = publishNamedJob "runner-darwin" "pynixd-tarball-*-darwin";
  };
}
