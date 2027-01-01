# Jobs that boot guests: pynixd's suites through the guest driver, and a test in the Nix sandbox.
{ lib, ghalib }:
let
  pinned = import ./pinned.nix { inherit lib ghalib; };
  # Guests in the Nix sandbox, which read nothing of the machine's daemon.
  inherit (import ./bootstrap.nix { inherit lib; }) divertedStores;

  evidence =
    args:
    ghalib.steps.uploadArtifact (
      {
        name = "Keep the run's evidence";
      }
      // args
    );

  allSuites = lib.attrNames (builtins.fromTOML (builtins.readFile ../../tests/suites.toml));
in
rec {
  /**
    The jobs of `suites` for one run of several suites: one job for each
    suite of `alone`, and `<job>-rest` for the others. A runner has four
    processors: all eight guests on one took 43 minutes, and apart they take
    about 12.

    # Inputs

    `job`
    : Start of each job's name, and of its artifact's after `pynixd-`

    `of`
    : The suites of the run, all of them by default

    `alone`
    : The suites with a runner of their own

    `name`, `env`, `pytestArguments`, `timeoutMinutes`
    : As `suites` takes them; `pytestArguments` go to each suite's pytest

    # Type

    ```
    apart :: AttrSet -> AttrSet
    ```
  */
  apart =
    {
      job,
      of ? allSuites,
      alone,
      name,
      env ? { },
      pytestArguments ? "",
      timeoutMinutes,
    }:
    let
      runs = lib.genAttrs alone (suite: [ suite ]) // {
        rest = lib.subtractLists alone of;
      };
    in
    lib.mapAttrs' (
      run: members:
      lib.nameValuePair "${job}-${run}" (suites {
        inherit env timeoutMinutes;
        name = "${name}: ${lib.concatStringsSep ", " members}";
        arguments =
          lib.concatMapStringsSep " " (suite: "--only ${suite}") members
          + lib.optionalString (pytestArguments != "") " -- ${pytestArguments}";
        artifact = "pynixd-${job}-${run}";
      })
    ) runs;

  /**
    A build VM in a QEMU guest on a runner, a VM itself: it took from 88 s to
    over 600 s there, and 13 s on a host with one level less
    (nixidae/nixidae#2350). While it runs, all else in its guest nearly
    stands: a read of the database took 40 s, and the tests beside it failed
    (nixidae/nixidae#2503).
  */
  withoutTheNestedVm = "--deselect=tests/root/test_build_vm_users.py";

  /**
    A job that runs suites in the guests a developer runs: the driver on the
    runner, in container guests.

    # Inputs

    `name`
    : Name of the step that runs the suites

    `arguments`
    : Arguments of the driver after `--out ./out`

    `env`
    : Environment of the driver, for its knobs

    `artifact`
    : Name of the artifact that keeps the run's output

    `timeoutMinutes`
    : Limit of the job
  */
  suites =
    {
      name,
      arguments ? "",
      env ? { },
      artifact,
      timeoutMinutes,
    }:
    pinned.divertedJob {
      runs-on = "ubuntu-latest";
      timeout-minutes = timeoutMinutes;
      ghanix = {
        openKvm.enable = true;
        # virtiofsd holds a descriptor per inode a guest knows (nixidae/nixidae#1798).
        limits.enable = true;
      };
      steps = [
        # A container guest lives in a scope of the user's systemd, and each suite wants `io` in it
        # beside `cpu` and `memory` (vivarium's `recipes/suite.py`). Ubuntu delegates no `io` to a user.
        {
          name = "Delegate every cgroup controller to the runner user";
          run = "sudo mkdir -p /etc/systemd/system/user@.service.d; printf '[Service]\\nDelegate=yes\\n' | sudo tee /etc/systemd/system/user@.service.d/delegate.conf; sudo systemctl daemon-reload; sudo systemctl restart user@$(id -u).service; systemd-run --user --scope --quiet -p Delegate=yes sh -c 'cat /sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)/cgroup.controllers' | grep -w io";
        }
        {
          inherit name env;
          run = "nix run --file . internal.tests.guest.driver -- --out ./out${
            lib.optionalString (arguments != "") " ${arguments}"
          }";
        }
        (evidence {
          artifactName = artifact;
          path = "out";
        })
      ];
    };

  /**
    A job that builds the tests of `tests`, an attribute of `internal.tests`
    to the name of its step, each with its guests in the Nix sandbox. A red
    job keeps what each attempt wrote: its events, consoles and journals.

    # Inputs

    `artifact`
    : Name of the artifact of a red run

    `tests`
    : List of `{ attr, name }`

    `timeoutMinutes`
    : Limit of the job

    `ghanix`
    : More ghanix options for the job
  */
  sandboxed =
    {
      artifact,
      tests,
      timeoutMinutes ? 90,
      ghanix ? { },
    }:
    {
      runs-on = "ubuntu-latest";
      timeout-minutes = timeoutMinutes;
      ghanix = lib.mkMerge [
        divertedStores
        ghanix
      ];
      steps =
        map (test: {
          inherit (test) name;
          run = "nix build --file . internal.tests.${test.attr} --no-link --print-build-logs";
        }) tests
        ++ [
          # An attempt is an output of its own, and a red one is kept. Evaluated and not built: one that never ran
          # stays so.
          {
            name = "Collect what the attempts wrote";
            "if" = "failure()";
            run = "mkdir evidence; for test in ${
              lib.concatMapStringsSep " " (test: test.attr) tests
            }; do attempt=$(nix eval --raw --file . \"internal.tests.$test.attempt.outPath\"); if [ -e \"$attempt\" ]; then cp -rL --no-preserve=mode \"$attempt\" \"evidence/$test\"; fi; done; ls evidence";
          }
          (evidence {
            artifactName = artifact;
            path = "evidence";
            cond = "failure()";
          })
        ];
    };
}
