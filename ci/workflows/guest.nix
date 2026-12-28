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
in
{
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
