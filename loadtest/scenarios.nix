/**
  Named load test scenarios. nixidae/nixidae#1813.

  A scenario is a list of phases. A phase builds `count` derivations of one
  workload kind (`workloads.nix`) with `params`, starting `at` seconds after
  the run starts:

  - `shape = "clients"`: one build request per derivation, `concurrency`
    of them at once. Each build has its own client-side latency.
  - `shape = "request"`: one request for every derivation of the phase.
    That is how `nix build` with many targets asks, and the daemon's slot
    rules read that request's `max-jobs`.

  `scale` multiplies every `count`, so a scenario runs small for a check and
  large for a load. `max-jobs` is the driver's `--max-jobs`, one for the run:
  Nix sends it once, when a connection opens.
*/
{
  scale ? 1,
  memoryMiB ? 2048,
}:
let
  times = count: if count * scale < 1 then 1 else builtins.ceil (count * scale);
  phase =
    {
      name,
      workload,
      count,
      params ? { },
      at ? 0,
      shape ? "clients",
      concurrency ? 16,
    }:
    {
      inherit
        name
        workload
        params
        at
        shape
        concurrency
        ;
      count = times count;
    };
in
{
  /**
    One minute: each kind once or a few times, a failure included.
    The check that the driver and the daemon work.
  */
  smoke = [
    (phase {
      name = "parallel";
      workload = "cpu";
      count = 8;
      params.seconds = 2;
      concurrency = 8;
    })
    (phase {
      name = "tiny";
      workload = "tiny";
      count = 8;
      at = 5;
    })
    (phase {
      name = "chain";
      workload = "chain";
      count = 1;
      params.depth = 5;
      at = 5;
    })
    (phase {
      name = "memory";
      workload = "memory";
      count = 1;
      params = {
        mib = 256;
        seconds = 5;
      };
      at = 5;
    })
    (phase {
      name = "io";
      workload = "io";
      count = 1;
      params = {
        mib = 128;
        seconds = 5;
      };
      at = 5;
    })
    (phase {
      name = "fail";
      workload = "fail";
      count = 1;
      at = 5;
    })
  ];

  /**
    nixidae/nixidae#1808: short builds behind a long compile. A short build
    should not wait many times its own length.
  */
  small-behind-heavy = [
    (phase {
      name = "heavy";
      workload = "cpu";
      count = 1;
      params = {
        seconds = 600;
        cores = 16;
        preferLocal = true;
      };
    })
    (phase {
      name = "small";
      workload = "cpu";
      count = 500;
      params.seconds = 1;
      at = 30;
      concurrency = 32;
    })
  ];

  /**
    Many short builds in one request, as `nix build` with many targets asks.
  */
  fan-out = [
    (phase {
      name = "fan-out";
      workload = "cpu";
      count = 2000;
      params.seconds = 1;
      shape = "request";
    })
  ];

  /**
    Builds that hold memory, beside short builds: the limit should fall
    once the builds stall on memory, and not before.
  */
  memory-squeeze = [
    (phase {
      name = "hogs";
      workload = "memory";
      count = 8;
      params = {
        mib = memoryMiB;
        seconds = 120;
        preferLocal = true;
      };
      concurrency = 8;
    })
    (phase {
      name = "small";
      workload = "cpu";
      count = 200;
      params.seconds = 1;
      at = 20;
      concurrency = 16;
    })
  ];

  /**
    Builds that write and sync, beside short builds: the I/O signal of the limit.
  */
  io-squeeze = [
    (phase {
      name = "writers";
      workload = "io";
      count = 8;
      params = {
        mib = 1024;
        seconds = 120;
        preferLocal = true;
      };
      concurrency = 8;
    })
    (phase {
      name = "small";
      workload = "cpu";
      count = 200;
      params.seconds = 1;
      at = 20;
      concurrency = 16;
    })
  ];

  /**
    Everything at once: a compile, memory, I/O, chains and short builds.
  */
  mixed = [
    (phase {
      name = "compile";
      workload = "compile";
      count = 1;
    })
    (phase {
      name = "hogs";
      workload = "memory";
      count = 4;
      params = {
        mib = memoryMiB;
        seconds = 90;
      };
      at = 10;
      concurrency = 4;
    })
    (phase {
      name = "writers";
      workload = "io";
      count = 4;
      params.seconds = 90;
      at = 10;
      concurrency = 4;
    })
    (phase {
      name = "chains";
      workload = "chain";
      count = 10;
      at = 20;
      concurrency = 10;
    })
    (phase {
      name = "small";
      workload = "cpu";
      count = 400;
      params.seconds = 1;
      at = 20;
      concurrency = 32;
    })
  ];
}
