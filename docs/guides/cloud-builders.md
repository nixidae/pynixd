# Start builders in a cloud

pynixd can start a machine when a build waits, and end the machine when it is
idle. It starts EC2 spot instances, GitHub Actions jobs, Macs at NoMac and
Kubernetes pods. This is an experiment, and you pay for the machines.

This guide uses EC2. The [last section](#other-providers) has the differences for
the others.

## What you need

- **An address that the machines can reach.** Each machine connects to pynixd as a
  [reverse builder](reverse-builder.md). It needs the port of `reverse_acceptor`,
  2235 by default.
- **AWS credentials.** pynixd runs as root and looks where the AWS tools look: the
  profile that you name, the environment, or the role of the instance. The example
  names the profile `pynixd`, so put it in `/root/.aws/credentials` first. pynixd
  does not start when the named profile does not exist.
- **Permissions** for the calls that pynixd makes with these credentials. The section
  [Permissions in AWS](#permissions-in-aws) has all of them, and a policy to copy.
- **An account that may use spot.** An account that never used spot has no role for it.
  Make the role once, as an administrator:
  `aws iam create-service-linked-role --aws-service-name spot.amazonaws.com`. AWS also
  limits the spot vCPUs of an account in each region. The limit of a new account can be
  5, and one `c8g.4xlarge` needs 16. Ask for more in Service Quotas.
- **A subnet with a way out.** A machine downloads pynixd from GitHub and connects to
  you. Nothing connects to the machine.

You make no keys for the machines. pynixd gives each one a token that works once. An
empty `authorized_builder_keys` admits only machines with such a token. When you also
have reverse builders of your own, list their keys there.

## Configure a pool

```{literalinclude} cloud-builders.nix
:language: nix
```

- A **template** says what to start. pynixd tries `instance_types` in order, and
  takes the next one when AWS has no spot capacity. All must have the CPU in `arch`.
- A **pool** says when to start it. `max_instances` is the most machines at once, and
  `slots` is how many builds one machine takes at once.
- `acceptor_host` is the address of pynixd that the machines use. Without it, a
  machine calls itself and never joins.
- `features` must name every feature that a build may need, also Nix's own
  `benchmark` and `big-parallel`. The pool gets no build that needs another one.

These machines cannot build what needs `ca-derivations` or `recursive-nix`, such as a
planner of pydd. The installer does not turn those features on
(nixidae/nixidae#2160).

The [settings](../settings.md) have all fields, under `provisioning`.

- When `subnet_id` is not set, pynixd asks for the spot prices. It tries each type in its
  cheapest zone, then each type in its next one. The log line `ec2_launched` has the type,
  the zone and the expected price.

## Permissions in AWS

Two parties use AWS: your pynixd, and the machines when their template has an
`instance_profile`. Give each its own policy.

### For your pynixd

| Permission | When | Without it |
| --- | --- | --- |
| `ec2:RunInstances` | always | no machine starts |
| `ec2:CreateTags` | always | no machine starts: a launch tags all that it makes |
| `ec2:TerminateInstances` | always | a machine ends only by its own limits |
| `ec2:DescribeInstances` | always | pynixd does not see its machines |
| `ec2:DescribeSpotInstanceRequests` | always | pynixd does not see its machines: it asks for the notice that AWS takes one back |
| `ssm:GetParameters` | no `image` in the template, or one with `resolve:ssm:` | no machine starts: EC2 looks up the image there |
| `ec2:DescribeSpotPriceHistory` | no `subnet_id` in the template | AWS picks the zone, which can cost several times as much. The log says `ec2_prices_unknown` |
| `ec2:DescribeInstanceTypes` | `instance_store` together with a `store_volume` | each machine gets a volume, also one with a disk of its own. The log says `ec2_machine_types_unknown` |
| `iam:PassRole` for the role | `instance_profile` | no machine starts |
| `ec2:DescribeVolumes`, `ec2:CreateVolume`, `ec2:AttachVolume` | a `store_volume` that is kept | no machine starts, or it waits for its volume and ends |
| `ec2:DescribeAvailabilityZones` | a kept `store_volume`, with no `subnet_id` | no machine starts |
| `ec2:DescribeSubnets` | a kept `store_volume`, with a `subnet_id` | no machine starts |

This policy has the rights for a template without a kept volume. pynixd puts the tag
`pynixd-cloud-builder` on all that it makes (`resource_tags`), so the policy lets it
start only machines with that tag, and end no other one:

```{literalinclude} cloud-builders-policy.json
:language: json
```

Replace the region, the account `111122223333` and the role `graviton-cache`. Leave out
`PassTheRoleOfTheMachines` when no template has an `instance_profile`. For a kept volume,
add the last three rows of the table. AWS cannot limit a `Describe` call to some
resources, so those have `*`. They only read.

The inline policies of a user may have 2,048 characters in total, and the one above has
1,500. A managed policy that you attach to the user may have 6,144.

### For the machines

A machine needs a role only when its pool has a `bucket`. All rights are for one
prefix of that bucket:

| Permission | For |
| --- | --- |
| `s3:GetObject`, `s3:PutObject` | trees, results and inputs |
| `s3:DeleteObject` | a tree that a newer one replaces, and with a `catalog` the paths that nobody uses |
| `s3:AbortMultipartUpload` | the parts of a large upload that failed. Without it, they stay and cost money |
| `s3:ListBucket` on the bucket | S3 then answers that an object is missing, and not that it is forbidden |

```{literalinclude} cloud-builders-role-policy.json
:language: json
```

A pool with a [`catalog`](#share-one-managed-store) needs one more. `rds-db:connect` lets the machines
log in to one database as one user. The name after `dbuser:` is the resource id of the cluster, and
not its name:

```{literalinclude} cloud-builders-catalog-policy.json
:language: json
```

The role must trust `ec2.amazonaws.com`, and an instance profile must hold it. [Give a
machine AWS credentials](#give-a-machine-aws-credentials) says what a client can read
through it.

## Name the exact installer

Each machine downloads an installer and unpacks it as root. By default that is the
newest one that nixidae released, so what a machine runs changes with each release.
Name one file and its digest to decide it yourself:

```nix
services.pynixd.settings.provisioning.ec2.templates.graviton = {
  installer_url = "https://example.org/pynixd-aarch64-linux.tar.zst";
  installer_sha256 = "<64 hex digits>";
};
```

The machine compares the file before it unpacks it. With another digest it installs
nothing and ends, and pynixd logs `provisioning_ending` with the reason `gone`. The
console output of the machine then has `InstallerMismatch` and both digests.

- **Use an address whose content never changes.** The release
  [`pynixd-installers`](https://github.com/nixidae/nixidae/releases/tag/pynixd-installers)
  has such names for Linux. It keeps a file for 90 days, so copy the file to a place of
  your own if you use it for longer.
- **Take the digest from a file that you trust**, with `sha256sum`. The digest that the
  same address shows proves only that the download is complete.
- **Change both settings together.** An upload to the same address with another content
  stops every new machine until you change the digest.

The templates of `gha` and `nomac` have the same two settings. For `gha`, the copy of the
workflow must have the input `installer_sha256`; GitHub refuses the launch without it.
The check on a Mac has not run on a real one yet.

## Try it

Start a build that no other machine can do. Here that is a build for `aarch64-linux`.
With the default `mode` of the module, add `--store unix:///run/pynixd/pynixd.sock`.
Without it, the build goes to nix-daemon and starts no machine.

```bash
nix build --impure --no-link --print-build-logs --expr '
    (import <nixpkgs> { system = "aarch64-linux"; }).runCommand "cloud-test" { }
      "uname -m | tee $out"'
```

Look at the machine in another terminal:

```console
$ sudo pynixd state --section provisioning
```

The state is `pending` until the machine joins, then `running`. Measured EC2 machines
joined 21 to 34 seconds after the launch. The build then runs there, and its outputs
come back.

The build prints each step:

```text
pynixd: waits for a machine of pool 'arm': pynixd asks for one now
pynixd: waits for a machine of pool 'arm': one started at 14:31:20 UTC, and should take builds about 34 seconds after that
pynixd: a machine of pool 'arm' takes the build now
```

The 34 seconds are what the last machine of the pool took. For the first machine since
pynixd started, they are the pool's `boot_seconds`, 60 by default. When the
machine takes more than 1.5 times as long, another line says so, or names the next
machine that is on its way. With many builds in the queue, the machine can take others first. The build then prints when
the next one should come.

When other builders can take the build too, but all of them are busy, the lines start with `waits for a free builder,
or for a machine of pool 'arm'`. They come when the build has waited `pressure_wait`, because pynixd starts no machine
for it before that. When a builder gets free first, the last line names it: `store 'local' takes the build now`.

## Which builds get a machine

A build starts a machine when no store can take it now. When a store can do it but
already runs its limit of builds, the build waits for `pressure_wait` first, 60 seconds
by default. A build with
`preferLocalBuild`, such as each `fetchurl`, starts one only when no other store can do
it. A check with `--rebuild` starts none.

- `mandatory_features` keeps other builds off an expensive machine. Only a build that
  requires these features goes there. They must be in `features` too.
- `claim_weight` sends long builds to the pool, also when another store is free. With
  `10`, a build goes there when its last runs took at least ten times the boot of a
  machine. Many short builds together can start a machine too.
- A client that Nix trusts can ask for a pool by its name:

  ```console
  $ nix build --builders pynixd-pool://arm --file . my-package
  ```

  The build then runs on that pool or in the local store. Of several pools, the first one in
  the settings starts a machine, or the next one when that has none to give. An unknown name fails the
  build. Over `ssh-ng://`, the pool goes in the address; the
  [glossary](../glossary.md) has the form.
- The local store takes such a build when it is free. To use the pool *only*, a trusted
  client that sends pynixd's options, such as `pynix`, adds one more:

  ```console
  $ pynix build --option pynixd-pool arm --option pynixd-pool-only true --file . my-package
  ```

  Each build of this command then runs on a machine of the pool, its dependencies
  included, and waits for one. The client reads why it waits. `max-jobs` and
  `preferLocalBuild` do not count, and other builders get nothing. A check with
  `--rebuild` still runs here. When another client wants the same build without this
  option, the build may run anywhere again, so nobody waits for a machine that they did
  not ask for. A pynixd before 2026-12-29 ignores the option with a warning.
- To send *one* build of a command to a pool, and its dependencies nowhere special, give
  a rule: [Customize where each build runs](build-routes.md).

## When a machine ends

- **It is idle.** The limit is the time that the machine took to join, but at least
  `idle_seconds`, 300 by default. `idle_max_seconds` caps it. A machine that holds an
  output for a request that still runs is not idle. A machine that still writes large
  results or inputs into [the bucket](#keep-large-results-there-too) ends when that is done, and at the latest
  `housekeeping_seconds` after its last build, 600 by default. A pool with `min_instances` keeps
  that many machines up with no build.
- **pynixd stops or restarts.** It ends all its machines, and the builds on them stop.
  While a machine runs, or a build waits for one with `pynixd-pool-only` or a rule, an
  [upgrade](upgrades.md) restarts pynixd too.
- **AWS takes it back.** AWS says so two minutes before. pynixd sends no more builds
  there, and starts another machine if builds wait. A build that does not finish in
  time goes back to the queue.
- **Another pynixd has the same owner name.** The name is `provisioning.owner`, or else
  the host name. Each pynixd ends every machine of its owner that it did not start. In
  one AWS account and region, give each pynixd its own name.

When AWS does not end a machine, pynixd logs `provisioning_terminate_failed` and tries
again.

Three limits work without pynixd, so a lost pynixd does not cost money for long:

- the machine powers off when its set-up takes longer than `bootstrap_deadline`, 180
  seconds by default;
- it powers off when it is quiet for its idle limit and one minute more. Until
  it joins, the limit is `idle_poweroff`, 600 seconds by default;
- it powers off after `max_lifetime`, 24 hours by default, also in the middle of a
  build. Raise it for a build that takes longer.

A power-off ends the instance, and AWS deletes its disk. Every resource of a launch
has the tag `pynixd-cloud-builder=true`, so you can look for what is left.

## Start the machine before the inputs are ready

A machine starts when the inputs of a build are there. For a build that a
[rule](build-routes.md) sends to the pool, it can start as soon as pynixd decides to build:

```nix
{ name = "graviton"; launch_ahead_seconds = 900; }
```

The machine is then up when the last input is. When the inputs take longer than these 15
minutes, the machine ends, and another one starts when they are ready. So a build pays for at most
15 minutes in which its machine only waits.

## Run tests that need a virtual machine or a fast disk

Two fields of an EC2 template help a build that runs a virtual machine or measures a
disk. They are new, and have not run on a real EC2 machine yet:

- `nested_virtualization = true` gives the machine `/dev/kvm`. Put `kvm` in the
  `features` of the pool. AWS allows it on some Intel types and charges nothing more
  ([list of types](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/amazon-ec2-nested-virtualization.html)).
  A NixOS test needs `nixos-test` too, and a vivarium test with container guests
  `uid-range`. Each machine can do `uid-range` with no other setting.
- `instance_store = true` puts `/nix`, with the build directories, on the machine's
  own NVMe disk. The type must have one, such as `c8id.2xlarge`. AWS erases the disk
  when the machine ends. With a `store_volume` that has `keep = false` beside it, the
  list may also name types without a disk: those get the new volume. pynixd then needs the
  [permission](#permissions-in-aws) `ec2:DescribeInstanceTypes`.

## Run tests that cannot run in the sandbox

Some tests need more of a machine than Nix's sandbox gives them. Such a derivation has
`__noChroot = true`. Give these builds a pool of their own:

```nix
{
  name = "open";
  template = "kvm";
  systems = [ "x86_64-linux" ];
  features = [ "kvm" ];
  allow_no_chroot = true;
  single_use = true;
}
```

The pool adds the feature `unsandboxed` to its `features` and `mandatory_features`. A
derivation goes there when it has `__noChroot`, names `unsandboxed` in its
`requiredSystemFeatures`, and comes from a trusted client. Every other derivation is
refused, also when the client names the pool in `builders`. So the dependencies of the
test still build in the sandbox. A derivation whose output path is not known before the
build is refused too.

The build runs as a build user of the machine, not as root. It sees the files, the
network and the devices of the machine. So:

- **Each machine takes one build.** pynixd does not start when the pool lacks
  `single_use`.
- **The build can add files to the machine's store.** A build user may create new names
  in `/nix/store`. No other build uses that store, because the machine ends after this
  one. The machine's pynixd refuses the build as a client.
- **Keep your private networks out of reach.** The build can open any connection that
  the security group allows. Give the template a group that reaches the internet and
  pynixd, and nothing else.
- **pynixd does not answer for the result.** It does not sign the outputs, and runs no
  `post-build-hook` on them. A store that checks signatures refuses them. When an output
  refers to a path that only the machine has, the build fails.
- **Whatever builds on such an output is signed as usual.** So let only the test's own
  reader use it: a small derivation in the sandbox that turns the output into a pass or
  a failure.

pynixd does not start with such a pool when its own store has
[`enforce_sandbox`](../architecture/sandbox.md#only-in-the-sandbox), or when the pool
has `derivation_plugins`, `fetch_fixed_inputs_from`, the feature `uid-range`, or a
template with a kept `store_volume`. The same holds for a store in a bucket, which signs
every path.

A [cold tier](s3.md#a-cold-tier) keeps such an output without a signature, so no client
gets it back from there: the test runs again when something needs it after the garbage
collection. The machine must have an installer of the same pynixd version: it refuses
each build that has no `__noChroot` itself.

## Keep the store between machines

Each EC2 machine starts with an empty `/nix`, so it gets every input again. A store
volume keeps `/nix` for the next machine:

```nix
services.pynixd.settings.provisioning.ec2.templates.graviton.store_volume = {
  size_gib = 300;
};
```

Set `max_instances = 1` in the pool, and use the template in no other pool. pynixd
refuses anything else at its start. The credentials need
[more permissions](#permissions-in-aws) for it.

Know this before you turn it on:

- **You pay for the volume all the time.** pynixd makes it and never deletes it.
  Delete it in AWS when you no longer want it; its tag is `pynixd-store-volume`.
- **It fills up.** The machine deletes old paths by the `gc_` settings of
  `store_volume`, while it runs. When those keep too much, lower them, or delete the
  volume when no machine uses it. The next launch makes a new one.
- **It is in one availability zone.** When AWS has no capacity there, pynixd logs
  `store_volume_skipped` and starts a machine with an empty store in another zone. A
  template with a `subnet_id` has only the zone of that subnet.
- **One machine has it at a time.** After a machine ends, the next one starts when AWS has
  taken the volume back, which takes 4 to 6 minutes for bare metal. The client reads `the last one still holds its disk`.
- **Its tag holds the host name of pynixd and the name of the template.** When one of
  them changes, pynixd makes a second volume, and you pay for both. Set
  `provisioning.owner` if the host name can change.
- **The machine powers off at once when AWS takes it back**, so that the volume stays
  clean. Its builds do not get the two minutes. This has never been proven with a real
  notice from AWS.

The volume also keeps [build caches](../design/impure-cache.md). The
[design](../design/remembered-store.md) has the measurements and an example of the cost.

### A new disk for each machine

A volume that is not kept has a size and a speed of its own, but nothing outlives the
machine:

```nix
services.pynixd.settings.provisioning.ec2.templates.graviton.store_volume = {
  size_gib = 300;
  throughput = 500;
  keep = false;
};
```

AWS makes the disk with the machine and deletes it with the machine. So the pool may
have several machines, each in any zone, and you pay for the disk only while a machine
runs. The rules above for a kept volume do not count, and the credentials need none of
its permissions.

pynixd turns two settings off on such a machine, and on one with `instance_store`:

- `fsync-metadata`: a store that ends with its machine gains nothing from a flush.
- `auto-optimise-store`: it saves disk space, and it doubled the time in which a new
  machine got its inputs. Without it, a result comes back whole, and not only the files
  that changed.

## Give a machine AWS credentials

`instance_profile` names an IAM instance profile, and pynixd on the machine then has the
credentials of its role. Give the role as little as possible, for example one prefix of
one bucket.

- **A build cannot ask AWS for the credentials.** The machine closes the metadata
  service, 169.254.169.254, for every user but root, before it installs pynixd. When it
  cannot, it powers off. The image needs `nft`; Ubuntu's has it.
- **A client can read what the role can read.** pynixd itself downloads an `s3://`
  address of `builtin:fetchurl`, with these credentials. It refuses one from the bucket
  of `impure-cache`, below.
- pynixd's own credentials need `iam:PassRole` for this role
  ([permissions](#permissions-in-aws)).
- pynixd does not start when a pool with `allow_no_chroot` uses such a template.

A machine without a role closes the metadata service too, because it also serves the
machine's join ticket. Without `nft` it starts, and says so on its console. A program of
the image that asks the service as its own user, such as EC2 Instance Connect, gets no
answer either.

## Keep build caches in a bucket

A [build cache](../design/impure-cache.md) ends with the disk of its machine. With a
`bucket`, the machine gets each cache from S3 before a build, and saves it after a build
that passed. So a new machine in any zone starts warm, without a volume that you pay for
all the time.

```nix
services.pynixd.settings.provisioning.pools = [
  {
    name = "graviton";
    derivation_plugins = [
      {
        kind = "impure-cache";
        bucket.url = "s3://my-pool-cache/graviton?region=eu-north-1";
      }
    ];
  }
];
services.pynixd.settings.provisioning.ec2.templates.graviton = {
  instance_profile = "graviton-cache";
  store_volume = { size_gib = 300; throughput = 500; keep = false; };
};
```

- **The machine needs a role** (`instance_profile`, above) that may read, write, list and
  delete below that prefix. [Permissions in AWS](#permissions-in-aws) has its policy.
- **A large cache needs a fast disk of its own** (`keep = false`, above). The root disk of AWS
  writes 125 MB/s, and pynixd waits there until a restored cache is on the disk. More than about
  15 GB then does not fit into the two minutes.
- **The bucket needs a rule that deletes each object below `trees/` after 14 days.** pynixd deletes only
  the trees that a newer one replaces, and takes no tree that is older than 12 days. Without the rule, each version of your
  sources and each [name](build-routes.md#name-the-saved-tree-of-a-build) leaves its last two trees there for good.
- **A bucket that fails costs time, and no build.** The build starts with the cache of the
  machine, or with an empty one, and its log says why. A restore or a save ends after two minutes.
- **The pool needs an installer that knows the setting.** An older one does not start with it.
- **To replace a bad cache**, build once with a rule that answers `{ sandbox.tree.empty = true; }` for the
  builds that have it, and for no other ([names of trees](build-routes.md#name-the-saved-tree-of-a-build)). An output that
  is there already is not built, and then nothing is replaced. Or end the pool's machines, and then delete
  `trees/SYSTEM/KEY/head.json`.

### Keep large results there too

A machine can also keep what it built, for the machines after it:

```nix
bucket = {
  url = "s3://my-pool-cache/graviton?region=eu-north-1";
  publish_from = 1000000000; # 1 GB
};
```

A result of at least that size goes below `results/` in the bucket when the machine has built
nothing for 5 seconds. No build waits for it, and the machine ends after it. The
other outputs of the build go with it, and the paths that they refer to, if no other cache of
the machine has them. A new machine
downloads the result in place of a build, and the log of the build says so. This is for a
large result that other builds of the pool need, such as a prepared source tree.

- **The machine runs longer**, an estimated 1.5 minutes for 17 GB. `housekeeping_seconds` of the pool is
  the most, 600 by default. With 0 a result goes up before its build ends, and the build waits for it.
- **pynixd's log says what went up**, in `provisioning_housekeeping`.
- **A machine that AWS takes back in that time loses the upload.** You have the result already.
- **A bucket that fails costs that result, and no build.** The next machine builds it again.
- **pynixd deletes nothing here.** Give the bucket a rule that deletes objects below `results/`
  after a time, such as 30 days. A result that is gone is built again.
- **The machines take these paths without a signature.** Only the machines of the pool may
  write there. Your own pynixd does not read the bucket.

### Keep large inputs there too

A new machine gets an input that no cache has from your pynixd, over your own connection.
With `inputs_from` beside `publish_from`, a machine puts such an input into the bucket, and
the next machine reads it there:

```nix
inputs_from = 16000000; # 16 MB
```

- **Only an input that somebody vouches for goes there**: one with a signature or a content
  address. For what you built yourself, set `secret-key-files` in your own pynixd.
- **An input goes up after the build**, as a large result does.
- **Each later machine of the pool can take the input, for any client.** Do not set it in a pool
  whose clients may not see each other's inputs.

### Share one managed store

The rules of S3 delete each object at a certain age, also one that each build needs, and they set no
limit to the size. With a small PostgreSQL database beside the bucket, the machines manage it
themselves. A path that builds use stays, and what nobody uses goes when the space is needed.

```nix
bucket = {
  url = "s3://my-pool-cache/graviton?region=eu-north-1";
  publish_from = 1000000000;
  inputs_from = 16000000;
  catalog = {
    host = "my-pool.cluster-abc123.eu-north-1.rds.amazonaws.com";
    database = "pynixd";
    user = "pynixd";
    capacity = "200GB";
    keep_days = 3;
  };
};
```

The machines then write below `store/` in place of `results/`. They still read `results/`. Pools with
the same `url` and `catalog` share one store.

**Measured** on 2027-01-01, with Aurora Serverless v2: the first machine put 67 paths, 6.28 GB, into the empty store in 54 s, after its
answer. The next one had one new path, and needed 1 s. The builds took no longer than without the store.

- **Each large result goes in with all that it refers to**, also what a public cache has. So does each
  large input that no public cache has. Stock Nix can read the store with no other cache:
  `nix copy --from 's3://my-pool-cache/graviton/store?region=eu-north-1' --no-check-sigs PATH`.
- **Above `capacity`, a machine deletes the paths that nobody used for the longest time.** It never
  deletes what was used in the last `keep_days` less one, so the store can be larger for a time.
- **A path without a signature or a content address stays out**, with all that refers to it, unless
  the machine built it itself or the store has the same one. `provisioning_housekeeping` names it. For what you built yourself, set
  `secret-key-files` in your own pynixd.
- **No build waits for the database.** The machines connect after their builds, and only when there is
  something to write, or when a path had no use for a day. A database that does not answer costs the
  uploads of 10 minutes.
- **The pool needs `housekeeping_seconds`**, 600 by default. pynixd refuses 0.

To set it up, once:

1. Make a PostgreSQL in the region of the bucket, such as Aurora Serverless v2 with 0 as its least
   capacity: it then pauses when no machine uses it. Turn on IAM authentication. Give it an end point
   with an IPv4 address, and let the security group of the machines reach its port.
2. As the administrator of the database, make the user and its database. The order counts: a user that
   is a member of `rds_iam` can no longer log in with a password, and the second line makes you a
   member of `pynixd`.

   ```sql
   CREATE USER pynixd;
   GRANT pynixd TO CURRENT_USER;
   CREATE DATABASE pynixd OWNER pynixd;
   REVOKE pynixd FROM CURRENT_USER;
   SELECT pg_has_role(CURRENT_USER, 'pynixd', 'MEMBER');
   ```

   The last line must answer `f`. With `t` you are still a member, and the next statement would lock you
   out: first make another administrator, or a way to log in without a password. Then:

   ```sql
   GRANT rds_iam TO pynixd;
   ```

3. Give the role of the machines [the right to log in](#for-the-machines). They need no password, and
   make their tables themselves.
4. **Take the prefix `store/` out of each rule of the bucket that deletes objects.** Keep the rule that
   ends incomplete uploads.
5. Update the installer of each pool before you set `catalog`. An older one does not start with it.
   Later, update the pools that share a store together.

When you restore the database from an older copy, delete `store/housekeeping.json` in the bucket. It
can name uses that the copy does not have.

To go back, remove `catalog` first. Then delete `store/` and the database, both of them: pynixd
refuses one without the other.

## When AWS takes a machine back

AWS can take a spot machine back at any time. Mostly it says so two minutes before. The machine
looks for that every two seconds, and tells pynixd. pynixd then does this:

- It gives the machine no new build, and starts another one for the builds that wait.
- It copies the outputs that only this machine has. Large results go into the bucket of the pool,
  when there is one, and the machine no longer waits for its builds to do so.
- A build that still runs 10 seconds before the end goes back to the queue, and starts again on
  another machine.
- It does not end the machine itself. AWS takes no money for a Linux machine that it takes back in
  the first hour.

AWS can also take a machine with no warning. When a later build needs an output that went with it,
pynixd builds that output again. The client reads `went away with outputs of`.

When AWS takes the replacement back too, the pool waits before its next launch, as it does after each
machine that ended too early.

## See what a machine did

A trace of a build has one span for the time on the machine, and nothing from inside it. To see the downloads, the
import and the build there, set `tracing.builders = true` beside [`tracing.endpoint`](monitoring.md). pynixd then
fetches the spans of each machine. The machine does not get your collector's address or token. It needs an
installer that is new enough. An older one gives no spans.

## When no machine comes

The default log level hides most of these events. Set `log_level = "INFO"`, then:

```console
$ journalctl --unit pynixd --grep 'provisioning_|store_volume_|reverse_builder_refused'
```

| event | meaning | what to do |
| --- | --- | --- |
| `provisioning_no_capacity` | AWS has no machine of any type in the template, or the account is at its limit | for `MaxSpotInstanceCountExceeded` or `VcpuLimitExceeded`, ask AWS for a higher limit; else add types |
| `provisioning_launch_failed` | AWS refused the call, or pynixd could not make it | read the error: credentials, permission, the spot role, a wrong name |
| `provisioning_ending`, `launch-timeout` | the machine did not join in `launch_timeout`, 180 seconds by default | check `acceptor_host`, the firewall and the way out |
| `provisioning_ending`, `gone` | the machine ended by itself, often because its set-up failed | read the console output of the instance in AWS |
| `provisioning_ending`, `disconnected` | the machine joined, then its connection ended | check the network |
| `provisioning_ending`, `interrupted` | AWS took the machine back | nothing: see [above](#when-aws-takes-a-machine-back) |
| `reverse_builder_refused` | the machine joined, and pynixd refused it: `reason` says why | when it names `enforce_sandbox`, use an installer of the same pynixd version, or set `enforce_sandbox` in the pod's own settings; the same for `allow_no_chroot`, with `only_no_chroot` in the pod's settings |
| `provisioning_machine_lacks` | a machine joined without a system or feature that the pool names | nothing for one machine: pynixd ends it when a waiting build needs what it lacks, and starts another |
| `provisioning_ending`, `lacking` | that machine ended, or the pool was full and the waiting build had failed on that machine too often | nothing for one machine: pynixd starts another. When it repeats, read why the build failed there |
| `provisioning_pool_narrowed` | two machines in a row lacked it, and no running machine has it | correct the pool, or the machine image |

A build that only this pool can take prints a line that says that it waits, and why. It
prints another one when the reason changes. While a machine starts, that is the reason.
After a launch that failed, pynixd tries again in 30 seconds. After a machine that ended
too early, it also waits 30 seconds, and that wait doubles each time, up to ten minutes.
The build waits in the queue, and pynixd starts machines for as long as it waits. You
pay for each one, so stop the build while you look for the cause.

When the build fails at once with a missing system or feature, no pool matches it.
Compare its `requiredSystemFeatures` with the `features` of the pool. When a pool does
name the feature but its last machines did not have it, the error names that pool. After
ten minutes, the pool starts a machine for such a build again.

## Other providers

`provider` in a pool picks the provider for that pool, so one pynixd can use several.
Each has its own block beside `ec2`.

- **`gha`** runs a GitHub Actions job as a Linux builder. Copy
  [the workflow](https://github.com/nixidae/nixidae/blob/main/.github/workflows/pynixd-builder.yml)
  to the default branch of a repository, and set `ref` when that branch is not `main`.
  Make a key with `openssl rand -base64 32`, and
  put it in the repository secret `PYNIXD_TICKET_KEY` and in `ticket_key_file`.
  `token_file` holds a token that may start and cancel workflow runs. The time that the
  job waits for a runner counts, so raise `launch_timeout`. The tests use a stand-in for
  GitHub: this has never been proven on GitHub itself.
- **`nomac`** starts a Mac for `aarch64-darwin`. `api_key_file` holds the key, and
  `spend_cap_usd` in the template stops the Mac at a cost, 2 dollars by default.
  `max_duration_seconds` stops it after 8 hours by default, also in a build. A measured
  Mac joined 49 seconds after the launch. It has not been measured whether NoMac's own idle limit
  can stop a Mac in a long build (nixidae/nixidae#1540).
- **`kubernetes`** starts a pod from your manifest. The manifest must bring pynixd
  itself, because the installer is not used. The pod also has none of the limits that
  work without pynixd: set `activeDeadlineSeconds` in the manifest. For one
  pod per build, use [nixkube](https://nixidae.org/nixkube/build-pods.html).
