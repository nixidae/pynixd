/**
  The builder of a REAPI action's derivation. Static: its store path has an empty closure.
*/
{ runCommandCC, glibc }:
runCommandCC "pynixd-reapi-runner" { buildInputs = [ glibc.static ]; } ''
  mkdir -p $out/bin
  $CC -std=gnu11 -O2 -Wall -Wextra -Wno-format-truncation -static -o $out/bin/pynixd-reapi-runner ${./runner.c}
''
