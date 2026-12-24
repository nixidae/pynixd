# pynixd-native

pynixd's per-file work in Rust, run with the GIL released. `link_names` hashes
files for auto-optimise-store on a bounded pool of threads that lives for one
call (nixidae/nixidae#2153). `pynixd_store.optimise` falls back to its pure
Python `link_name` when this module does not import.
