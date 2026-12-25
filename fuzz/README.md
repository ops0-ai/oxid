# Fuzzing oxid's parsers

[cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz) targets for the parsers that read bytes
oxid does not control: configuration files, expressions and built-in function arguments,
provider values, state files, saved plans and the small files beside a configuration.

| Target | What it reads |
| --- | --- |
| `hcl_parse` | a `.tf` file |
| `tf_json_parse` | a `.tf.json` file |
| `eval_config` | a `.tf` file whose locals and outputs are evaluated (no providers) |
| `eval_expr` | one expression and one template, evaluated |
| `functions` | a built-in function (first byte) on an HCL argument list (the rest) |
| `cty_decode` | a cty type in JSON (first line), then a value in msgpack and JSON; also a type constraint |
| `tfstate` | a state file, plain or in OpenTofu's encrypted envelope |
| `plan_file` | a saved plan's encryption envelope and the plan it holds |
| `small_configs` | the lock file, the CLI configuration or an `encryption` block (first byte picks) |

`fuzz/` is its own crate and workspace with its own `Cargo.lock`, built with the nightly in
`fuzz/rust-toolchain.toml` (cargo-fuzz needs nightly). The main build never uses nightly.

## Run

```sh
rustup toolchain install nightly-2026-12-01 --profile minimal
cargo install cargo-fuzz --locked
cd fuzz
cargo fuzz build
# corpus/<target> holds the seeds (from tests/fixtures); keep new inputs out of it
mkdir -p /tmp/oxid-fuzz/hcl_parse
cargo fuzz run hcl_parse /tmp/oxid-fuzz/hcl_parse corpus/hcl_parse -- \
  -max_total_time=120 -rss_limit_mb=2048 -timeout=10
```

`cargo fuzz list` names every target. CI (`.github/workflows/fuzz.yml`) runs each for 60 seconds.

## A crash

libFuzzer writes the input to `fuzz/artifacts/<target>/`. Reproduce it with
`cargo fuzz run <target> fuzz/artifacts/<target>/<file>`, and shrink it with `cargo fuzz tmin`.
Fix the root cause, then add the input as a regression test in `tests/` beside the area's other
tests (the test must fail before the fix), and add the shrunk input to `corpus/<target>/` when
it is small.
