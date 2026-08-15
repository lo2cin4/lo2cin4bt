# lo2cin4bt patch provenance

- Upstream crate: `serde_jcs` 0.2.0
- crates.io checksum: `d3a60f3fda61525e439ef6d67422118f11e986566997d9021c56867ad814a0aa`
- Upstream repository: `https://github.com/l1h3r/serde_jcs`
- License: MIT OR Apache-2.0 (the unmodified upstream license files are retained here)
- Vendored source: byte-for-byte upstream 0.2.0 source and README
- Upstream normalized `Cargo.toml` SHA-256: `d322275d27c20bf1f8da2c058958f6ec58b322d688957f40d85c6ff2bb3aa57d`
- Patched normalized `Cargo.toml` SHA-256: `5cef92994f7e2beff34e785e76a573a246480e06f2c0e9846f68cb0b31bc8689`
- Upstream `Cargo.toml.orig` SHA-256: `374dc976e54776af8289120eb3be233706bc06b7ea4755a48721ac21eb6664e6`
- Patched `Cargo.toml.orig` SHA-256: `ab3e8954fb2e640dbc6b0c8fa03ae1c1c0bda6a44961e2dea106ce2d4af15cf5`

The only lo2cin4bt change is in `Cargo.toml` and `Cargo.toml.orig`: the
transitive production `serde_json/float_roundtrip` feature is removed. JCS
serialization does not require that parser feature. Keeping it enabled would
change the process-wide `serde_json` ingress parser through Cargo feature
unification and therefore change exact `f64` values accepted by the Rust engine
service. The feature remains only on the vendored crate's dev-dependency so the
unchanged upstream RFC parser fixtures execute with their upstream test setup;
dependency dev-features are not unified into lo2cin4bt production builds.

The Phase 1 feature gate and RFC 8785 tests must remain green before this patch
may be changed or removed.

`UPSTREAM-INTEGRITY.sha256` locks every copied upstream source, lockfile,
README, license, test, fixture and testdata byte. It intentionally excludes the
two patched Cargo manifests and lo2cin4bt-owned provenance files.
