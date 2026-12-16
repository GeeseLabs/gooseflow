## Summary

<!-- Describe what this change does and why. -->

## Verification

- [ ] `cargo +nightly fmt --all -- --check`
- [ ] `cargo +stable clippy --locked --workspace --all-targets -- -D warnings`
- [ ] `cargo +stable test --locked --workspace --all-targets`
- [ ] `taplo format --check`
- [ ] `hawkeye check`
