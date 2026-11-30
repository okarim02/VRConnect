# VRConnect coding standards

Read by the review agent. Formatting, lints and line endings are enforced by
`cargo fmt` / `cargo clippy -- -D warnings` / CI and are not repeated here.

## Annotations
- Every function and test carries an SRS annotation (`ID SRS` + `Version`).
  Format and ID prefixes: see `CLAUDE.local.md` ("Code Conventions"). Keep existing IDs.

## Tests
- Each test asserts the behaviour named in its SRS Description; "no panic" or an
  optional assert is not a test. A regression test must fail on the code before the fix.
- Red flags: `// may or may not…`, `// should not panic` with no assert after it,
  `let _x = …` results never checked, `if path.exists() { assert!(…) }` guards,
  tautologies (`assert!(r.is_ok() || r.is_err())`), empty bodies with `TODO`.
- A test's doc comment states only what the test proves. If it covers part of a
  fix (e.g. one function yields) but not the incident itself, say so.
- Wait on background work by polling a condition with a bounded timeout, never by
  a fixed sleep, and assert the end state after the loop.
- Tests sharing global state (env vars, statics, global logger): `#[serial]`.
- No `println!` in tests: assert on the value instead of printing it.

## Guardrails (do not change without a coordinated decision)
- Chaos Monkey allow-list in `src/utils/chaos.rs`.
- Flutter-compat parsers `AckFrame::from_flutter_bytes`, `parse_tlv_subscribe_req`
  in `src/domain/ble_protocol.rs`.
