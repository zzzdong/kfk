# Changelog

## [0.2.0] - 2026-12-18

### Added

- Unified global `-o/--output table|json|text` format with JSON support for
  all management command DTOs; empty JSON lists render as `[]`.
- `produce --input json` with `value`/`payload`/`message`, `key`, `partition`,
  `timestamp`, `headers` and `null` tombstone support.
- `consume --header` filtering and numeric `--offset` values.
- `topic create --config` for topic-level configuration entries.
- `--tls-domain` with automatic derivation from the first broker address.
- `KFK_BROKERS` and `KFK_SASL_PASSWORD` environment variable support.
- Group coordinator, member assignment and member count data in group commands.
- Topic configs in `topic describe`.
- Local cluster config overrides from explicit CLI connection flags.
- Unit tests for config loading/permissions, output formats, tail handling,
  header filtering, JSON produce input, TLS domain resolution and errors.

### Changed

- Upgraded dependency to published `kafka_client` 0.11.0 (minimum Rust 1.100).
- Commands now propagate errors and exit with documented status codes:
  1 general, 2 configuration, 3 connection.
- Consumer group operations check per-partition/per-broker error results
  instead of reporting partial failures as success.
- Config loading fails on corrupt files instead of falling back to defaults;
  config writes are atomic with `0700` directory and `0600` file permissions.
- `produce` uses async stdin and batched delivery with failure accounting.
- `consume` cleans up consumer and client consistently, and `--tail` exits on
  idle timeout even when no records matched.
- Group offset queries run concurrently with bounded concurrency.
- `config add-cluster` auto-detects the security protocol from SASL/TLS flags.
- SASL mechanism and security protocol CLI values accept common case and
  separator aliases (for example `PLAIN`, `SCRAM-SHA-256`, `SASL_SSL`).
- Documentation updated in `README.md` and `docs/design.md`.

### Removed

- `--tls-insecure` and the `tls.insecure` config field. `kafka_client` 0.11
  does not support skipping TLS certificate verification.

### Fixed

- `node ls` now marks the actual controller broker.
- Config cluster listing no longer labels `SASL_PLAINTEXT` as `(TLS)`.
- `topic ls` excludes internal topics.
- Consumer group errors are no longer silently swallowed.
