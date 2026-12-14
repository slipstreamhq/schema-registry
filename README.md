# `schema-registry`

> [!WARNING]
> **NB: Beta software — use with caution.** This crate is in beta and under active development; public APIs and interfaces may change without further notice prior to `1.0`.

Pure-Rust, runtime-agnostic Confluent / Redpanda / Apicurio **Schema Registry** client and wire framing library (`schema-registry-async-core`) — `#![forbid(unsafe_code)]`, zero async runtime dependency, zero HTTP client lock-in.

Bring any HTTP client (Glommio `glommio-http-client`, Tokio/`reqwest`, blocking `ureq`, or a deterministic test mock) via the 1-method [`SchemaRegistryHttpClient`] trait.

---

## Features

- **Confluent / Redpanda 5-byte wire header:** `encode_wire_payload` / `decode_wire_payload` (`0x00 || u32_be(schema_id) || payload`).
- **Confluent Protobuf wire framing:** `encode_protobuf_wire` / `decode_protobuf_wire` with zigzag-varint message-index arrays and single-byte `0x00` fast path for `[0]`.
- **Standard subject naming strategies:** `SubjectNameStrategy::{TopicName, RecordName, TopicRecordName}`.
- **Full Schema Registry REST API over [`SchemaRegistryHttpClient`]:**
  - `register_schema`, `get_schema_by_id`, `get_latest_version`, `check_compatibility`, `list_subjects`, `delete_subject`, `encode_record`, `decode_record`
  - Bounded bidirectional FIFO cache (`by_id` + `by_reg`, never held across `.await`)
  - Strict RFC 3986 path-segment percent encoding, Basic / Bearer auth with zeroized secrets & redacted `Debug`
- **Dual-runtime friendly:** Works identically on `!Send` thread-per-core Glommio `io_uring` and `Send + Sync` multi-thread Tokio runtimes.

---

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE) at your option.
