# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.12.1](https://github.com/nominal-io/nominal-streaming/compare/v0.12.0...v0.12.1) - 2026-12-07

### Other

- update Cargo.toml dependencies

## [0.12.0](https://github.com/nominal-io/nominal-streaming/compare/v0.11.2...v0.12.0) - 2026-11-26

### Added

- [**breaking**] report the AI coding agent in an X-Nominal-AI-Agent header ([#463](https://github.com/nominal-io/nominal-streaming/pull/463))

## [0.11.2](https://github.com/nominal-io/nominal-streaming/compare/v0.11.1...v0.11.2) - 2026-11-23

### Other

- generate page for dev.nom.io ([#450](https://github.com/nominal-io/nominal-streaming/pull/450))

## [0.11.1](https://github.com/nominal-io/nominal-streaming/compare/v0.11.0...v0.11.1) - 2026-11-12

### Added

- convert ProductAgent into the HTTP client's Agent ([#447](https://github.com/nominal-io/nominal-streaming/pull/447))

## [0.11.0](https://github.com/nominal-io/nominal-streaming/compare/v0.10.7...v0.11.0) - 2026-11-12

### Added

- let callers set the agent at the start of the User-Agent header ([#425](https://github.com/nominal-io/nominal-streaming/pull/425))

## [0.10.7](https://github.com/nominal-io/nominal-streaming/compare/v0.10.6...v0.10.7) - 2026-11-10

### Added

- always append the start time to the fallback file name ([#442](https://github.com/nominal-io/nominal-streaming/pull/442))

### Fixed

- return errors from try_build instead of panicking ([#437](https://github.com/nominal-io/nominal-streaming/pull/437))
- create file fallback lazily, keep existing fallback data, add try_build ([#431](https://github.com/nominal-io/nominal-streaming/pull/431))

## [0.10.6](https://github.com/nominal-io/nominal-streaming/compare/v0.10.5...v0.10.6) - 2026-11-05

### Added

- add bounded log streaming with journal fallback ([#345](https://github.com/nominal-io/nominal-streaming/pull/345))

## [0.10.5](https://github.com/nominal-io/nominal-streaming/compare/v0.10.4...v0.10.5) - 2026-10-23

### Other

- update Cargo.toml dependencies

## [0.10.4](https://github.com/nominal-io/nominal-streaming/compare/v0.10.3...v0.10.4) - 2026-10-14

### Fixed

- skip zero-point batches so a waiting producer is always woken ([#394](https://github.com/nominal-io/nominal-streaming/pull/394))

### Other

- build requests from flushed points outside the buffer lock ([#396](https://github.com/nominal-io/nominal-streaming/pull/396))

## [0.10.3](https://github.com/nominal-io/nominal-streaming/compare/v0.10.2...v0.10.3) - 2026-10-13

### Fixed

- read running flag before unflushed count so the last dispatcher cannot exit early ([#393](https://github.com/nominal-io/nominal-streaming/pull/393))
- read running flag before buffer count so the processor cannot exit with points buffered ([#392](https://github.com/nominal-io/nominal-streaming/pull/392))

## [0.10.2](https://github.com/nominal-io/nominal-streaming/compare/v0.10.1...v0.10.2) - 2026-09-23

### Fixed

- prevent oversized records when enqueueing large array batches ([#234](https://github.com/nominal-io/nominal-streaming/pull/234))

## [0.10.1](https://github.com/nominal-io/nominal-streaming/compare/v0.10.0...v0.10.1) - 2026-09-22

### Fixed

- include the request error in the primary-consumer fallback warning ([#362](https://github.com/nominal-io/nominal-streaming/pull/362))
- wake batch workers on stream shutdown ([#352](https://github.com/nominal-io/nominal-streaming/pull/352))

### Other

- speed up enqueue by removing duplicate series lookups ([#351](https://github.com/nominal-io/nominal-streaming/pull/351))
- refine stream mismatch and timed flush check tests ([#353](https://github.com/nominal-io/nominal-streaming/pull/353))

## [0.10.0](https://github.com/nominal-io/nominal-streaming/compare/v0.9.10...v0.10.0) - 2026-09-17

### Added

- add opt-in runtime metric writing ([#340](https://github.com/nominal-io/nominal-streaming/pull/340))

### Other

- mark opts structs and error enums non_exhaustive ([#350](https://github.com/nominal-io/nominal-streaming/pull/350))
- fix clippy and nightly warnings, build CI on stable ([#349](https://github.com/nominal-io/nominal-streaming/pull/349))

## [0.9.10](https://github.com/nominal-io/nominal-streaming/compare/v0.9.9...v0.9.10) - 2026-09-16

### Other

- update Cargo.toml dependencies

## [0.9.9](https://github.com/nominal-io/nominal-streaming/compare/v0.9.8...v0.9.9) - 2026-09-11

### Fixed

- change flushing and other higher-freq info logs to debug ([#337](https://github.com/nominal-io/nominal-streaming/pull/337))

## [0.9.8](https://github.com/nominal-io/nominal-streaming/compare/v0.9.7...v0.9.8) - 2026-09-03

### Other

- update Cargo.toml dependencies

## [0.9.7](https://github.com/nominal-io/nominal-streaming/compare/v0.9.6...v0.9.7) - 2026-09-01

### Other

- update Cargo.toml dependencies

## [0.9.6](https://github.com/nominal-io/nominal-streaming/compare/v0.9.5...v0.9.6) - 2026-08-28

### Other

- compress streaming write requests with zstd instead of snappy ([#329](https://github.com/nominal-io/nominal-streaming/pull/329))

## [0.9.5](https://github.com/nominal-io/nominal-streaming/compare/v0.9.4...v0.9.5) - 2026-08-27

### Added

- share a channel descriptor's tag map instead of copying it per channel ([#323](https://github.com/nominal-io/nominal-streaming/pull/323))

### Other

- add enqueue_many so a wide record takes one buffer lock, not one per channel ([#322](https://github.com/nominal-io/nominal-streaming/pull/322))

## [0.9.4](https://github.com/nominal-io/nominal-streaming/compare/v0.9.3...v0.9.4) - 2026-08-26

### Other

- update Cargo.toml dependencies

## [0.9.3](https://github.com/nominal-io/nominal-streaming/compare/v0.9.2...v0.9.3) - 2026-07-30

### Other

- *(deps)* bump nominal-api from 0.1218.0 to 0.1349.0 ([#302](https://github.com/nominal-io/nominal-streaming/pull/302))

## [0.9.2](https://github.com/nominal-io/nominal-streaming/compare/v0.9.1...v0.9.2) - 2026-07-14

### Added

- add simulated network consumer ([#280](https://github.com/nominal-io/nominal-streaming/pull/280))

## [0.9.1](https://github.com/nominal-io/nominal-streaming/compare/v0.9.0...v0.9.1) - 2026-05-16

### Other

- add feature-flagged instrumentation for work done on background threads ([#253](https://github.com/nominal-io/nominal-streaming/pull/253))

## [0.9.0](https://github.com/nominal-io/nominal-streaming/compare/v0.8.2...v0.9.0) - 2026-04-29

### Added

- write dataset rid into avro file user metadata ([#238](https://github.com/nominal-io/nominal-streaming/pull/238))

### Fixed

- truncate-on-open + flush-on-drop for AvroFileConsumer ([#235](https://github.com/nominal-io/nominal-streaming/pull/235))

### Added

- Python: `auth_header` and `opts` arguments to `NominalDatasetStream(...)` are now optional, allowing file-only streams to be configured via `to_file(...)` without supplying Nominal API credentials.

## [0.8.2](https://github.com/nominal-io/nominal-streaming/compare/v0.8.1...v0.8.2) - 2026-04-22

### Added

- allow streaming structs and arrays from python ([#225](https://github.com/nominal-io/nominal-streaming/pull/225))

### Other

- *(deps)* bump nominal-api from 0.1163.0 to 0.1205.0 ([#226](https://github.com/nominal-io/nominal-streaming/pull/226))

### Added

- Python: `NominalDatasetStream.enqueue_struct`, `enqueue_float_array`, and `enqueue_string_array` for single-point struct and array values.
- Rust: `NominalDatasetStream::double_array_writer` and `string_array_writer` symmetric with existing `double_writer` / `string_writer`.
- Rust: `IntoPoints` impls for `Vec<DoubleArrayPoint>` and `Vec<StringArrayPoint>`.
- Rust: prelude re-exports for `ArrayPoints`, `ArrayType`, `DoubleArrayPoint`, `DoubleArrayPoints`, `StringArrayPoint`, `StringArrayPoints`.

## [0.8.1](https://github.com/nominal-io/nominal-streaming/compare/v0.8.0...v0.8.1) - 2026-04-15

### Other

- make channel writers own ChannelDescriptor ([#217](https://github.com/nominal-io/nominal-streaming/pull/217))

## [0.8.0](https://github.com/nominal-io/nominal-streaming/compare/v0.7.12...v0.8.0) - 2026-03-25

### Other

- update to conjure-rust v5 ([#215](https://github.com/nominal-io/nominal-streaming/pull/215))

## [0.7.12](https://github.com/nominal-io/nominal-streaming/compare/v0.7.11...v0.7.12) - 2026-02-02

### Other

- update Cargo.toml dependencies

## [0.7.11](https://github.com/nominal-io/nominal-streaming/compare/v0.7.10...v0.7.11) - 2026-01-30

### Added

- make request dispatcher print the worker number upon startup ([#200](https://github.com/nominal-io/nominal-streaming/pull/200))

## [0.7.10](https://github.com/nominal-io/nominal-streaming/compare/v0.7.9...v0.7.10) - 2026-01-26

### Added

- support new streaming types in avro file ([#193](https://github.com/nominal-io/nominal-streaming/pull/193))

### Other

- add nix dev shell ([#195](https://github.com/nominal-io/nominal-streaming/pull/195))

## [0.7.9](https://github.com/nominal-io/nominal-streaming/compare/v0.7.8...v0.7.9) - 2026-01-21

### Added

- add StructPoints ([#188](https://github.com/nominal-io/nominal-streaming/pull/188))

## [0.7.8](https://github.com/nominal-io/nominal-streaming/compare/v0.7.7...v0.7.8) - 2026-01-18

### Other

- update Cargo.toml dependencies

## [0.7.7](https://github.com/nominal-io/nominal-streaming/compare/v0.7.6...v0.7.7) - 2026-01-18

### Other

- update Cargo.toml dependencies

## [0.7.6](https://github.com/nominal-io/nominal-streaming/compare/v0.7.5...v0.7.6) - 2026-01-09

### Added

- support init from shared conjure clients ([#178](https://github.com/nominal-io/nominal-streaming/pull/178))
- add support for uint64 ([#177](https://github.com/nominal-io/nominal-streaming/pull/177))

## [0.7.5](https://github.com/nominal-io/nominal-streaming/compare/v0.7.4...v0.7.5) - 2026-01-07

### Added

- expose IntoTimestamp in prelude ([#173](https://github.com/nominal-io/nominal-streaming/pull/173))

### Fixed

- update point count while MutexGuard is held ([#140](https://github.com/nominal-io/nominal-streaming/pull/140))

## [0.7.4](https://github.com/nominal-io/nominal-streaming/compare/v0.7.3...v0.7.4) - 2026-01-05

### Other

- update Cargo.toml dependencies

## [0.7.3](https://github.com/nominal-io/nominal-streaming/compare/v0.7.2...v0.7.3) - 2025-12-19

### Other

- *(deps)* bump nominal-api to 0.1046.0 ([#151](https://github.com/nominal-io/nominal-streaming/pull/151))

## [0.7.2](https://github.com/nominal-io/nominal-streaming/compare/v0.7.1...v0.7.2) - 2025-12-17

### Fixed

- load unflushed points count once per loop while dropping ([#133](https://github.com/nominal-io/nominal-streaming/pull/133))

### Other

- enable tracing for all tests ([#132](https://github.com/nominal-io/nominal-streaming/pull/132))
- prevent doctests from generating artifact ([#131](https://github.com/nominal-io/nominal-streaming/pull/131))

## [0.7.1](https://github.com/nominal-io/nominal-streaming/compare/v0.7.0...v0.7.1) - 2025-12-12

### Other

- bump nominal-api version ([#137](https://github.com/nominal-io/nominal-streaming/pull/137))

## [0.7.0](https://github.com/nominal-io/nominal-streaming/compare/v0.6.0...v0.7.0) - 2025-12-08

### Added

- [**breaking**] remove staging clients ([#128](https://github.com/nominal-io/nominal-streaming/pull/128))
- use platform verifier for TLS ([#123](https://github.com/nominal-io/nominal-streaming/pull/123))

### Other

- move README into lib.rs ([#99](https://github.com/nominal-io/nominal-streaming/pull/99))

## [0.6.0](https://github.com/nominal-io/nominal-streaming/compare/v0.5.8...v0.6.0) - 2025-10-29

### Added

- extend listener trait ([#88](https://github.com/nominal-io/nominal-streaming/pull/88))

## [0.5.8](https://github.com/nominal-io/nominal-streaming/compare/v0.5.7...v0.5.8) - 2025-10-23

### Other

- update Cargo.toml dependencies

## [0.5.7](https://github.com/nominal-io/nominal-streaming/compare/v0.5.6...v0.5.7) - 2025-10-23

### Other

- update repository link in cargo.toml files ([#65](https://github.com/nominal-io/nominal-streaming/pull/65))

## [0.5.6](https://github.com/nominal-io/nominal-streaming/compare/v0.5.5...v0.5.6) - 2025-10-22

### Added

- no user facing changes

## [0.5.5](https://github.com/nominal-io/nominal-streaming/compare/nominal-streaming-v0.5.4...nominal-streaming-v0.5.5) - 2025-10-22

### Fixed

- return readme documentation to crate, update readme in python package ([#55](https://github.com/nominal-io/nominal-streaming/pull/55))

## [0.5.4](https://github.com/nominal-io/nominal-streaming/compare/nominal-streaming-v0.5.3...nominal-streaming-v0.5.4) - 2025-10-22

### Other

- update Cargo.toml dependencies

## [0.5.3](https://github.com/nominal-io/nominal-streaming/compare/nominal-streaming-v0.5.2...nominal-streaming-v0.5.3) - 2025-10-21

### Added

- add python bindings for existing streaming pipelines ([#28](https://github.com/nominal-io/nominal-streaming/pull/28))

## [0.5.2](https://github.com/nominal-io/nominal-streaming/compare/v0.5.1...v0.5.2) - 2025-10-20

### Fixed

- re-expose AuthProvider ([#44](https://github.com/nominal-io/nominal-streaming/pull/44))
- keep appending to changelog at repo root ([#39](https://github.com/nominal-io/nominal-streaming/pull/39))

## [0.5.1](https://github.com/nominal-io/nominal-streaming/compare/v0.5.0...v0.5.1) - 2025-10-16

### Other

- update Cargo.toml dependencies

## [0.5.0](https://github.com/nominal-io/nominal-streaming/compare/v0.4.1...v0.5.0) - 2025-10-15

### Added

- create workspace with nominal-streaming package, allow customizing api base url ([#27](https://github.com/nominal-io/nominal-streaming/pull/27))

## [0.4.1](https://github.com/nominal-io/nominal-streaming/compare/v0.4.0...v0.4.1) - 2025-09-26

### Added

- add feature for enabling logging ([#18](https://github.com/nominal-io/nominal-streaming/pull/18))
- update nominal-api dependency past PROTOC build dependency ([#19](https://github.com/nominal-io/nominal-streaming/pull/19))

## [0.4.0](https://github.com/nominal-io/nominal-streaming/compare/v0.3.0...v0.4.0) - 2025-09-15

### Added

- improved API for point-by-point insertion ([#12](https://github.com/nominal-io/nominal-streaming/pull/12))
- enable retries for conjure client ([#14](https://github.com/nominal-io/nominal-streaming/pull/14))

### Fixed

- export datasource stream ([#16](https://github.com/nominal-io/nominal-streaming/pull/16))

### Other

- explain streaming in README ([#5](https://github.com/nominal-io/nominal-streaming/pull/5))

## [0.3.0](https://github.com/nominal-io/nominal-streaming/compare/v0.2.0...v0.3.0) - 2025-09-10

### Added

- rename datasource to dataset and add builder ([#13](https://github.com/nominal-io/nominal-streaming/pull/13))

### Fixed

- allow empty tags in `ChannelDescriptor` constructor ([#11](https://github.com/nominal-io/nominal-streaming/pull/11))
- fix company name in license ([#8](https://github.com/nominal-io/nominal-streaming/pull/8))

## [0.2.0](https://github.com/nominal-io/nominal-streaming/compare/v0.1.1...v0.2.0) - 2025-09-04

### Added

- add a `prelude` module ([#6](https://github.com/nominal-io/nominal-streaming/pull/6))

### Other

- reduce cloning ([#4](https://github.com/nominal-io/nominal-streaming/pull/4))

## [0.1.1](https://github.com/nominal-io/nominal-streaming/compare/v0.1.0...v0.1.1) - 2025-09-02

### Other

- add tests ([#2](https://github.com/nominal-io/nominal-streaming/pull/2))
