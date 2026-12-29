# Changelog

## [6.0.5](https://github.com/roadrunner-server/nats/compare/v6.0.4...v6.0.5) (2026-12-29)


### Miscellaneous Chores

* **deps:** update endure to v2.7.3 ([bfe2e9f](https://github.com/roadrunner-server/nats/commit/bfe2e9fec99fb207e96bf4efebfefd11f4f708b5))

## 6.0.4 (2026-12-23)

### 🎯 Core

- 📦 **Dependencies**: Update `github.com/nats-io/nkeys` to `v0.5.1`, `github.com/klauspost/compress` to `v1.21.0`, `golang.org/x/crypto` to `v0.62.0`, `google.golang.org/genproto`, and test dependencies.

## 6.0.3 (2026-12-11)

### 🎯 Core

- 🐛 **OpenTelemetry trace headers**: Propagate NATS job trace headers case-insensitively with lowercase W3C and Jaeger keys on inject, guard injection with `IsRecording()`, and replace the SDK tracer fallback with `noop.NewTracerProvider()`. See [PR #320](https://github.com/roadrunner-server/nats/pull/320) and [roadrunner#2491](https://github.com/roadrunner-server/roadrunner/issues/2491).
- 📦 **Dependencies**: Update OpenTelemetry packages (`otel`, `otel/sdk`, `otel/trace`, `jaeger`) to `v1.48.0`, test dependencies, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.5`.

## [6.0.2](https://github.com/roadrunner-server/nats/compare/v6.0.1...v6.0.2) (2026-12-01)


### Bug Fixes

* **nats:** guard nil options and match keys case-insensitively on unpack ([#313](https://github.com/roadrunner-server/nats/issues/313)) ([21165f2](https://github.com/roadrunner-server/nats/commit/21165f2f70a13e9b8ff435ee74050ea1fc5a8f88))

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate JSON encoding and decoding to `encoding/json/v2`. The encoder writes empty headers as JSON objects and rejects invalid UTF-8 strings. See [PR #306](https://github.com/roadrunner-server/nats/pull/306).
- 📦 **Dependencies**: Update `github.com/nats-io/nats.go` to `v1.56.0`, `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`. Update `tests/go.mod` dependencies (`goridge/v4` `v4.0.1`, `jobs/v6` `v6.1.2`, `pool/v2` `v2.0.1`, `rpc/v6` `v6.0.1`, `api-go/v6` `v6.1.0`, `config/v6` `v6.0.1`, `logger/v6` `v6.0.1`, `informer/v6` `v6.0.0`, `resetter/v6` `v6.0.0`, and `server/v6` `v6.0.0`).
