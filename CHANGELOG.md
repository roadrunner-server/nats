# Changelog

## [6.0.3](https://github.com/roadrunner-server/nats/compare/v6.0.2...v6.0.3) (2026-12-10)


### Bug Fixes

* **otel:** propagate trace headers case-insensitively and use noop fallback ([#320](https://github.com/roadrunner-server/nats/issues/320)) ([528c1f2](https://github.com/roadrunner-server/nats/commit/528c1f29011cba5657511e003d9d96a3ff9c495f))

## [6.0.2](https://github.com/roadrunner-server/nats/compare/v6.0.1...v6.0.2) (2026-12-01)


### Bug Fixes

* **nats:** guard nil options and match keys case-insensitively on unpack ([#313](https://github.com/roadrunner-server/nats/issues/313)) ([21165f2](https://github.com/roadrunner-server/nats/commit/21165f2f70a13e9b8ff435ee74050ea1fc5a8f88))

## 6.0.1 (2026-12-01)

### 🎯 Core

- ✨ **JSON v2**: Migrate JSON encoding and decoding to `encoding/json/v2`. The encoder writes empty headers as JSON objects and rejects invalid UTF-8 strings. See [PR #306](https://github.com/roadrunner-server/nats/pull/306).
- 📦 **Dependencies**: Update `github.com/nats-io/nats.go` to `v1.56.0`, `github.com/roadrunner-server/api-plugins/v6` to `v6.0.0`, `github.com/roadrunner-server/endure/v2` to `v2.7.2`, `github.com/roadrunner-server/errors` to `v1.6.0`, and the Go toolchain in `go.mod`, `tests/go.mod`, and `go.work` to `go1.27.4`. Update `tests/go.mod` dependencies (`goridge/v4` `v4.0.1`, `jobs/v6` `v6.1.2`, `pool/v2` `v2.0.1`, `rpc/v6` `v6.0.1`, `api-go/v6` `v6.1.0`, `config/v6` `v6.0.1`, `logger/v6` `v6.0.1`, `informer/v6` `v6.0.0`, `resetter/v6` `v6.0.0`, and `server/v6` `v6.0.0`).
