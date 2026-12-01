# Development Guide

## Workflow

Work proceeds strictly module-by-module:

1. Implement only the current module's scope (no speculative abstractions or empty placeholder packages).
2. Write unit tests (and integration/smoke tests where applicable) for all new behavior.
3. Run the full verification suite (`fmt`, `vet`, `build`, `race`) before marking the module complete in `docs/PROGRESS.md`.
4. Commit and push the verified module.

## Commands

| Command | Purpose |
| --- | --- |
| `make build` | Build `bin/gateway` and `bin/mockbackend`. |
| `make test` | Run all tests with `-count=1` (no test cache). |
| `make race` | Run all tests under the Go race detector (`go test -race -count=1 ./...`). |
| `make vet` | Run `go vet ./...`. |
| `make fmt` | Verify all Go files are `gofmt`-clean (exits non-zero if formatting is needed). |
| `make run` | Run `./cmd/gateway` locally with `go run`. |
| `make run-backend` | Run `./cmd/mockbackend` locally on `:9000`. |
| `make tidy` | Synchronize `go.mod` and `go.sum`. |

## Coding Standards

- **Standard library first:** Avoid third-party dependencies unless explicitly justified by module requirements.
- **Explicit error handling:** Never swallow errors; wrap contextual errors with `%w`. Use `errors.Join` when validating independent configuration fields so operators see every problem at once. Never leak internal error strings to HTTP clients.
- **No global mutable state:** Do not use `init()` side effects, package-level loggers, or `slog.SetDefault`. Pass dependencies explicitly through constructors.
- **Testable boundaries:** Inject `getenv` into `config.Load` and `io.Writer` into `logging.New` so tests avoid global environment mutation (`t.Setenv`) and run safely in parallel.
- **HTTP & streaming hygiene:** Avoid unbounded body buffering, propagate `context.Context` deadlines, ensure `ResponseWriter` wrappers implement `http.Flusher` and `Unwrap()`, and always re-panic `http.ErrAbortHandler` in recovery middleware.
- **Documentation comments:** Document every exported type, function, and method, and comment on non-obvious *why* decisions in code.
- **Tests:** Prefer table-driven tests with `t.Run`. Every test suite must pass under `-race`.
