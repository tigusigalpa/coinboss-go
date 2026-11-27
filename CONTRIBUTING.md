# Contributing to coinboss-go

Thanks for taking the time to contribute.

## Ground rules

- **Zero dependencies.** The SDK must stay standard-library only — that includes the
  WebSocket transport in `stream/`.
- **Generated code is generated.** The service files (`markets.go`, `funding.go`, ...)
  are produced by `scripts/generate.py` from the live API catalog and OpenAPI spec in
  `.meta/`. Don't hand-edit them; fix the generator and regenerate.
- **Tests are hermetic.** Unit tests must run against `httptest` servers and real-JSON
  fixtures in `testdata/`. Live-API checks go in `integration_test.go` behind the
  `integration` build tag.

## Development workflow

```bash
go build ./...
go vet ./...
gofmt -l .                 # must output nothing
go test -race ./...
```

Regenerate service code after a spec update:

```bash
# refresh .meta/catalog.json and .meta/openapi.json first, then:
python scripts/generate.py
go build ./...
```

Adding a fixture:

```bash
curl -s "https://www.coinboss.com/api/<endpoint>" > testdata/<category>_<id>.json
# then map it in fixtures_test.go
```

## Pull requests

- One logical change per PR.
- Match existing style: `gofmt`, idiomatic Go, compact code, doc comments on exported API.
- Add or update tests for behavior changes.
- Don't commit secrets — the public API needs no key anyway.

## Reporting bugs

Open an issue with:

- Go version (`go version`)
- The endpoint / method involved
- The request you made and the response (or `APIError`) you got back
- A minimal reproducer if possible
