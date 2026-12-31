# Development

You need Go 1.27.5 or newer. Database tests need PostgreSQL. The image check needs Docker.

## Checks

CI runs these, and all of them pass before a change is done:

```sh
test -z "$(gofmt -l cmd internal)"
go vet ./...
go test -race ./...
docker build -t gna:test .
```

CI also builds `./cmd/gna` with `CGO_ENABLED=0` for Linux, macOS and Windows
on amd64 and arm64, so a dependency that needs cgo breaks the build. After
building the image, it checks that `gna version` matches the `VERSION` file
and that `connector list`, `subscription list` and `status` run in the
container with a read-only filesystem against PostgreSQL 18. It also
generates the tables in `internal/db` again and fails if they changed.

## Tests

The tests never call Google or a real Huginn. `internal/fakegmail` is one
account's mailbox in memory, with paged history that can expire, `users.watch`,
the OAuth token endpoint and injected failures. `internal/fakepubsub` is an
in-memory Pub/Sub pull and acknowledge server. The fake Huginn is in
`internal/detector/huginn_test.go`.

Set `GNA_TEST_POSTGRES_URL` to a test database where the user can create
schemas. Each test creates its own schema and drops it afterwards.

```sh
GNA_TEST_POSTGRES_URL='postgres://postgres:test@localhost:5432/gna?sslmode=disable' \
  go test -race ./...
```

Without the variable, Go skips database tests. CI sets it.

| Behaviour | Tests |
|---|---|
| What is reported, once, across restarts, replays and resyncs | `internal/detector/acceptance_test.go` |
| Shadow mode, delivery, retries and which sink an event goes to | `internal/detector/huginn_test.go` |
| A Huginn that is slow or overloaded | `internal/detector/slow_sink_test.go` |
| Outages: when one starts and ends, and its causes | `internal/store/outage_test.go`, `cmd/gna/health_test.go` |
| A clock that goes back, health while polls go on, and the order of changes | `internal/store/clock_test.go`, `cmd/gna/health_property_test.go` |
| Sender, subject, automatic replies and odd headers | `internal/gmail/headers_test.go`, `internal/detector/details_test.go` |
| Accounts and identities kept apart | `internal/detector/accounts_test.go`, `internal/store/store_test.go` |
| Retries against Gmail and backoff after failed polls | `internal/detector/retry_test.go` |
| Gmail watch registration, retries, renewal, expiry warnings, Pub/Sub hints, idle and failing pulls, and fallback catch-ups | `internal/gmail/watch_test.go`, `internal/pubsub/pubsub_test.go`, `internal/detector/push_test.go`, `cmd/gna/pubsub_test.go` |
| Starting, stopping and pausing subscriptions | `internal/watch/manager_test.go` |
| Consent, grant checks and revoked tokens | `internal/connector/google_test.go`, `internal/oauth/oauth_test.go` |
| Encryption of stored secrets | `internal/secret/secret_test.go`, `internal/store/store_test.go` |
| The settings file | `internal/config/config_test.go` |
| The commands and their output | `cmd/gna` |

## How a poll runs

`watch.Manager` reads the active subscriptions at every reload and keeps one
`watch.Worker` for each. A worker calls `detector.Tick` every poll interval.
A tick asks the subscription's `source.Source` what changed since the cursor,
has `store.Record` write the new events and the new cursor in one transaction,
and then sends the pending events, also when the source could not be read.

That transaction also ends the subscription's open outage, or records the gap
since the last poll. Outages are opened by `watch.Manager`, which asks
`store.Stall` about every active subscription at each reload.

A new kind of source implements `source.Source`. Gmail's is in
`internal/gmail`.

## The database schema

The schema uses singular table names, an `id` identity key, business keys as
named unique constraints, `timestamptz` and `jsonb` columns, and a CHECK on
every status column.

Add each migration to `migrations` as a dbmate SQL file. dbmate runs each file
in its own transaction. The version before must keep working on the new schema,
because it still runs while the new one rolls out. Start a file that changes an
existing table with `SET LOCAL lock_timeout = '3s';`, so that it does not block
that version for long.

The store builds its queries with [Jet](https://github.com/go-jet/jet) from the
tables in `internal/db`. After a new migration, generate them again from a
disposable database named `gna` and commit the result:

```sh
export DATABASE_URL='postgres://postgres:test@localhost:5432/gna?sslmode=disable'
go tool dbmate --migrations-dir migrations --no-dump-schema --migration-lock migrate
go generate ./internal/store
```

## Releases

The version is the `VERSION` file. CI and the image build put it into the
binary with a `v` in front.

After the checks pass on a push to `main`, CI publishes the image as
`ghcr.io/progamesigner/gna:sha-<short>`, with a 7-character commit id, and
nothing else. A tag such as `v0.1.0` starts a release. The tag has to match
`VERSION` and point at a commit on `main` whose image was published. The
release does not build the image again. It checks that the published image was
built from that commit and gives the same image its version tags. It then
builds the six binaries and publishes them with `SHA256SUMS` on GitHub. A tag
with a suffix, such as `v1.2.3-rc.1`, becomes a prerelease.
