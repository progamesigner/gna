# Development

You need Go 1.27.5 or newer. Docker is needed only for the image check.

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
container on the image's default storage, on a new named volume, and on a
tmpfs with a read-only root filesystem.

## Tests

The tests never call Google or a real Huginn. `internal/fakegmail` is one
account's mailbox in memory, with paged history that can expire, `users.watch`,
the OAuth token endpoint and injected failures. `internal/fakepubsub` is an
in-memory Pub/Sub pull and acknowledge server. The fake Huginn is in
`internal/detector/huginn_test.go`.

Tests that touch the database run on SQLite. They also run on PostgreSQL when
`GNA_TEST_POSTGRES_URL` names a server, each test in a schema of its own that
it drops afterwards:

```sh
GNA_TEST_POSTGRES_URL='postgres://postgres:test@localhost:5432/gna?sslmode=disable' \
  go test -race ./...
```

Without the variable the PostgreSQL half does not run, and neither does the
test that compares the two schemas. CI sets it, with PostgreSQL 18.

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
| Migrations and the two schemas | `internal/store/migrate_test.go` |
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

SQLite and PostgreSQL have the same tables, columns, constraint names and
indexes. The schema uses singular table names, an `id` identity key, business
keys as named unique constraints, `timestamptz` and `jsonb` columns (text with
checks in SQLite), and a CHECK on every status column.

A migration is one file for each database, with the same name, under
`internal/store/migrations/postgres` and `internal/store/migrations/sqlite`,
plus an entry in `internal/store/migrate.go`. Migrations only go forward. To
undo one, add another. The files are split on `;`, so a comment cannot contain
one.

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
