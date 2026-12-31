# Deployment

Gná is one binary. `gna serve` is the long-running process, and the other
commands are run beside it against the same database. It listens on no port:
there is no health endpoint and no metrics. It logs JSON lines to standard
error and stops on SIGINT or SIGTERM.

Run one `gna serve` for each database. The tests do not cover several of them
sharing one.

## Settings

Gná reads `gna.yaml` in the working directory, or the file that
`GNA_CONFIG_FILE` names. Every command reads it, so run them all with the same
file. Start from [gna.example.yaml](../gna.example.yaml). Accounts,
subscriptions and tokens are in the database and set with `gna` commands.

| Setting | Default | Meaning |
|---|---|---|
| `version` | required | `1`. Gná does not start with another version |
| `database_url` | required | A `postgres://` or `postgresql://` address |
| `secret_key` | required | 32 bytes in base64. Make one with `gna key generate` |
| `poll_interval` | `5m` | How often each subscription is polled. Above `5m` it also raises the [outage threshold](health.md#what-counts-as-an-outage) |
| `reload_interval` | `1m` | How often `serve` reads subscriptions and connectors again |
| `resync_skew` | `24h` | How far before the last successful poll a [resync](subscriptions.md#when-gmail-no-longer-has-the-history) still reports mail |
| `backoff_base` | `1s` | The wait after a first failed poll, pull or `watch` registration. It doubles with each further failure |
| `backoff_max` | `5m` | The longest wait between failed polls, pulls or `watch` registrations |

Gná replaces `${NAME}` in a value with that environment variable. Keep the
database address and the key out of the file this way, as the example does. An
unset variable or an unknown setting is an error.

The durations use Go's format, such as `30s` or `5m`, and must be positive.
Gná adds up to a fifth to each wait after a failure so that subscriptions do
not retry together.

Only `gna version`, `gna key generate` and `gna help` run without the file and
a database.

## The secret key

`secret_key` encrypts the OAuth client secret, the refresh tokens, the
sink tokens and the Gmail Pub/Sub service account key. Keep it out of the
database's backups and give it to every `gna` command that uses the database.

With a different key, commands that only list things still work, but anything
that needs a token fails with `cannot decrypt … (wrong GNA_SECRET_KEY?)`. Gná
has no command to change the key. If you lose it, store the OAuth client
again, authorize each account again and set each sink again.

## The database

Create a PostgreSQL database and set `GNA_DATABASE_URL` to its connection
URL. The database user needs permission to create and alter tables in the
target schema. CI tests with PostgreSQL 18.

[dbmate](https://github.com/amacneil/dbmate) creates the tables and brings them
up to date. Run it before you start a new version, from a checkout of that
version or [from its image](#container-image):

```sh
DATABASE_URL="$GNA_DATABASE_URL" go tool dbmate --migrations-dir migrations --no-dump-schema --migration-lock migrate
```

If the server has no TLS, add `sslmode=disable` to the address. Without it
dbmate stops with `SSL is not enabled on the server`, although `gna` connects.

`gna` itself never changes the tables. `gna serve` stops with an error at the
start when it cannot reach the database or the tables are missing.

### Upgrade from 0.3.0

Upgrade 0.2.0 or older to 0.3.0 first, as described below, and
[back up the database](#back-up-and-restore).

1. Write `gna.yaml` and move the `GNA_POLL_INTERVAL`, `GNA_RELOAD_INTERVAL`,
   `GNA_RESYNC_SKEW`, `GNA_BACKOFF_BASE` and `GNA_BACKOFF_MAX` you set into it.
   Gná no longer reads those variables. Keep the same database and key.
2. Tell dbmate once that the tables exist. Skip this on a new database:

   ```sh
   psql "$GNA_DATABASE_URL" -c "CREATE TABLE IF NOT EXISTS schema_migrations (version varchar PRIMARY KEY); INSERT INTO schema_migrations VALUES ('20261231000000') ON CONFLICT DO NOTHING"
   ```

3. Run dbmate as above, then start the new version. Check it with
   `gna subscription check` and `gna health`.

The tables stay the same, so 0.3.0 keeps working during the upgrade, and you
can go back to it on the same database with its old variables. Leave the table
`schema_migration` in place, because 0.3.0 reads it.

Do not restore that backup to go back from 0.1.1 to 0.1.0. Since 0.1.1 the
event keys contain the subscription's id, so 0.1.0 would report the mail since
the backup again under its old keys, and Huginn would start a second run for
it. Stop `serve` and start 0.1.0 on the same database instead. Both versions
use the same tables.

### Upgrade to 0.3.0

[Back up the database](#back-up-and-restore) first. You can do this while Gná
runs. Then start version 0.3.0. The first command applies migrations 3
through 5 to a 0.2.0 database. Version 0.1.2 and earlier can upgrade directly,
but read [Upgrade to 0.2.0](#upgrade-to-020) too.

During a rolling update, running 0.2.0 processes can still read and write but
ignore delivery delays. Finish replacing them before relying on backoff. A new
0.2.0 process refuses schema version 5. Check the new version with
`gna subscription check` and `gna health`.

Cursors, events and event keys stay as they are, so the upgrade does not
report old mail again. Gná keeps polling only until you configure
[Gmail Pub/Sub](subscriptions.md#push-notifications-gmail-watch-and-pubsub).

To go back to 0.2.0, restore the backup. If you configured Pub/Sub, Gmail
still publishes to the topic until its `watch` expires, and 0.2.0 does not
read it.

### Upgrade to 0.2.0

Stop `gna serve` and [back up the database](#back-up-and-restore) before you
start version 0.2.0. The first command that opens the database changes its
tables. After that, version 0.1.2 and earlier stop with `database schema is
version 2, newer than this gna knows (1)`, and restoring the backup is the only
way back.

Cursors, events and event keys stay as they are, so the upgrade does not
report old mail again. [`gna health`](health.md) knows nothing from before the
last successful poll of the old version. If `serve` was stopped for longer
than the outage threshold, the upgrade itself shows up as an outage.

### Back up and restore

`gna` at the end is the database's name:

```sh
pg_dump --format=custom --file=gna-before-upgrade.dump gna
```

To restore, stop `serve` and run this as an administrator, such as `postgres`.
Replace `ROLE` with the user in `GNA_DATABASE_URL`. Otherwise the tables belong
to the administrator and Gná stops with `permission denied for schema public`:

```sh
dropdb gna
createdb -O ROLE gna
pg_restore --no-owner --role=ROLE --dbname=gna gna-before-upgrade.dump
```

Whatever Gná recorded after the backup is lost, including events, outages and
changes to accounts, subscriptions and sinks. The older version then reads the
mail since the backup again. In Shadow mode it only records that mail again.
With a sink it sends those events a second time. Versions 0.1.1 to 0.3.0 use
the same key format, so Huginn recognizes the events whose newest message is
the same.

## Binaries

[GitHub Releases](https://github.com/progamesigner/gna/releases) has binaries
for Linux, macOS and Windows on amd64 and arm64, named
`gna_<version>_<os>_<arch>`, and a `SHA256SUMS` file. To check a download on
Linux:

```sh
sha256sum --check --ignore-missing SHA256SUMS
```

`gna version` prints the version with a `v` in front, for example `v0.1.0`. A
binary you built with plain `go build` prints `dev`.

## Container image

The image is `ghcr.io/progamesigner/gna`, for linux/amd64 and linux/arm64.
A stable release `v0.1.0` is tagged `0.1.0`, `0.1` and `latest`; from version
1 on there is also a tag for the major version. A prerelease gets only its
full version.

The image runs `/gna` as user 65532 and includes `/dbmate` and `/migrations`.
It works with a read-only filesystem.
Set `GNA_DATABASE_URL` to a PostgreSQL URL reachable from the container and
write `gna.yaml` so that user 65532 can read it.
For an empty database, generate a key and save it for later commands.
For an existing database, use its original key.

```sh
export GNA_SECRET_KEY="$(docker run --rm ghcr.io/progamesigner/gna:latest key generate)"
docker run --rm --read-only -e DATABASE_URL="$GNA_DATABASE_URL" --entrypoint /dbmate \
  ghcr.io/progamesigner/gna:latest --migrations-dir /migrations --no-dump-schema --migration-lock migrate
docker run --rm --read-only -e GNA_DATABASE_URL -e GNA_SECRET_KEY \
  -e GNA_CONFIG_FILE=/gna.yaml -v "$PWD/gna.yaml:/gna.yaml:ro" \
  ghcr.io/progamesigner/gna:latest status
```

## Kubernetes

`deploy/shadow.yaml` is an example Deployment that runs `gna serve` against
PostgreSQL with a read-only root filesystem. Its settings are in a ConfigMap,
and an init container runs dbmate. It does not work as it is. Before you apply
it:

- Replace both images, which are placeholders. Use the same one for both.
- Replace the PostgreSQL host in `DATABASE_URL` and `GNA_DATABASE_URL`, remove
  `sslmode=disable` if the server has TLS, and the namespace if you
  do not use `default`.
- Create a Secret named `gna-shadow` with the keys `GNA_SECRET_KEY` and
  `GNA_DB_PASSWORD_URI`. The second is the database password, percent-encoded
  so that it can sit inside an address.
- Set `replicas` to 1. The file ships with 0.

Run the other commands in the pod, for example
`kubectl exec -it deploy/gna-shadow -- /gna subscription add …`.
[Google accounts](connectors.md#from-a-pod-or-over-ssh) says how to finish
Google's consent from there.
