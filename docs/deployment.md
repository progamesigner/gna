# Deployment

Gná is one binary. `gna serve` is the long-running process, and the other
commands are run beside it against the same database. It listens on no port:
there is no health endpoint and no metrics. It logs JSON lines to standard
error and stops on SIGINT or SIGTERM.

Run one `gna serve` for each database. The tests do not cover several of them
sharing one.

## Settings

Everything else, including accounts, subscriptions and tokens, is in the
database and set with `gna` commands.

| Variable | Default | Meaning |
|---|---|---|
| `GNA_DATABASE_URL` | `/data/gna.db` | A SQLite path, or a `postgres://` or `postgresql://` address |
| `GNA_SECRET_KEY` | required | 32 bytes in base64. Make one with `gna key generate` |
| `GNA_POLL_INTERVAL` | `5m` | How often each subscription is polled. Above `5m` it also raises the [outage threshold](health.md#what-counts-as-an-outage) |
| `GNA_RELOAD_INTERVAL` | `1m` | How often `serve` reads subscriptions and connectors again |
| `GNA_RESYNC_SKEW` | `5m` | How far before the last successful poll a [resync](subscriptions.md#when-gmail-no-longer-has-the-history) still reports mail |
| `GNA_BACKOFF_BASE` | `1s` | The wait after a first failed poll, pull or `watch` registration. It doubles with each further failure |
| `GNA_BACKOFF_MAX` | `5m` | The longest wait between failed polls, pulls or `watch` registrations |
| `GNA_WATCH_RENEW_BEFORE` | `48h` | Renew a Gmail `watch` when this much time or less remains before expiry |
| `GNA_WATCH_WARN_BEFORE` | `24h` | Warn before a Gmail `watch` expires. Must be shorter than `GNA_WATCH_RENEW_BEFORE` |

The durations use Go's format, such as `30s` or `5m`, and must be positive.
Gná adds up to a fifth to each wait after a failure so that subscriptions do
not retry together.

Only `gna version`, `gna key generate` and `gna help` run without a database
and a key.

## The secret key

`GNA_SECRET_KEY` encrypts the OAuth client secret, the refresh tokens, the
sink tokens and the Gmail Pub/Sub service account key. Keep it out of the
database's backups and give it to every `gna` command that uses the database.

With a different key, commands that only list things still work, but anything
that needs a token fails with `cannot decrypt … (wrong GNA_SECRET_KEY?)`. Gná
has no command to change the key. If you lose it, store the OAuth client
again, authorize each account again and set each sink again.

## The database

A value that starts with `postgres://` or `postgresql://` is PostgreSQL.
Anything else is the path of a SQLite file, which Gná creates if it is
missing. The directory must exist and be writable.

SQLite runs in write-ahead mode, so the file has `-wal` and `-shm` files
beside it. Back them up together. Other `gna` commands can use the file while
`serve` runs.

Every command that opens the database first brings its tables up to date.
Upgrades only go forward, so back up the database before you run a newer
version. An older `gna` refuses a database that a newer one has upgraded.

Do not restore that backup to go back from 0.1.1 to 0.1.0. Since 0.1.1 the
event keys contain the subscription's id, so 0.1.0 would report the mail since
the backup again under its old keys, and Huginn would start a second run for
it. Stop `serve` and start 0.1.0 on the same database instead. Both versions
use the same tables.

### Upgrade to 0.3.0

Version 0.3.0 changes the tables the first time any of its commands opens the
database. After that, version 0.2.0 stops with `database schema is version 4,
newer than this gna knows (2)`. The only way back is a backup from before the
upgrade, so make one first. Version 0.1.2 and earlier can upgrade directly.

1. Stop `gna serve`.
2. Back up the database. For SQLite, copy the file and, if they exist, the
   `-wal` and `-shm` files beside it:

   ```sh
   mkdir gna-before-0.3.0
   cp -a gna.db* gna-before-0.3.0/
   ```

   For PostgreSQL, `gna` here is the database's name:

   ```sh
   pg_dump --format=custom --file=gna-before-0.3.0.dump gna
   ```

3. Start version 0.3.0, then check it with `gna subscription check` and
   `gna health`.

Cursors, events and event keys stay as they are, so the upgrade does not
report old mail again. Gná keeps polling only until you configure
[Gmail Pub/Sub](subscriptions.md#push-notifications-gmail-watch-and-pubsub).

To go back to 0.2.0, stop `serve` and restore the backup. If you configured
Pub/Sub, Gmail still publishes to the topic until its `watch` expires, and
0.2.0 does not read it. For SQLite, delete `gna.db`, `gna.db-wal` and
`gna.db-shm`, then copy the files back:

```sh
rm -f gna.db gna.db-wal gna.db-shm
cp -a gna-before-0.3.0/gna.db* .
```

For PostgreSQL, restore into an empty database. Run this as an administrator,
such as `postgres`, and replace `ROLE` with the user in `GNA_DATABASE_URL`.
Otherwise the tables belong to the administrator and Gná stops with
`permission denied for schema public`:

```sh
dropdb gna
createdb -O ROLE gna
pg_restore --no-owner --role=ROLE --dbname=gna gna-before-0.3.0.dump
```

Whatever Gná recorded after the backup is lost, including events, outages and
changes to accounts, subscriptions and sinks. Version 0.2.0 then reads the
mail since the backup again. In Shadow mode it only records that mail again.
With a sink it sends those events a second time. They use the same key format,
so Huginn recognizes the ones whose newest message is the same.

### Upgrade to 0.2.0

Version 0.2.0 changes the tables the first time any of its commands opens the
database. After that, version 0.1.2 and earlier stop with `database schema is
version 2, newer than this gna knows (1)`. The only way back is a backup from
before the upgrade, so make one first.

1. Stop `gna serve`.
2. Back up the database. For SQLite, copy the file and, if they exist, the
   `-wal` and `-shm` files beside it:

   ```sh
   mkdir gna-before-0.2.0
   cp -a gna.db* gna-before-0.2.0/
   ```

   For PostgreSQL, `gna` here is the database's name:

   ```sh
   pg_dump --format=custom --file=gna-before-0.2.0.dump gna
   ```

3. Start version 0.2.0.

Cursors, events and event keys stay as they are, so the upgrade does not
report old mail again. [`gna health`](health.md) knows nothing from before the
last successful poll of the old version. If `serve` was stopped for longer
than the outage threshold, the upgrade itself shows up as an outage.

To go back to 0.1.2, stop `serve` and restore the backup. For SQLite, delete
`gna.db`, `gna.db-wal` and `gna.db-shm`, then copy the files back. For
PostgreSQL, restore into an empty database as an administrator. `ROLE` is the
user in `GNA_DATABASE_URL`:

```sh
dropdb gna
createdb -O ROLE gna
pg_restore --no-owner --role=ROLE --dbname=gna gna-before-0.2.0.dump
```

Whatever Gná recorded after the backup is lost, including events, outages and
changes to accounts, subscriptions and sinks. Version 0.1.2 then reads the
mail since the backup again. In Shadow mode it only records that mail again.
With a sink it sends those events a second time. They use the same key format,
so Huginn recognizes the ones whose newest message is the same.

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

The image contains only the binary, at `/gna`, and runs as user 65532. Its
default database is the SQLite file `/data/gna.db`.

Mount a named volume at `/data` to keep the database:

```sh
export GNA_SECRET_KEY="$(docker run --rm ghcr.io/progamesigner/gna:latest key generate)"
docker run --rm -v gna:/data -e GNA_SECRET_KEY \
  ghcr.io/progamesigner/gna:latest status
```

Keep the key: every later command on that volume needs the same one. Without
`-v`, Docker makes an unnamed volume for each container, and `--rm` deletes it
when the container exits.

With a read-only root filesystem, only `/data` has to be writable. For a first
look, memory is enough, and that database is gone when the container exits:

```sh
docker run --rm --read-only --tmpfs /data:uid=65532,gid=65532 \
  -e GNA_SECRET_KEY ghcr.io/progamesigner/gna:latest status
```

A directory of the host that you mount at `/data` has to be writable by user
65532. The image cannot change its owner.

### Volumes from version 0.1.1 and earlier

In the images of version 0.1.1 and earlier, `/data` belonged to root, so Gná
failed with `unable to open database file`. A named volume that is still empty
after that needs no repair: Docker gives it the right owner when a newer image
first mounts it.

A volume that already holds files keeps its owner, for example when you ran
version 0.1.1 or earlier with `--user 0`. A newer image fails on it with
`attempt to write a readonly database`. Stop every container that uses the
volume, back it up, and give its files to user 65532:

```sh
docker run --rm -v gna:/data busybox chown -R 65532:65532 /data
```

## Kubernetes

`deploy/shadow.yaml` is an example Deployment that runs `gna serve` against
PostgreSQL with a read-only root filesystem. It does not work as it is. Before
you apply it:

- Replace the image, which is a placeholder.
- Replace the PostgreSQL host in `GNA_DATABASE_URL`, and the namespace if you
  do not use `default`.
- Create a Secret named `gna-shadow` with the keys `GNA_SECRET_KEY` and
  `GNA_DB_PASSWORD_URI`. The second is the database password, percent-encoded
  so that it can sit inside an address.
- Set `replicas` to 1. The file ships with 0.

Run the other commands in the pod, for example
`kubectl exec -it deploy/gna-shadow -- /gna subscription add …`.
[Google accounts](connectors.md#from-a-pod-or-over-ssh) says how to finish
Google's consent from there.
