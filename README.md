# pgCustard collector

A collector you can run close to your database, for gathering statistics and metadata to send to [pgCustard](https://pgcustard.com).

## What it sends

- Database statistics and the Postgres version
- Table and index statistics and definitions
- Statistics and top query texts from `pg_stat_statements`, with quoted values replaced by placeholders like `$1` (as a failsafe, so are long numbers that pass the Luhn check)

What might still be sensitive:

- Object names and definitions, including partial-index conditions
- Comments and some (unquoted) numbers in query texts
- The application or user holding back cleanup in this database
- A prepared transaction’s ID, if it’s holding back cleanup in any database on the server
- The names of other databases on the server: whichever is closest to transaction ID wraparound, and whichever has the oldest hold on cleanup
- Errors from connecting and collecting, which can name hosts and users

## Requirements

- The database added in pgCustard, and a collector token for it.
- A monitoring user with `pg_monitor`, and optionally `pg_stat_statements`. See our [setup guides](https://pgcustard.com/docs#setup-guides).
- Outbound HTTPS to app.pgcustard.com, directly or through a proxy.
- 1GB of memory, even if monitoring several databases (usual use is 150–250MB).

## Run it

Put the settings in a file, for example `collector.env`:

```
PGHOST=db.example.com
PGDATABASE=app
PGUSER=pgcustard
PGPASSWORD=your_password
PGSSLMODE=verify-full
PGSSLROOTCERT=/etc/pgcustard/root.crt
PGCUSTARD_TOKEN=pgcustard_your_token
```

`print` collects once and prints the payload instead of sending it, and needs no token:

```
docker run --rm --env-file collector.env -v /etc/pgcustard:/etc/pgcustard:ro \
  quay.io/pgcustard/collector:0.1 print > payload.json
```

It exits with status 1 if it couldn’t collect everything, so it also works as a quick connection check.

`dry-run` collects every 30s like `run`, but keeps the payloads in `/data/dry-run/payloads` instead of sending them, and needs no token:

```
docker run -d --name pgcustard-collector-dry-run \
  --env-file collector.env -v /etc/pgcustard:/etc/pgcustard:ro \
  -v pgcustard-collector:/data quay.io/pgcustard/collector:0.1 dry-run
```

To copy the payloads out (each is gzipped JSON):

```
docker cp pgcustard-collector-dry-run:/data/dry-run/payloads .
```

Then start the collector:

```
docker run -d --name pgcustard-collector --restart unless-stopped \
  --env-file collector.env -v /etc/pgcustard:/etc/pgcustard:ro \
  -v pgcustard-collector:/data quay.io/pgcustard/collector:0.1
```

`docker logs pgcustard-collector` should show something like:

```
INFO pgCustard collector 0.1.5 started, collecting from db.example.com:5432/app every 30s and sending to https://app.pgcustard.com
INFO collected in 812ms, 1 sent, 0 waiting
```

The collector logs a line per collection. Problems are logged once, and again when they clear. We use `WARN` when the collector can continue, and `ERROR` when it can’t.

Payloads wait in `/data` if pgCustard can’t be reached or isn’t accepting them (before you subscribe, for example), and are sent oldest first once that’s resolved. Payloads over 7 days old are deleted, and so are the oldest ones when they take up more than 1GB per monitored database.

The `0.1` tag moves to each 0.1.x release, while each release’s full version tag stays put.

## Several databases

One collector can monitor several databases. List them in a file, laid out like Postgres’ [connection service file](https://www.postgresql.org/docs/current/libpq-pgservice.html). Each starts with a name of your choice, in square brackets:

```
[app]
host=app-db.example.com
port=5432
dbname=app
user=pgcustard
sslmode=verify-full
sslrootcert=/etc/pgcustard/app-ca.crt
pgcustard_token_file=/etc/pgcustard/app.token

[billing]
host=billing-db.example.com
port=5432
dbname=billing
user=pgcustard
sslmode=verify-full
sslrootcert=/etc/pgcustard/billing-ca.crt
pgcustard_token_file=/etc/pgcustard/billing.token
```

Put each setting on its own line, without quotes around the value. The settings are:

| In the file | Equivalent to |
|---|---|
| `host` | `PGHOST` |
| `port` | `PGPORT` |
| `dbname` | `PGDATABASE` |
| `user` | `PGUSER` |
| `password` | `PGPASSWORD` |
| `sslmode` | `PGSSLMODE` |
| `sslrootcert` | `PGSSLROOTCERT` |
| `url` | `PGCUSTARD_DATABASE_URL` |
| `pgcustard_token` | `PGCUSTARD_TOKEN` |
| `pgcustard_token_file` | `PGCUSTARD_TOKEN_FILE` |

Put the passwords in a [password file](https://www.postgresql.org/docs/current/libpq-pgpass.html), with a `host:port:database:user:password` line for each database. Then replace the settings in `collector.env` with the paths to both files (to monitor a single database, the settings above are all you need):

```
PGCUSTARD_DATABASES_FILE=/etc/pgcustard/databases.conf
PGPASSFILE=/etc/pgcustard/pgpass
```

The collector runs as user 10001, so make sure that user can read all of these files.

You can still set `PGPORT`, `PGUSER`, `PGSSLMODE`, and `PGSSLROOTCERT` as environment variables, which will act as defaults for databases that don’t specify their own.

Log lines include the database’s name, for example `INFO [app] collected in 812ms, 1 sent, 0 waiting`.

With several databases, `print` needs the name of one, for example `print billing`, while `dry-run` collects from all of them.

Before renaming a database, or moving from environment variables to a file, check that the log says “0 waiting”, as otherwise any waiting payloads won’t be sent.

## Settings

| Setting | Notes |
|---|---|
| `PGHOST` | Required, a hostname or IP address (not a Unix socket) |
| `PGPORT` | Defaults to 5432 |
| `PGDATABASE` | Required |
| `PGUSER` | Required |
| `PGPASSWORD` | Or `PGPASSFILE`, the path to a [password file](https://www.postgresql.org/docs/current/libpq-pgpass.html) |
| `PGSSLMODE` | Required: `verify-full` (our recommendation), `verify-ca`, `require`, or `disable` |
| `PGSSLROOTCERT` | The certificate authority to trust: a file, or `amazon-rds` or `supabase` for their bundled certificates (without it, `verify-full` trusts the usual public authorities) |
| `PGCUSTARD_DATABASE_URL` | A `postgres://` URL in place of the settings above. Any it leaves out, like `sslmode`, can still be set on their own. |
| `PGCUSTARD_TOKEN` | Or `PGCUSTARD_TOKEN_FILE`, the path to a file containing it |
| `PGCUSTARD_DATABASES_FILE` | The path to a file listing [several databases](#several-databases), in place of the settings for one |
| `PGCUSTARD_LOG_LEVEL` | `info` (the default), `warn`, or `error` |
| `HTTPS_PROXY` | A proxy to send through, as `host:port` or `http://host:port` |

Client certificates currently aren’t supported. Other libpq settings, like `PGSERVICE` and `PGSSLCERT`, have no effect (other than logging a warning).

## Hardening

These steps limit what the collector can reach, and let you check what it sends.

- **Network:** The collector only needs a connection to your database and outbound HTTPS to app.pgcustard.com. Our responses only say that a payload was stored, or why it wasn’t.
- **Encryption:** Set `PGSSLMODE` to `verify-full`.
- **Database role:** Give the collector a role of its own, with `pg_monitor` and nothing else, so it can read statistics but not the data in your tables. Allow it only from the collector’s address in `pg_hba.conf`, for example `hostssl app pgcustard 10.0.5.20/32 scram-sha-256`. The collector keeps one connection open per database and only reads, so these are safe (the limit covers the whole server, so allow two for each database you monitor on it):

  ```
  alter role pgcustard connection limit 2;
  alter role pgcustard set default_transaction_read_only = on;
  ```

- **Query text:** Consider setting `pg_stat_statements.track_utility` to `off`. Utility statements, like `COPY` or `ALTER`, can include unquoted values that `pg_stat_statements` leaves in.
- **The image:** Pin it by digest, and treat upgrades as reviewed changes. You can [verify it was built from this code](#verifying-a-release), or [build it yourself](#development). It runs as a non-root user, and has no shell.
- **Secrets:** Pass the password and token as files (`PGPASSFILE`, `PGCUSTARD_TOKEN_FILE`) rather than as environment variables. Tokens can only send metrics for one database, and you can rotate or revoke them in pgCustard.
- **Before you switch it on:** Run `dry-run` for a day or two, and review the payloads before switching to `run`.

## Verifying a release

To check a release’s code is ours, verify its signature with the release key on our [security page](https://pgcustard.com/security):

```
version=0.1.5
git clone https://github.com/pgmustard/pgcustard-collector.git
git -C pgcustard-collector checkout -q "v$version"
curl -fsS https://pgcustard.com/release-key > release-key
git -C pgcustard-collector -c gpg.ssh.allowedSignersFile="$PWD/release-key" verify-tag "v$version"
```

To check the published image was built from that code, rebuild it and compare the digests:

```
pgcustard-collector/build-image.sh
docker buildx imagetools inspect --format '{{.Manifest.Digest}}' "quay.io/pgcustard/collector:$version"
```

## Development

The collector is written in Clojure, and built and tested with [Leiningen](https://leiningen.org) on JDK 25 (the version its image runs):

```
lein test
```

Tests that need a database are skipped without one:

```
PGCUSTARD_TEST_POSTGRES_URL=postgresql://postgres@localhost/postgres lein test
```

To build the image:

```
docker build -t pgcustard-collector .
```

## Issues and pull requests

Issues are welcome. We develop the collector alongside pgCustard and copy it here for each release, so we can’t merge pull requests as they are, but we can apply a change you suggest.

## Security

To report a security issue, please email security@pgcustard.com rather than opening an issue.

## License

Apache 2.0, see [LICENSE](LICENSE).

The libraries the collector includes, and their licenses, are in [THIRD-PARTY-NOTICES](THIRD-PARTY-NOTICES).
