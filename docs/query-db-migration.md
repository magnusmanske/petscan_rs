# Moving the tool database to `s58303__petscan`

The PSID store currently lives in `s51156__petscan`, on the `catscan2` tool's
database account. It is moving to `s58303__petscan`, owned by the `petscan`
tool. PetScan runs only on Toolforge now, so the copy runs there as a
build-service job. It runs online; only the final delta needs a short write
freeze.

What changes:

- `query` gets the schema in [`query-schema.sql`](query-schema.sql):
  `BIGINT UNSIGNED` ids, an MD5 `query_hash` index, and a compressed
  `query_data` column.
- `started_queries` is no longer used by the code and is **not** copied.
- Ids are preserved, so every existing PSID keeps resolving.
- The old table's secondary indexes are not recreated. The new table has only
  the primary key and the non-unique `query_hash` index.

## Pre-flight

```sql
SHOW CREATE TABLE query;      -- note any extra indexes; they are not copied
SELECT MAX(id) FROM query;    -- the copy resumes after the new table's max id
SELECT COUNT(*) FROM query WHERE querystring IS NULL;
```

The last query scans the whole table and may time out; it is optional. NULL
query strings are copied as empty strings (with a warning).

Make sure the `s58303` account has room for the copy: both databases exist
while the migration runs.

## 1. Prepare the Toolforge job

The `migrate-psid` process type in `Procfile` runs `migrate_query_db.sh`. The
job needs `--mount=all`, because the tool home holds the credential files.

With `--mount=all`, `$TOOL_DATA_DIR` is the tool account's home
(`/data/project/petscan`), i.e. the `~` you see on the bastion; in a
build-service job `$HOME` is *not* that directory, so use `$TOOL_DATA_DIR`,
not `~/…`.

Both credential files live there:

- `$TOOL_DATA_DIR/replica.my.cnf` is the tool's own (`s58303`) file, provided
  by Toolforge. Leave it alone.
- `$TOOL_DATA_DIR/s51156.my.cnf` holds the old account's credentials. Make
  sure it has **no `local` or `[tunnels]`** settings (on Toolforge the real
  hostname resolves):

  ```ini
  [client]
  user = s51156
  password = …
  ```

`chmod 600` both. The wrapper rejects a `local=true` file with a clear error,
because that would send the connection to `127.0.0.1`.

Then push the code and build the image:

```bash
toolforge build start https://github.com/magnusmanske/petscan_rs/
toolforge jobs images    # confirm the image name
```

Building does not restart the web service. The examples below use
`tool-petscan/tool-petscan:latest`; use whatever `toolforge jobs images`
prints.

Check the quota before starting:

```bash
toolforge jobs quota
```

The web service requests 2 CPU, which may already use the tool's 2-CPU quota.
The copy itself is I/O-bound and needs only the default 512Mi / 0.1 CPU. If
the job cannot be scheduled, temporarily lower the web service's CPU or
request a quota increase.

## 2. Create the new database and start the online copy

```bash
toolforge jobs run migrate-psid \
  --image tool-petscan/tool-petscan:latest \
  --command "migrate-psid --create" \
  --mount=all --filelog
```

`--create` creates the database and applies `docs/query-schema.sql`, then
starts copying. Do not use `--wait`: its 10-minute default only controls the
CLI, not the job.

Follow the logs:

```bash
toolforge jobs logs migrate-psid -f
# or, because --filelog is set (progress goes to stderr):
tail -f /data/project/petscan/migrate-psid.err
```

## 3. Catch up and rerun

The copy is resumable: a rerun starts after the largest id already in the new
table.

Leave the old PetScan running. Delete the finished job if it still exists,
then run it again without `--create` (a new job name works too):

```bash
toolforge jobs run migrate-psid-2 \
  --image tool-petscan/tool-petscan:latest \
  --command "migrate-psid" --mount=all --filelog
```

Repeat until it reports `up to date` or only a small tail. If a batch exceeds
`max_allowed_packet`, rerun with a smaller `--batch-size`.

Once the new `query_hash` index exists, the duplicate count that timed out on
the old table is cheap:

```sql
SELECT COUNT(*) - COUNT(DISTINCT query_hash) FROM query;
SELECT query_hash, COUNT(*) AS n FROM query
GROUP BY query_hash HAVING n > 1 ORDER BY n DESC LIMIT 20;
```

Duplicates are expected and kept: each has a PSID that must keep resolving.
The application returns the oldest matching id for new identical queries.

The wrapper uses `OLD_CNF`/`NEW_CNF`/`OLD_SCHEMA`/`NEW_SCHEMA` if set; the
defaults are the paths and schema names above.

## 4. Cut over (short freeze)

1. Pre-stage the new image: push the code, run `./build.sh`, and wait for the
   build to finish. Do not run `./restart.sh` yet.
2. Stop the web service (`toolforge webservice stop`, or the equivalent for
   the current CLI).
3. Copy the final delta by running the job again without `--create`. This
   should be quick and may print `up to date at id …`.
4. In `/data/project/petscan/config.json`, set
   `"schema": "s58303__petscan"` and remove any `db_credentials_file` entry:
   the service now uses the tool's own `replica.my.cnf`.
5. Start the web service from the pre-built image:

   ```bash
   ./restart.sh
   ```

6. Verify:
   - `SELECT MAX(id) FROM s58303__petscan.query;` matches the old max.
   - An old PSID resolves: `/?psid=<old id>` in a browser, or
     `curl 'https://petscan.toolforge.org/?psid=<old id>&doit=1&format=json'`.
   - A new query runs and its PSID resolves.

## 5. Clean up

After a rollback window:

```sql
DROP DATABASE s51156__petscan;
```

`DROP`/`TRUNCATE` frees the space; `DELETE` does not. Also remove
`/data/project/petscan/s51156.my.cnf`.

## Rollback

Keep `s51156__petscan` until the new database is verified. To roll back, stop
the web service, restore the old `schema`/`db_credentials_file` settings, and
redeploy the pre-migration code (the new code expects the new table). PSIDs
created after the switch exist only in the new table; for a short window that
is usually acceptable, or copy those ids back.

## Notes

- Do not point the new code at the new database before the final delta unless
  the new table's `AUTO_INCREMENT` is above the old `MAX(id)`; the short
  freeze avoids that problem.
- `created` is copied verbatim, including rows written before February 2020
  in the old `YYYY-MM-DD- HH:MM:SS` format.
- The migration uses `COMPRESS()` on the destination server, so the new
  `query_data` is zlib-compressed. `COALESCE(UNCOMPRESS(query_data),
  query_data)` also reads uncompressed rows, so a partially copied table does
  not break lookups.

## Appendix: running the copy locally

For a quick test, or if the Toolforge job cannot get CPU quota, the tool can
also run from a checkout:

```bash
cargo build --release --bin migrate_query_db

./target/release/migrate_query_db \
  --old-cnf ./replica.my.cnf --old-schema s51156__petscan \
  --new-cnf ./petscan.my.cnf --new-schema s58303__petscan \
  --create
```

The local-dev `replica.my.cnf` already has `local=true` and a `[tunnels]`
`toolsdb` entry; give the s58303 file the same settings and keep the SSH
tunnel open (`./connect_test_sql.sh`). This is the slow path; the Toolforge
job is preferred.
