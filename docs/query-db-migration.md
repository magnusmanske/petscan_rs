# Moving the tool database to `s58303__petscan`

The PSID store currently lives in `s51156__petscan`, on the `catscan2` tool's
database account. It is moving to `s58303__petscan`, owned by the `petscan`
tool. The table is large, so the copy runs online; only the final delta needs
a short write freeze.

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

## 1. Build the copy tool

The tool lives in `src/bin/migrate_query_db.rs`. If you will run it as a
Toolforge job, skip to [Running the copy on Toolforge](#running-the-copy-on-toolforge).
Otherwise build it on a host with Rust and network access to ToolsDB (the VPS
is fine):

```bash
cargo build --release --bin migrate_query_db
```

It takes one `replica.my.cnf`-style file per account, because ToolsDB grants
do not let one connection read the old database and write the new one.

The files are used as-is by the `toolforge` crate. When running on a machine
outside Wikimedia's network, each file needs the local-tunnel settings, the
same as the old `replica.my.cnf`:

```ini
[client]
user = …
password = …
local = true

[tunnels]
toolsdb = 3308
```

and the SSH tunnel must be open (`./connect_test_sql.sh` opens it). Otherwise
run the tool on the VPS or Toolforge bastion, where
`tools.db.svc.wikimedia.cloud` resolves. Both pools can use the same tunnel;
the tunnel is a plain TCP forward and the credentials select the account.

## 2. Create the new database and table

Put the `petscan` tool's credentials (its `replica.my.cnf`) on the VPS as a
separate file, e.g. `~/petscan.my.cnf`, `chmod 600`. Then:

```bash
./target/release/migrate_query_db \
  --old-cnf ~/replica.my.cnf \
  --old-schema s51156__petscan \
  --new-cnf ~/petscan.my.cnf \
  --new-schema s58303__petscan \
  --create
```

`--create` creates the database and applies `docs/query-schema.sql`, then
starts copying. Omit the flag on later runs.

## 3. Copy online

The first run copies in id order and logs progress every few seconds. It is
resumable: a rerun starts after the largest id already in the new table.

Leave the old PetScan running. Rerun the tool (without `--create`) as needed
until it reports `up to date` or only a small tail. If a batch exceeds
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

## Running the copy on Toolforge

The build-service image can run the same copy as a one-off job, which avoids
the slow consumer uplink. The web service keeps running; this only reads the
old database and writes the new one.

1. Put both credential files in the tool home. With `--mount=all`,
   `$TOOL_DATA_DIR` is the tool account's home (`/data/project/petscan`), i.e.
   the `~` you see on the bastion; in a build-service job `$HOME` is *not*
   that directory, so use `$TOOL_DATA_DIR`, not `~/…`.
   - `$TOOL_DATA_DIR/replica.my.cnf` is the tool's own (`s58303`) file.
   - Copy the old account's credentials to `$TOOL_DATA_DIR/s51156.my.cnf`,
     **without** `local` or `[tunnels]` (on Toolforge the real hostname
     resolves). `chmod 600` both.
2. The `migrate-psid` process type in `Procfile` runs `migrate_query_db.sh`.
   Push the code, then build the image:

   ```bash
   toolforge build start https://github.com/magnusmanske/petscan_rs/
   ```

   Building does not restart the web service. `toolforge jobs images` shows
   the image name; the examples below use `tool-petscan/tool-petscan:latest`.
3. Check the quota, then start the job:

   ```bash
   toolforge jobs quota
   toolforge jobs run migrate-psid \
     --image tool-petscan/tool-petscan:latest \
     --command "migrate-psid --create" \
     --mount=all --filelog
   ```

   `--mount=all` is required for the cnfs and log files. The default 512Mi /
   0.1 CPU is enough for this I/O-bound copy; add `--mem 1Gi --cpu 1` if the
   quota allows. Do not use `--wait`: its default timeout is 10 minutes and
   only controls the CLI, not the job.
4. Follow the logs:

   ```bash
   toolforge jobs logs migrate-psid -f
   # or, because --filelog is set (progress goes to stderr):
   tail -f /data/project/petscan/migrate-psid.err
   ```

5. For the tail, delete the finished job if it still exists and run it again
   without `--create` (a new job name works too):

   ```bash
   toolforge jobs run migrate-psid-2 \
     --image tool-petscan/tool-petscan:latest \
     --command "migrate-psid" --mount=all --filelog
   ```

   It resumes at the new table's `MAX(id)`.

The wrapper uses `OLD_CNF`/`NEW_CNF`/`OLD_SCHEMA`/`NEW_SCHEMA` if set; the
defaults are the paths and schema names above. If the web service has already
used the tool's CPU quota, lower it temporarily or request a quota increase
(`toolforge jobs quota` shows the current usage).

## 4. Cut over (short freeze)

1. Pre-stage the new binary/image:
   - VPS: build the new code, but do not restart yet.
   - Toolforge: push the code, run `./build.sh`, and wait for the image build
     to finish. Do not run `./restart.sh` yet.
2. Stop both writers:
   - VPS: `sudo systemctl stop petscan`
   - Toolforge: stop the web service (`toolforge webservice stop`, or the
     equivalent for the current CLI).
3. Copy the final delta with the same method as the bulk copy: locally, or
   as a Toolforge job without `--create`. This should be quick and may print
   `up to date at id …`.
4. In both deployments' `config.json`, set
   `"schema": "s58303__petscan"` and remove any `db_credentials_file` entry.
5. Start both deployments with the new binary/image:
   - VPS: install/copy the built binary, `sudo systemctl start petscan`
   - Toolforge: `./restart.sh` (the image was built in step 1)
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

`DROP`/`TRUNCATE` frees the space; `DELETE` does not. Also remove the old
credentials from the VPS and Toolforge.

## Rollback

Keep `s51156__petscan` until the new database is verified. To roll back, stop
both deployments, restore the old binary/config, and start. PSIDs created
after the switch exist only in the new table; for a short window that is
usually acceptable, or copy those ids back.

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
