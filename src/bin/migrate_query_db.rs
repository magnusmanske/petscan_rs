//! One-off, resumable copy of the PSID store from one ToolsDB account to
//! another.
//!
//! ToolsDB grants are per user, so a single connection cannot read the old
//! database and write the new one. This tool opens one pool for each account
//! and copies `query` in id order, preserving ids and adding the new
//! `query_hash` and compressed `query_data` columns on the way.
//!
//! Run it while the old database is still serving. It starts after the
//! largest id already in the new table, so a rerun copies only the new rows.

use anyhow::{Context, Result, anyhow};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use wikimisc::mysql_async::prelude::Queryable;
use wikimisc::mysql_async::{Params, Value as MyValue};
use wikimisc::retry::RetryPolicy;
use wikimisc::toolforge::pool::ToolsDbPool;

const DEFAULT_BATCH_SIZE: usize = 250;
const RETRIES: u32 = 5;
const INITIAL_BACKOFF: Duration = Duration::from_secs(2);

/// `(id, querystring, created)` from the old table. `querystring` is nullable
/// in the old schema; it is copied as an empty string.
type QueryRow = (u64, Option<Vec<u8>>, Option<String>);

struct Args {
    old_cnf: PathBuf,
    old_schema: String,
    new_cnf: PathBuf,
    new_schema: String,
    batch_size: usize,
    create: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args()?;
    let old_pool = ToolsDbPool::builder()
        .my_cnf_path(&args.old_cnf)
        .build()
        .with_context(|| {
            format!(
                "cannot read database credentials from {}",
                args.old_cnf.display()
            )
        })?;
    let new_pool = ToolsDbPool::builder()
        .my_cnf_path(&args.new_cnf)
        .build()
        .with_context(|| {
            format!(
                "cannot read database credentials from {}",
                args.new_cnf.display()
            )
        })?;

    if args.create {
        new_pool
            .create_database(&args.new_schema)
            .await
            .with_context(|| {
                format!(
                    "cannot create database {} (can this host reach ToolsDB? locally, {} \
                     needs local=true and a [tunnels] toolsdb entry)",
                    args.new_schema,
                    args.new_cnf.display()
                )
            })?;
        let mut conn = new_pool.connect(&args.new_schema).await?;
        conn.query_drop(include_str!("../../docs/query-schema.sql"))
            .await
            .with_context(|| format!("cannot create {}.query", args.new_schema))?;
        eprintln!("ensured {}.query exists", args.new_schema);
    }

    let mut last = current_max(&new_pool, &args.new_schema).await?;
    eprintln!("resuming after id {last} from {}", args.old_schema);

    let started = Instant::now();
    let mut copied = 0u64;
    let mut last_report = Instant::now();
    loop {
        let rows = retry("read batch", || {
            read_batch(&old_pool, &args.old_schema, last, args.batch_size)
        })
        .await?;
        if rows.is_empty() {
            break;
        }

        let next_last = rows.last().map_or(last, |row| row.0);
        let nulls = rows.iter().filter(|(_, query, _)| query.is_none()).count();
        if nulls > 0 {
            eprintln!("warning: {nulls} row(s) with a NULL querystring copied as empty");
        }

        retry("write batch", || {
            write_batch(&new_pool, &args.new_schema, &rows)
        })
        .await?;

        copied += rows.len() as u64;
        last = next_last;
        if last_report.elapsed() >= Duration::from_secs(5) {
            let rate = copied as f64 / started.elapsed().as_secs_f64();
            eprintln!("{copied} rows, id {last} ({rate:.0} rows/s)");
            last_report = Instant::now();
        }
    }

    let elapsed = started.elapsed();
    if copied == 0 {
        eprintln!("up to date at id {last}");
    } else {
        let rate = copied as f64 / elapsed.as_secs_f64();
        eprintln!(
            "done: {copied} rows up to id {last} in {:.0?} ({rate:.0} rows/s)",
            elapsed
        );
    }
    Ok(())
}

/// Retries `op` a few times with an exponential backoff. The operation opens
/// its own connection, so a broken connection is replaced on the next try.
async fn retry<T, F, Fut>(what: &str, op: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    RetryPolicy::new(RETRIES)
        .with_initial_backoff(INITIAL_BACKOFF)
        .on_retry(|retry| {
            eprintln!(
                "{} failed (retry {} in {:?}): {}",
                retry.endpoint, retry.retry, retry.wait, retry.error
            );
        })
        .run_if(what, |_| true, op)
        .await
}

async fn current_max(pool: &ToolsDbPool, schema: &str) -> Result<u64> {
    let mut conn = pool.connect(schema).await?;
    let max: Option<u64> = conn
        .query_first("SELECT COALESCE(MAX(id),0) FROM `query`")
        .await?;
    Ok(max.unwrap_or(0))
}

async fn read_batch(
    pool: &ToolsDbPool,
    schema: &str,
    after: u64,
    limit: usize,
) -> Result<Vec<QueryRow>> {
    let mut conn = pool.connect(schema).await?;
    let rows = conn
        .exec(
            "SELECT id,querystring,created FROM `query` WHERE id>? ORDER BY id LIMIT ?",
            (after, limit as u64),
        )
        .await?;
    Ok(rows)
}

/// Inserts one multi-row statement. The hash is computed here so the query
/// string crosses the wire once; `COMPRESS()` runs on the destination server.
async fn write_batch(pool: &ToolsDbPool, schema: &str, rows: &[QueryRow]) -> Result<()> {
    let mut sql = String::from("INSERT INTO `query` (id,query_hash,query_data,created) VALUES ");
    sql.reserve(rows.len() * 28);
    let mut params = Vec::with_capacity(rows.len() * 4);
    for (index, (id, query, created)) in rows.iter().enumerate() {
        if index > 0 {
            sql.push(',');
        }
        sql.push_str("(?,?,COMPRESS(?),?)");
        let query = query.clone().unwrap_or_default();
        params.push(MyValue::UInt(*id));
        params.push(MyValue::Bytes(
            petscan_rs::database_manager::query_hash_bytes(&query),
        ));
        params.push(MyValue::Bytes(query));
        params.push(match created {
            Some(created) => MyValue::Bytes(created.clone().into()),
            None => MyValue::NULL,
        });
    }

    let mut conn = pool.connect(schema).await?;
    conn.exec_drop(sql, Params::Positional(params)).await?;
    Ok(())
}

fn parse_args() -> Result<Args> {
    let mut old_cnf = None;
    let mut old_schema = None;
    let mut new_cnf = None;
    let mut new_schema = None;
    let mut batch_size = DEFAULT_BATCH_SIZE;
    let mut create = false;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--old-cnf" => old_cnf = Some(PathBuf::from(next_value(&mut args, "--old-cnf")?)),
            "--old-schema" => old_schema = Some(next_value(&mut args, "--old-schema")?),
            "--new-cnf" => new_cnf = Some(PathBuf::from(next_value(&mut args, "--new-cnf")?)),
            "--new-schema" => new_schema = Some(next_value(&mut args, "--new-schema")?),
            "--batch-size" => {
                batch_size = next_value(&mut args, "--batch-size")?
                    .parse()
                    .context("--batch-size must be a positive integer")?;
                if batch_size == 0 {
                    return Err(anyhow!("--batch-size must be positive"));
                }
            }
            "--create" => create = true,
            "-h" | "--help" => {
                println!("{}", usage());
                std::process::exit(0);
            }
            other => return Err(anyhow!("unknown argument '{other}'\n\n{}", usage())),
        }
    }

    Ok(Args {
        old_cnf: old_cnf.context("--old-cnf is required")?,
        old_schema: old_schema.context("--old-schema is required")?,
        new_cnf: new_cnf.context("--new-cnf is required")?,
        new_schema: new_schema.context("--new-schema is required")?,
        batch_size,
        create,
    })
}

fn next_value(args: &mut impl Iterator<Item = String>, name: &str) -> Result<String> {
    args.next().ok_or_else(|| anyhow!("{name} needs a value"))
}

fn usage() -> &'static str {
    "Usage: migrate_query_db --old-cnf FILE --old-schema NAME \
     --new-cnf FILE --new-schema NAME [--batch-size N] [--create]\n\
     \n\
     Copies <old-schema>.query to <new-schema>.query, preserving ids and \
     adding query_hash and compressed query_data. The copy is resumable: it \
     starts after the largest id already in the new table. Run it again after \
     stopping the writers to copy the final delta.\n\
     \n\
     --create  create the new database and its `query` table if missing\n\
     \n\
     Both cnf files are read by the `toolforge` crate. Outside Wikimedia's \
     network, add `local=true` under [client] and `toolsdb = 3308` under \
     [tunnels] to each, and keep that SSH tunnel open."
}
