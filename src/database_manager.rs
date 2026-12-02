use crate::config::Config;
use anyhow::{Context, Result, anyhow};
use chrono::prelude::*;
use std::sync::Arc;
use tokio::sync::OnceCell;
use tracing::{instrument, trace};
use wikimisc::mysql_async;
use wikimisc::mysql_async as my;
use wikimisc::mysql_async::Value as MyValue;
use wikimisc::mysql_async::from_row;
use wikimisc::mysql_async::prelude::Queryable;
use wikimisc::retry::{Retry, RetryPolicy};
use wikimisc::toolforge::db::{Cluster, ExtensionDb, normalize_dbname};
use wikimisc::toolforge::pool::{CustomPool, ToolsDbPool, WikiPool};

/// Where `toolforge` looks for database credentials, for error messages.
const CREDENTIALS_HINT: &str = "credentials are read from the config's db_credentials_file, \
    else from replica.my.cnf in $TOOL_DATA_DIR or the home directory";

/// Retry policy for `max_user_connections` rejections. Wikimedia replicas
/// enforce a per-user limit (typically 10 concurrent connections); a brief
/// backoff lets other in-flight requests release their connection.
const MAX_RETRY_ATTEMPTS: u32 = 10;
const BASE_DELAY_MS: u64 = 100;
const MAX_DELAY_MS: u64 = 5000;

/// Hard upper bound on leasing a pooled connection, including waiting for a
/// free one. Wikimedia replicas should always answer the TCP+auth handshake
/// within a few seconds; anything longer means the replica is unreachable and
/// we should fail fast rather than pin a worker.
const DB_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// TCP keepalive interval. Surfaces an OS-level error on dead sockets so a
/// dropped connection cannot leave an `exec_*` call blocked forever.
/// (True per-query read timeouts need `tokio::time::timeout` at each call
/// site and belong with the request-level wall-clock budget — see P1 #7.)
const TCP_KEEPALIVE: std::time::Duration = std::time::Duration::from_secs(30);

/// Maximum live connections in the tool database pool. The replica pools
/// keep `toolforge`'s default of 10 per section, the replicas' per-user limit.
const TOOL_DB_POOL_MAX: usize = 5;

/// Statement timeout for the single live database used by an embedded
/// deployment.
const SINGLE_QUERY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// The replica database a query runs on: a wiki's core database, or one of
/// the extension databases holding tables split off from it.
///
/// Which tables live where, and which wikis have which extension database,
/// is `toolforge`'s [`ExtensionDb`]'s business; this only names the clusters
/// PetScan routes queries to, so they can group clauses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum DbCluster {
    /// The wiki's core database, holding every table not split off elsewhere.
    #[default]
    Core,
    /// The Commons links tables, split off in September 2026.
    Links,
    /// The Wikidata term store, i.e. the `wbt_*` tables (the legacy `x3`).
    TermStore,
}

impl DbCluster {
    const fn extension(self) -> Option<ExtensionDb> {
        match self {
            Self::Core => None,
            Self::Links => Some(ExtensionDb::Links),
            Self::TermStore => Some(ExtensionDb::TermStore),
        }
    }

    fn from_extension(extension: Option<ExtensionDb>) -> Result<Self> {
        match extension {
            None => Ok(Self::Core),
            Some(ExtensionDb::Links) => Ok(Self::Links),
            Some(ExtensionDb::TermStore) => Ok(Self::TermStore),
            Some(other) => Err(anyhow!("Unsupported extension database '{other}'")),
        }
    }

    /// Which replica service group serves this cluster.
    ///
    /// Everything uses `web`, whose short query timeout suits a user waiting
    /// for a result. The Wikidata term store is the exception: PetScan has
    /// always read it from the `analytics` host, whose longer timeout the
    /// label queries need.
    const fn server_group(self) -> Cluster {
        match self {
            Self::TermStore => Cluster::Analytics,
            _ => Cluster::Web,
        }
    }

    /// A table only this cluster's extension database has (none for
    /// [`Self::Core`]). `toolforge` picks the database to connect to by the
    /// tables a query reads, so this is how to ask it for this cluster.
    const fn routing_tables(self) -> &'static [&'static str] {
        match self {
            Self::Core => &[],
            Self::Links => &["linktarget"],
            Self::TermStore => &["wbt_text"],
        }
    }
}

// ---------------------------------------------------------------------------
// DatabaseManager – owns all database-related state and logic
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct DatabaseManager {
    /// Typed application config (feature flags, the tool database's schema).
    config: Config,
    /// Replica pools for the `web` and `analytics` service groups, created on
    /// first use. Each shares one pool per section among all its wikis.
    web_pool: Arc<OnceCell<WikiPool>>,
    analytics_pool: Arc<OnceCell<WikiPool>>,
    /// Pool for the tool DB (PSID + query log), created on first use.
    tool_db_pool: Arc<OnceCell<ToolsDbPool>>,
    /// The single live wiki and tool database of an embedded deployment.
    single: Option<SinglePools>,
}

/// Pools for a single live MediaWiki database.
#[derive(Debug, Clone)]
struct SinglePools {
    wiki: CustomPool,
    tool: CustomPool,
}

impl SinglePools {
    fn new(single: &crate::config::SingleWiki, tool_schema: &str) -> Result<Self> {
        let build = |database: &str| {
            CustomPool::builder(
                single.host.clone(),
                single.user.clone(),
                single.password.clone(),
            )
            .port(single.port)
            .database(database.to_string())
            .pool_max(TOOL_DB_POOL_MAX)
            .connect_timeout(DB_CONNECT_TIMEOUT)
            .max_statement_time(SINGLE_QUERY_TIMEOUT)
            .build()
            .with_context(|| format!("Cannot set up the database pool for {database}"))
        };
        Ok(Self {
            wiki: build(&single.database)?,
            tool: build(tool_schema)?,
        })
    }
}

impl DatabaseManager {
    /// Initialise from the application config.
    ///
    /// Database servers and credentials are found by the `toolforge` crate:
    /// from the `TOOL_REPLICA_*` / `TOOL_TOOLSDB_*` environment variables, or
    /// `replica.my.cnf` in `$TOOL_DATA_DIR` or the home directory. For local
    /// development, `local='true'` and a `[tunnels]` section in that file
    /// route each server through its SSH tunnel. The config's
    /// `db_credentials_file` overrides all of these.
    /// A config error (for example a bad single-wiki setting) is returned, so
    /// the tool can report it instead of falling back to the replicas.
    pub fn new_from_config(config: &Config) -> Result<Self> {
        let single = match &config.single_wiki {
            Some(single) => {
                let tool_schema = if config.schema.is_empty() {
                    format!("{}__petscan", single.database)
                } else {
                    config.schema.clone()
                };
                Some(SinglePools::new(single, &tool_schema)?)
            }
            None => None,
        };
        Ok(Self {
            config: config.clone(),
            single,
            ..Default::default()
        })
    }

    // ------------------------------------------------------------------
    // Test / minimal constructor
    // ------------------------------------------------------------------

    /// Create a [`DatabaseManager`] seeded with only a config value.
    /// Intended for unit tests that exercise config-derived logic without
    /// needing a real database connection.
    #[cfg(test)]
    pub(crate) fn with_config(config: Config) -> Self {
        Self::new_from_config(&config).expect("test config must be valid")
    }

    // ------------------------------------------------------------------
    // Config-based feature flags
    // ------------------------------------------------------------------

    pub const fn using_file_table(&self) -> bool {
        self.config.use_file_table
    }

    pub fn get_restart_code(&self) -> Option<&str> {
        self.config.restart_code()
    }

    // ------------------------------------------------------------------
    // Wiki name and cluster resolution (credential-free helpers)
    // ------------------------------------------------------------------

    /// Whether `wiki` has this cluster at all. Every wiki has a
    /// [`DbCluster::Core`]; an extension database exists only for the wikis
    /// whose tables were actually split off.
    pub fn wiki_has_cluster(&self, wiki: &str, cluster: DbCluster) -> bool {
        if self.single.is_some() {
            return true;
        }
        let wiki = normalize_dbname(wiki);
        cluster
            .extension()
            .is_none_or(|extension| extension.exists_for(&wiki))
    }

    /// The cluster actually used for `wiki`: the requested one where the wiki
    /// has it, [`DbCluster::Core`] otherwise, where those tables still live.
    /// So a caller may always ask for [`DbCluster::Links`] when reading
    /// `pagelinks`, whatever the wiki.
    fn effective_cluster(&self, wiki: &str, cluster: DbCluster) -> DbCluster {
        if self.wiki_has_cluster(wiki, cluster) {
            cluster
        } else {
            DbCluster::Core
        }
    }

    /// Whether a query on `cluster` can read every one of `tables` for `wiki`.
    ///
    /// Unlike [`Self::cluster_for_tables`] this answers about a cluster the
    /// caller has already picked, which is what routing a query's individual
    /// clauses needs: `page` is on the Commons links cluster as well as its
    /// core one, so a clause reading only `page` fits either.
    pub fn cluster_hosts_tables(&self, wiki: &str, cluster: DbCluster, tables: &[&str]) -> bool {
        if self.single.is_some() {
            return true;
        }
        let wiki = normalize_dbname(wiki);
        match self.effective_cluster(&wiki, cluster).extension() {
            Some(extension) => tables.iter().all(|table| extension.has_table(table)),
            // The core database has every table not split off elsewhere.
            None => ExtensionDb::for_tables(&wiki, tables).is_ok_and(|e| e.is_none()),
        }
    }

    /// The single cluster able to serve a query reading all of `tables`.
    ///
    /// Errors when they are split across clusters — on Commons since the
    /// September 2026 links-table split — which no one connection can join;
    /// such a query has to be run in parts and combined in code.
    pub fn cluster_for_tables(&self, wiki: &str, tables: &[&str]) -> Result<DbCluster> {
        if self.single.is_some() {
            // Everything is in the same database.
            return Ok(DbCluster::Core);
        }
        let wiki = normalize_dbname(wiki);
        DbCluster::from_extension(ExtensionDb::for_tables(&wiki, tables)?)
    }

    // ------------------------------------------------------------------
    // Connection helpers
    // ------------------------------------------------------------------

    /// The replica pool for a service group, created on first use.
    async fn replica_pool(&self, group: Cluster) -> Result<&WikiPool> {
        let cell = match group {
            Cluster::Analytics => &self.analytics_pool,
            _ => &self.web_pool,
        };
        cell.get_or_try_init(|| async {
            let mut builder = WikiPool::builder(group)
                .connect_timeout(DB_CONNECT_TIMEOUT)
                .tcp_keepalive(TCP_KEEPALIVE);
            if let Some(path) = &self.config.db_credentials_file {
                builder = builder.my_cnf_path(path);
            }
            builder
                .build()
                .with_context(|| format!("Cannot set up the replica pool; {CREDENTIALS_HINT}"))
        })
        .await
    }

    async fn set_group_concat_max_len(&self, wiki: &str, conn: &mut my::Conn) -> Result<()> {
        if wiki == "commonswiki" {
            conn.exec_drop("SET SESSION group_concat_max_len = 1000000000", ())
                .await?;
        }
        Ok(())
    }

    /// Connects to a wiki's core cluster. `"x3"` is a legacy alias for the
    /// Wikidata term store.
    pub async fn get_wiki_db_connection(&self, wiki: &str) -> Result<my::Conn> {
        let (wiki, cluster) = match wiki {
            "x3" => ("wikidatawiki", DbCluster::TermStore),
            other => (other, DbCluster::Core),
        };
        self.get_wiki_db_connection_for_cluster(wiki, cluster).await
    }

    /// Connects to the cluster able to serve a query reading all of `tables`.
    ///
    /// Errors when they span clusters; see [`Self::cluster_for_tables`].
    pub async fn get_wiki_db_connection_for_tables(
        &self,
        wiki: &str,
        tables: &[&str],
    ) -> Result<my::Conn> {
        let cluster = self.cluster_for_tables(wiki, tables)?;
        self.get_wiki_db_connection_for_cluster(wiki, cluster).await
    }

    /// Connects to one cluster of a wiki, falling back to
    /// [`DbCluster::Core`] for wikis that do not have it.
    #[instrument(skip(self), err)]
    pub async fn get_wiki_db_connection_for_cluster(
        &self,
        wiki: &str,
        cluster: DbCluster,
    ) -> Result<my::Conn> {
        if let Some(single) = &self.single {
            let mut conn = single
                .wiki
                .connect()
                .await
                .context("Cannot connect to the wiki database")?;
            conn.exec_drop("SET SESSION group_concat_max_len = 1000000000", ())
                .await?;
            return Ok(conn);
        }
        let wiki = normalize_dbname(wiki);
        let wiki = wiki.as_str();
        let cluster = self.effective_cluster(wiki, cluster);
        let pool = self.replica_pool(cluster.server_group()).await?;
        trace!(wiki, ?cluster, "leasing connection from pool");
        // `toolforge` validates `wiki` against `meta_p` before using it.
        let wiki_name = wiki.to_string();
        let policy = RetryPolicy::<anyhow::Error>::new(MAX_RETRY_ATTEMPTS)
            .with_initial_backoff(std::time::Duration::from_millis(BASE_DELAY_MS))
            .with_max_wait(std::time::Duration::from_millis(MAX_DELAY_MS))
            .with_jitter()
            .on_retry(move |retry: &Retry<'_, anyhow::Error>| {
                tracing::warn!(
                    wiki = %wiki_name,
                    attempt = retry.retry,
                    max_attempts = MAX_RETRY_ATTEMPTS,
                    delay_ms = retry.wait.as_millis(),
                    "max_user_connections hit; backing off"
                );
            });
        let mut conn = policy
            .run_if(
                wiki,
                |error| error.to_string().contains("max_user_connections"),
                || async {
                    pool.connect_for_tables(wiki, cluster.routing_tables())
                        .await
                        .map_err(|e| anyhow!("Cannot connect to {wiki} ({cluster:?}): {e}"))
                },
            )
            .await?;
        self.set_group_concat_max_len(wiki, &mut conn).await?;
        Ok(conn)
    }

    /// Connects to the Wikidata term-store cluster (`x3`).
    pub async fn get_x3_db_connection(&self) -> Result<my::Conn> {
        self.get_wiki_db_connection_for_cluster("wikidatawiki", DbCluster::TermStore)
            .await
    }

    /// Opens a connection to the tool database (`config.schema`) on
    /// `ToolsDB`, as found by `toolforge` (see [`Self::new_from_config`]);
    /// locally, through its `toolsdb` tunnel.
    pub async fn get_tool_db_connection(&self) -> Result<my::Conn> {
        if let Some(single) = &self.single {
            return single
                .tool
                .connect()
                .await
                .context("Cannot connect to the tool database");
        }
        let schema = &self.config.schema;
        if schema.is_empty() {
            return Err(anyhow!("No schema key in config file"));
        }
        let pool = self
            .tool_db_pool
            .get_or_try_init(|| async {
                let mut builder = ToolsDbPool::builder()
                    .pool_max(TOOL_DB_POOL_MAX)
                    .connect_timeout(DB_CONNECT_TIMEOUT)
                    .tcp_keepalive(TCP_KEEPALIVE);
                if let Some(path) = &self.config.db_credentials_file {
                    builder = builder.my_cnf_path(path);
                }
                builder.build().with_context(|| {
                    format!("Cannot set up the tool database pool; {CREDENTIALS_HINT}")
                })
            })
            .await?;
        pool.connect(schema)
            .await
            .map_err(|e| anyhow!("Cannot connect to the tool database: {e}"))
    }

    // ------------------------------------------------------------------
    // Tool-DB query helpers (PSID storage)
    // ------------------------------------------------------------------

    pub async fn get_query_from_psid(&self, psid: &str) -> Result<String> {
        let psid: u64 = psid
            .trim()
            .parse()
            .map_err(|_| anyhow!("Invalid PSID '{psid}': expected a number"))?;
        let mut conn = self.get_tool_db_connection().await?;

        let rows = conn
            .exec_iter(
                "SELECT COALESCE(UNCOMPRESS(query_data),query_data) FROM `query` WHERE id=?",
                mysql_async::Params::Positional(vec![MyValue::UInt(psid)]),
            )
            .await
            .map_err(|e| anyhow!(e))?
            .map_and_drop(from_row::<Option<Vec<u8>>>)
            .await
            .map_err(|e| anyhow!(e))?;

        match rows.first() {
            Some(Some(ret)) => Ok(String::from_utf8_lossy(ret).into_owned()),
            Some(None) => Err(anyhow!("PSID {psid} has no query data")),
            None => Err(anyhow!("No such PSID in the database")),
        }
    }

    /// The lookup key for a query string. MD5 is used only as a compact
    /// index key; a collision is resolved by comparing the full string.
    fn query_hash(query_string: &str) -> Vec<u8> {
        query_hash_bytes(query_string.as_bytes())
    }

    #[instrument(skip_all, ret)]
    pub async fn get_or_create_psid_for_query(&self, query_string: &str) -> Result<u64> {
        let query_hash = Self::query_hash(query_string);
        let mut conn = self.get_tool_db_connection().await?;

        // Find the oldest PSID for this exact query. The hash index narrows
        // the candidates; the full-string check rules out hash collisions.
        let mut result = conn
            .exec_iter(
                "SELECT id,COALESCE(UNCOMPRESS(query_data),query_data) FROM `query` \
                 WHERE query_hash=? ORDER BY id ASC",
                mysql_async::Params::Positional(vec![MyValue::Bytes(query_hash.clone())]),
            )
            .await
            .map_err(|e| anyhow!(e))?;
        while let Some(row) = result.next().await.map_err(|e| anyhow!(e))? {
            let (id, data): (u64, Option<Vec<u8>>) = from_row(row);
            if data.as_deref() == Some(query_string.as_bytes()) {
                return Ok(id);
            }
        }
        drop(result);

        // Create a new entry. Two concurrent identical queries can both get
        // here; the resulting duplicate PSIDs are harmless and both resolve.
        let now = query_timestamp();
        conn.exec_drop(
            "INSERT INTO `query` (query_hash,query_data,created) VALUES (?,COMPRESS(?),?)",
            mysql_async::Params::Positional(vec![
                MyValue::Bytes(query_hash),
                MyValue::Bytes(query_string.as_bytes().to_vec()),
                MyValue::Bytes(now.into()),
            ]),
        )
        .await
        .map_err(|e| anyhow!(e))?;
        conn.last_insert_id()
            .ok_or_else(|| anyhow!("get_or_create_psid_for_query: Could not insert new PSID"))
    }
}

/// The lookup key stored in `query.query_hash`, for the migration tool and
/// for callers that have the query as bytes. MD5 is not a security choice; a
/// collision is resolved by comparing the full string.
pub fn query_hash_bytes(query: &[u8]) -> Vec<u8> {
    md5::compute(query).0.to_vec()
}

/// The current UTC time as stored in `query.created`; the format sorts as
/// text, so such values compare correctly in SQL.
pub fn query_timestamp() -> String {
    Utc::now().format("%Y-%m-%d %H:%M:%S").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_extension_round_trips() {
        for cluster in [DbCluster::Core, DbCluster::Links, DbCluster::TermStore] {
            assert_eq!(
                DbCluster::from_extension(cluster.extension()).unwrap(),
                cluster
            );
        }
    }

    #[test]
    fn routing_tables_select_their_cluster() {
        for (wiki, cluster) in [
            ("enwiki", DbCluster::Core),
            ("commonswiki", DbCluster::Links),
            ("wikidatawiki", DbCluster::TermStore),
        ] {
            assert_eq!(
                ExtensionDb::for_tables(wiki, cluster.routing_tables()).unwrap(),
                cluster.extension()
            );
        }
    }

    #[test]
    fn cluster_hosts_tables_per_cluster() {
        let dbm = DatabaseManager::default();
        let hosts =
            |wiki, cluster, tables: &[&str]| dbm.cluster_hosts_tables(wiki, cluster, tables);
        // `page` is on both Commons clusters, `revision` only on the core one,
        // the links tables only on the links one.
        assert!(hosts("commonswiki", DbCluster::Core, &["page", "revision"]));
        assert!(!hosts("commonswiki", DbCluster::Core, &["pagelinks"]));
        assert!(hosts("commonswiki", DbCluster::Links, &[]));
        assert!(hosts("commonswiki", DbCluster::Links, &["page"]));
        assert!(hosts(
            "commonswiki",
            DbCluster::Links,
            &["categorylinks", "linktarget"]
        ));
        assert!(!hosts("commonswiki", DbCluster::Links, &["revision"]));
        // Elsewhere the core cluster has everything.
        assert!(hosts("enwiki", DbCluster::Core, &["pagelinks", "revision"]));
        assert!(hosts(
            "enwiki",
            DbCluster::Links,
            &["pagelinks", "revision"]
        ));
        // The term store has the `wbt_*` tables and nothing else.
        assert!(hosts(
            "wikidatawiki",
            DbCluster::TermStore,
            &["wbt_item_terms"]
        ));
        assert!(!hosts("wikidatawiki", DbCluster::TermStore, &["page"]));
        assert!(!hosts("wikidatawiki", DbCluster::Core, &["wbt_item_terms"]));
    }

    #[test]
    fn wiki_has_cluster_follows_extension_databases() {
        let dbm = DatabaseManager::default();
        assert!(dbm.wiki_has_cluster("enwiki", DbCluster::Core));
        assert!(dbm.wiki_has_cluster("commonswiki", DbCluster::Links));
        assert!(!dbm.wiki_has_cluster("enwiki", DbCluster::Links));
        assert!(dbm.wiki_has_cluster("wikidatawiki", DbCluster::TermStore));
        assert!(!dbm.wiki_has_cluster("commonswiki", DbCluster::TermStore));
    }

    #[test]
    fn query_hash_is_md5_of_the_query_string() {
        assert_eq!(
            DatabaseManager::query_hash("foo"),
            vec![
                0xac, 0xbd, 0x18, 0xdb, 0x4c, 0xc2, 0xf8, 0x5c, 0xed, 0xef, 0x65, 0x4f, 0xcc, 0xc4,
                0xa4, 0xd8,
            ]
        );
    }

    #[tokio::test]
    async fn get_query_from_psid_rejects_non_numeric_psid() {
        let err = DatabaseManager::default()
            .get_query_from_psid("abc")
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Invalid PSID 'abc'"), "{err}");
    }

    #[tokio::test]
    async fn get_tool_db_connection_requires_a_schema() {
        let err = DatabaseManager::default()
            .get_tool_db_connection()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("No schema key"), "{err}");
    }
    #[test]
    fn single_mode_builds_its_pools_without_connecting() {
        let config: Config = serde_json::from_str(
            r#"{"schema":"my_wiki__petscan","single_wiki":{"host":"127.0.0.1","user":"u","password":"p","database":"my_wiki","server":"http://localhost","api":"http://localhost/api.php"}}"#,
        )
        .unwrap();
        let manager = DatabaseManager::new_from_config(&config).unwrap();
        assert!(manager.single.is_some());
        assert_eq!(
            manager.cluster_for_tables("my_wiki", &["page"]).unwrap(),
            DbCluster::Core
        );
        assert!(manager.wiki_has_cluster("my_wiki", DbCluster::TermStore));
    }
}
