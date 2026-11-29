use crate::app_state::AppState;
use crate::database_manager::DbCluster;
use crate::datasource::SQLtuple;
use crate::pagelist_entry::{LinkCount, PageListEntry, PageListSort, sort_or_shuffle};
use crate::platform::{MAX_CONCURRENT_DB_BATCHES, PAGE_BATCH_SIZE, Platform};
use crate::query_context::QueryContext;
use anyhow::{Result, anyhow};
use futures::stream::{StreamExt, iter};
use rayon::prelude::*;
use regex::Regex;
use std::collections::{HashMap, HashSet};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};
use wikimisc::mediawiki::api::{Api, NamespaceID};
use wikimisc::mediawiki::title::Title;
use wikimisc::mysql_async as my;
use wikimisc::mysql_async::Value as MyValue;
use wikimisc::mysql_async::prelude::Queryable;

/// Acquire a read lock, transparently recovering from a poisoned lock.
///
/// The original code in this module called `.read().unwrap()` (and the
/// matching `.write().unwrap()`) at ~33 sites with the rationale "die
/// immediately on `PoisonError`". Now that a panic fails only its own request
/// (see `CatchPanicLayer` in `webserver.rs`), that would turn one panic into
/// a second one for whoever touches the poisoned lock next. The audit
/// (P1 #10) flagged this.
///
/// The locks here only protect a `HashSet<PageListEntry>` (owned data,
/// no internal pointers) and a couple of `Option<String>`/`bool` cells.
/// A previous holder that panicked mid-mutation can leave the contents
/// in an unusual state, but never in an unsafe one. We trade "crash on
/// poison" for "continue with whatever data is there", which is the
/// right call for a long-running multi-tenant service.
fn read_lock<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|p| p.into_inner())
}

fn write_lock<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(|p| p.into_inner())
}

/// Sitelink counts by item title (`Q…`/`P…`), for carrying them across a
/// Wikidata → target-wiki conversion.
fn sitelink_counts_by_title(entries: &HashSet<PageListEntry>) -> HashMap<String, LinkCount> {
    entries
        .iter()
        .filter_map(|entry| {
            entry
                .sitelink_count()
                .map(|count| (entry.title().pretty().to_string(), count))
        })
        .collect()
}

/// Distinguishes Wikidata item entities (Q-prefixed, namespace 0) from
/// property entities (P-prefixed, namespace 120). The two flavours map to
/// different `wbt_*` term-store tables and column names; keeping the
/// per-variant lookup colocated makes `add_wikidata_labels_for_namespace`
/// total over its inputs (no more `_ => return None` filter arms).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WikidataEntityType {
    Item,
    Property,
}

impl WikidataEntityType {
    pub const fn prefix(self) -> &'static str {
        match self {
            Self::Item => "Q",
            Self::Property => "P",
        }
    }
    pub const fn terms_table(self) -> &'static str {
        match self {
            Self::Item => "wbt_item_terms",
            Self::Property => "wbt_property_terms",
        }
    }
    pub const fn id_field(self) -> &'static str {
        match self {
            Self::Item => "wbit_item_id",
            Self::Property => "wbpt_property_id",
        }
    }
    pub const fn term_in_lang_field(self) -> &'static str {
        match self {
            Self::Item => "wbit_term_in_lang_id",
            Self::Property => "wbpt_term_in_lang_id",
        }
    }
}

/// The error for a query that would load more than `limit` pages; `what`
/// completes "Too many results: …", e.g. "this query yields".
pub fn too_many_results(what: &str, limit: usize) -> anyhow::Error {
    anyhow!(
        "Too many results: {what} more than {limit} pages, the most PetScan handles in one query. \
         Please narrow it down, e.g. with less category depth, more filters, or a more specific SPARQL query."
    )
}

#[derive(Debug)]
pub struct PageList {
    wiki: RwLock<Option<String>>,
    entries: RwLock<HashSet<PageListEntry>>,
    has_sitelink_counts: RwLock<bool>,
}

impl Clone for PageList {
    /// Deep copy, used by the intersection planner to convert a seed to
    /// another wiki without risking the original on a conversion error.
    fn clone(&self) -> Self {
        Self {
            wiki: RwLock::new(self.wiki()),
            entries: RwLock::new(self.as_vec().into_iter().collect()),
            has_sitelink_counts: RwLock::new(self.has_sitelink_counts()),
        }
    }
}

impl PageList {
    pub fn new_from_wiki(wiki: &str) -> Self {
        Self {
            wiki: RwLock::new(Some(wiki.to_string())),
            entries: RwLock::new(HashSet::new()),
            has_sitelink_counts: RwLock::new(false),
        }
    }

    pub fn new_from_wiki_with_capacity(wiki: &str, capacity: usize) -> Self {
        Self {
            wiki: RwLock::new(Some(wiki.to_string())),
            entries: RwLock::new(HashSet::with_capacity(capacity)),
            has_sitelink_counts: RwLock::new(false),
        }
    }

    pub fn set_from(&self, other: Self) {
        *write_lock(&self.wiki) = read_lock(&other.wiki).clone();
        *write_lock(&self.entries) = other.take_entries();
        self.set_has_sitelink_counts(other.has_sitelink_counts());
    }

    pub fn set_has_sitelink_counts(&self, new_state: bool) {
        *write_lock(&self.has_sitelink_counts) = new_state;
    }

    pub fn has_sitelink_counts(&self) -> bool {
        *read_lock(&self.has_sitelink_counts)
    }

    pub fn set_entries(&self, entries: HashSet<PageListEntry>) {
        *write_lock(&self.entries) = entries;
    }

    /// Moves the entries out, leaving this list empty. Lets callers that own
    /// another list take its set instead of cloning it. Also used by
    /// [`crate::key_set::KeySet`] to convert a list without a second copy.
    pub(crate) fn take_entries(&self) -> HashSet<PageListEntry> {
        std::mem::take(&mut *write_lock(&self.entries))
    }

    pub fn retain_entries(&self, f: &dyn Fn(&PageListEntry) -> bool) {
        write_lock(&self.entries).retain(f);
    }

    /// Keeps only entries also present in `other`, borrowing `other`'s set
    /// instead of consuming it. Used where a seed list must stay available for
    /// the final set operation.
    pub fn retain_intersection(&self, other: &PageList) {
        let other_entries = read_lock(&other.entries);
        write_lock(&self.entries).retain(|entry| other_entries.contains(entry));
    }

    /// Keeps (`keep`) or removes (`!keep`) the entries whose identity is in
    /// `keys`, which may live on disk. This is the metadata-preserving side of
    /// a large intersection/difference: only this list's entries survive, so
    /// the other operand never needs to be materialised.
    pub async fn retain_by_keys(&self, keys: crate::key_set::KeySet, keep: bool) -> Result<()> {
        let mut entries = self.take_entries();
        let entries = tokio::task::spawn_blocking(move || {
            keys.retain_entries(&mut entries, keep)?;
            Ok::<_, anyhow::Error>(entries)
        })
        .await
        .map_err(|error| anyhow!("{error}"))??;
        self.set_entries(entries);
        Ok(())
    }

    pub fn get_entry(&self, entry: &PageListEntry) -> Option<PageListEntry> {
        self.entries.read().ok()?.get(entry).cloned()
    }

    pub fn to_titles_namespaces(&self) -> Vec<(String, NamespaceID)> {
        read_lock(&self.entries)
            .par_iter()
            .map(|entry| {
                (
                    entry.title().with_underscores(),
                    entry.title().namespace_id(),
                )
            })
            .collect()
    }

    pub fn to_full_pretty_titles(&self, api: &Api) -> Vec<String> {
        read_lock(&self.entries)
            .par_iter()
            .filter_map(|entry| entry.title().full_pretty(api))
            .collect()
    }

    pub fn change_namespaces(&self, to_talk: bool) {
        let add = to_talk as i64;
        let tmp = read_lock(&self.entries)
            .par_iter()
            .map(|entry| {
                let nsid = entry.title().namespace_id();
                let new_nsid = nsid - (nsid & 1) + add; // Change "talk" bit
                if new_nsid == nsid {
                    // Same page: keep page id, size, file info, counts, …
                    return entry.clone();
                }
                // A different page: the old page's metadata no longer applies.
                PageListEntry::new(Title::new(entry.title().pretty(), new_nsid))
            })
            .collect();
        *(write_lock(&self.entries)) = tmp;
    }

    pub fn as_vec(&self) -> Vec<PageListEntry> {
        read_lock(&self.entries).iter().cloned().collect()
    }

    pub fn set_wiki(&self, wiki: Option<String>) {
        *write_lock(&self.wiki) = wiki;
    }

    pub fn wiki(&self) -> Option<String> {
        read_lock(&self.wiki).clone()
    }

    pub fn drain_into_sorted_vec(&self, sorter: PageListSort) -> Vec<PageListEntry> {
        let mut ret: Vec<PageListEntry> = write_lock(&self.entries).drain().collect();
        sort_or_shuffle(&mut ret, &sorter, self.is_wikidata());
        ret
    }

    /// Drains all entries into an unsorted `Vec`, leaving the set empty.
    /// Prefer this over `drain_into_sorted_vec` in async contexts so the
    /// sort can be offloaded to a blocking thread via `spawn_blocking`.
    pub fn drain_into_vec(&self) -> Vec<PageListEntry> {
        write_lock(&self.entries).drain().collect()
    }

    pub fn group_by_namespace(&self) -> HashMap<NamespaceID, Vec<String>> {
        let mut ret: HashMap<NamespaceID, Vec<String>> = HashMap::new();
        read_lock(&self.entries).iter().for_each(|entry| {
            ret.entry(entry.title().namespace_id())
                .or_default()
                .push(entry.title().with_underscores());
        });
        ret
    }

    pub fn is_empty(&self) -> bool {
        read_lock(&self.entries).is_empty()
    }

    pub fn len(&self) -> usize {
        read_lock(&self.entries).len()
    }

    /// Fails with [`too_many_results`] if this list holds more than `limit` pages.
    pub fn ensure_at_most(&self, limit: usize) -> Result<()> {
        if self.len() > limit {
            return Err(too_many_results("this query yields", limit));
        }
        Ok(())
    }

    pub fn add_entry(&self, entry: PageListEntry) {
        write_lock(&self.entries).replace(entry);
    }

    async fn check_before_merging(
        &self,
        pagelist: &PageList,
        platform: Option<&dyn QueryContext>,
    ) -> Result<()> {
        let self_wiki = self
            .wiki()
            .ok_or_else(|| anyhow!("PageList::check_before_merging No wiki set (self)"))?;
        let pagelist_wiki = pagelist
            .wiki()
            .ok_or_else(|| anyhow!("PageList::check_before_merging No wiki set (pagelist)"))?;
        if self_wiki != pagelist_wiki {
            let platform = platform
                .ok_or_else(|| anyhow!("PageList::check_before_merging platform in None"))?;
            Platform::profile(
                format!(
                    "PageList::check_before_merging Converting {} entries from {pagelist_wiki} to {self_wiki}",
                    pagelist.len(),
                )
                .as_str(),
                None,
            );
            pagelist.convert_to_wiki(&self_wiki, platform).await?;
        }
        Ok(())
    }

    /// Merges `pagelist`'s entries into this one, consuming them. On a title
    /// collision the entry already in `self` wins.
    pub async fn union(
        &self,
        pagelist: PageList,
        platform: Option<&dyn QueryContext>,
    ) -> Result<()> {
        self.check_before_merging(&pagelist, platform).await?;
        Platform::profile("PageList::union START UNION/1", None);
        // Take the other set instead of cloning it: for a million-entry list
        // the clone was a full extra copy at the peak of every merge.
        let other = pagelist.take_entries();
        // Fast path: if self is empty, adopt the set we already have.
        if self.is_empty() {
            self.set_entries(other);
            Platform::profile("PageList::union UNION DONE", None);
            return Ok(());
        }
        Platform::profile("PageList::union START UNION/2", None);
        let self_set = self.take_entries();
        let merged = tokio::task::spawn_blocking(move || {
            let mut result = self_set;
            result.reserve(other.len());
            result.extend(other);
            result
        })
        .await?;
        Platform::profile("PageList::union UNION DONE", None);
        self.set_entries(merged);
        Ok(())
    }

    /// Keeps only entries also present in `pagelist`, consuming it. Entries
    /// already in `self` (with their metadata) are the ones retained.
    pub async fn intersection(
        &self,
        pagelist: PageList,
        platform: Option<&dyn QueryContext>,
    ) -> Result<()> {
        self.check_before_merging(&pagelist, platform).await?;
        let other = pagelist.take_entries();
        let self_set = self.take_entries();
        let filtered = tokio::task::spawn_blocking(move || {
            self_set
                .into_iter()
                .filter(|e| other.contains(e))
                .collect::<HashSet<_>>()
        })
        .await?;
        self.set_entries(filtered);
        Ok(())
    }

    /// Removes entries present in `pagelist`, consuming it.
    pub async fn difference(
        &self,
        pagelist: PageList,
        platform: Option<&dyn QueryContext>,
    ) -> Result<()> {
        self.check_before_merging(&pagelist, platform).await?;
        let other = pagelist.take_entries();
        let self_set = self.take_entries();
        let filtered = tokio::task::spawn_blocking(move || {
            self_set
                .into_iter()
                .filter(|e| !other.contains(e))
                .collect::<HashSet<_>>()
        })
        .await?;
        self.set_entries(filtered);
        Ok(())
    }

    /// Builds SQL WHERE-clause batches for .
    /// Each chunk of  titles becomes one .
    fn sql_batches_for_ns(
        chunk_size: usize,
        nsid: NamespaceID,
        titles: &[String],
    ) -> Vec<SQLtuple> {
        titles
            .chunks(chunk_size)
            .map(|chunk| {
                let mut sql = crate::datasource::prep_quote(chunk);
                sql.0 = format!("(page_namespace={nsid} AND page_title IN({}))", sql.0);
                sql
            })
            .collect()
    }

    pub fn to_sql_batches(&self, chunk_size: usize) -> Vec<SQLtuple> {
        if self.is_empty() {
            return vec![];
        }
        self.group_by_namespace()
            .into_iter()
            .flat_map(|(nsid, titles)| Self::sql_batches_for_ns(chunk_size, nsid, &titles))
            .collect()
    }

    pub fn to_sql_batches_namespace(
        &self,
        chunk_size: usize,
        namespace_id: NamespaceID,
    ) -> Vec<SQLtuple> {
        if self.is_empty() {
            return vec![];
        }
        self.group_by_namespace()
            .into_iter()
            .filter(|(nsid, _)| *nsid == namespace_id)
            .flat_map(|(nsid, titles)| Self::sql_batches_for_ns(chunk_size, nsid, &titles))
            .collect()
    }

    pub fn clear_entries(&self) {
        write_lock(&self.entries).clear();
    }

    pub fn replace_entries(&self, other: &PageList) {
        let other_entries = read_lock(&other.entries);
        if let Ok(mut entries) = self.entries.write() {
            for entry in other_entries.iter() {
                entries.replace(entry.to_owned());
            }
        }
    }

    async fn run_batch_query(
        &self,
        state: &AppState,
        sql: SQLtuple,
        wiki: &str,
        cluster: DbCluster,
    ) -> Result<Vec<my::Row>> {
        let mut conn = state
            .get_wiki_db_connection_for_cluster(wiki, cluster)
            .await
            .map_err(|e| anyhow!(e))?;
        let rows = conn
            .exec_iter(sql.0.as_str(), my::Params::Positional(sql.1))
            .await?
            .collect_and_drop()
            .await?;
        // `conn` is leased from a `mysql_async::Pool`; dropping returns it
        // to the pool. Explicit `disconnect()` would terminate the
        // connection instead of recycling it.
        drop(conn);

        Ok(rows)
    }

    /// Runs batched queries for `process_batch_results` and `annotate_batch_results`
    pub async fn run_batch_queries(
        &self,
        state: &AppState,
        batches: Vec<SQLtuple>,
    ) -> Result<Vec<my::Row>> {
        self.run_batch_queries_with_cluster(state, batches, DbCluster::Core)
            .await
    }

    /// Runs batched queries on the cluster that can serve all of `tables`.
    ///
    /// Preferred over [`Self::run_batch_queries`] wherever a query reads
    /// tables that are not all on a wiki's core cluster: naming the tables
    /// keeps the cluster mapping in one place (`toolforge`'s `ExtensionDb`)
    /// instead of spreading it over the call sites. Fails when the tables
    /// span clusters, which no single connection can join.
    pub async fn run_batch_queries_for_tables(
        &self,
        state: &AppState,
        batches: Vec<SQLtuple>,
        tables: &[&str],
    ) -> Result<Vec<my::Row>> {
        let wiki = self
            .wiki()
            .ok_or_else(|| anyhow!("PageList::run_batch_queries_for_tables: No wiki"))?;
        let cluster = state.cluster_for_tables(&wiki, tables)?;
        self.run_batch_queries_mutex(state, batches, wiki, cluster)
            .await
    }

    /// Runs batched queries for `process_batch_results` and `annotate_batch_results`
    pub async fn run_batch_queries_with_cluster(
        &self,
        state: &AppState,
        batches: Vec<SQLtuple>,
        cluster: DbCluster,
    ) -> Result<Vec<my::Row>> {
        let wiki = self
            .wiki()
            .ok_or_else(|| anyhow!("PageList::run_batch_queries: No wiki"))?;

        self.run_batch_queries_mutex(state, batches, wiki, cluster)
            .await
    }

    /// Runs `batches` with bounded concurrency and hands each batch's rows to
    /// `on_rows` as soon as it arrives. Unlike collecting the whole result,
    /// this keeps at most [`MAX_CONCURRENT_DB_BATCHES`] row sets in memory,
    /// which matters once a list holds hundreds of thousands of entries.
    async fn for_each_batch_result<F>(
        &self,
        state: &AppState,
        batches: Vec<SQLtuple>,
        wiki: &str,
        cluster: DbCluster,
        mut on_rows: F,
    ) -> Result<()>
    where
        F: FnMut(Vec<my::Row>) -> Result<()>,
    {
        let futures: Vec<_> = batches
            .into_iter()
            .map(|sql| self.run_batch_query(state, sql, wiki, cluster))
            .collect();
        let mut stream = iter(futures).buffered(MAX_CONCURRENT_DB_BATCHES);
        while let Some(rows) = stream.next().await {
            on_rows(rows?)?;
        }
        Ok(())
    }

    /// Runs batched queries for `process_batch_results` and `annotate_batch_results`
    /// Uses Mutex.
    async fn run_batch_queries_mutex(
        &self,
        state: &AppState,
        batches: Vec<SQLtuple>,
        wiki: String,
        cluster: DbCluster,
    ) -> Result<Vec<my::Row>> {
        let mut ret = vec![];
        self.for_each_batch_result(state, batches, &wiki, cluster, |mut rows| {
            ret.append(&mut rows);
            Ok(())
        })
        .await?;
        Ok(ret)
    }

    pub fn string_from_row(row: &my::Row, col_num: usize) -> Option<String> {
        match row.get(col_num)? {
            my::Value::Bytes(uv) => String::from_utf8(uv).ok(),
            _ => None,
        }
    }

    pub fn entry_from_row(
        &self,
        row: &my::Row,
        col_title: usize,
        col_ns: usize,
    ) -> Option<PageListEntry> {
        let page_title = Self::string_from_row(row, col_title)?;
        let namespace_id = match row.get(col_ns)? {
            my::Value::Int(i) => i,
            _ => return None,
        };
        Some(PageListEntry::new(Title::new(&page_title, namespace_id)))
    }

    async fn load_missing_page_metadata(&self, platform: &dyn QueryContext) -> Result<()> {
        if read_lock(&self.entries).par_iter().any(|entry| {
            entry.page_id().is_none()
                || entry.page_bytes().is_none()
                || entry.get_page_timestamp().is_none()
        }) {
            let batches: Vec<SQLtuple> = self
                .to_sql_batches(PAGE_BATCH_SIZE)
                .par_iter_mut()
                .map(|sql_batch| {
                    sql_batch.0 =
                        "SELECT page_title,page_namespace,page_id,page_len,(SELECT rev_timestamp FROM revision WHERE rev_id=page_latest LIMIT 1) AS page_last_rev_timestamp FROM page WHERE"
                            .to_string() + &sql_batch.0;
                    sql_batch.to_owned()
                })
                .collect::<Vec<SQLtuple>>();

            let the_f = |row: my::Row, entry: &mut PageListEntry| match my::from_row_opt::<(
                Vec<u8>,
                NamespaceID,
                u32,
                u32,
                Vec<u8>,
            )>(row)
            {
                Ok((_page_title, _page_namespace, page_id, page_len, page_last_rev_timestamp)) => {
                    let page_last_rev_timestamp =
                        String::from_utf8_lossy(&page_last_rev_timestamp).into_owned();
                    entry.set_page_id(Some(page_id));
                    entry.set_page_bytes(Some(page_len));
                    entry.set_page_timestamp(Some(page_last_rev_timestamp));
                }
                Err(_e) => {}
            };
            let col_title = 0;
            let col_ns = 1;
            let wiki = self
                .wiki()
                .ok_or_else(|| anyhow!("PageList::load_missing_page_metadata: No wiki"))?;
            let state = platform.state();
            self.for_each_batch_result(&state, batches, &wiki, DbCluster::Core, |rows| {
                for row in rows {
                    let Some(entry) = self.entry_from_row(&row, col_title, col_ns) else {
                        continue;
                    };
                    let Some(mut entry) = self.get_entry(&entry) else {
                        continue;
                    };
                    the_f(row, &mut entry);
                    self.add_entry(entry);
                }
                Ok(())
            })
            .await?;
        }
        Ok(())
    }

    pub async fn load_missing_metadata(
        &self,
        wikidata_language: Option<String>,
        platform: &dyn QueryContext,
    ) -> Result<()> {
        Platform::profile("begin load_missing_metadata", None);
        Platform::profile("before load_missing_page_metadata", None);
        self.load_missing_page_metadata(platform).await?;
        Platform::profile("after load_missing_page_metadata", None);

        // All done
        if !self.is_wikidata() || wikidata_language.is_none() {
            return Ok(());
        }

        // No need to load labels for WDFIST mode
        if !platform.has_param("rxp_filter") && platform.has_param("wdf_main") {
            return Ok(());
        }

        if let Some(wikidata_language) = wikidata_language {
            self.add_wikidata_labels_for_namespace(
                0,
                WikidataEntityType::Item,
                &wikidata_language,
                platform,
            )
            .await?;
            self.add_wikidata_labels_for_namespace(
                120,
                WikidataEntityType::Property,
                &wikidata_language,
                platform,
            )
            .await?;
        }
        Platform::profile("end load_missing_metadata", None);
        Ok(())
    }

    async fn add_wikidata_labels_for_namespace(
        &self,
        namespace_id: NamespaceID,
        entity_type: WikidataEntityType,
        wikidata_language: &str,
        platform: &dyn QueryContext,
    ) -> Result<()> {
        // Wikidata is migrating labels/descriptions that are identical in all
        // languages to the `mul` language, deleting the per-language copies.
        // MediaWiki falls back to `mul`, so we fetch it as well and only use it
        // where the requested language has no term.
        let prefix = entity_type.prefix();
        let table = entity_type.terms_table();
        let field_name = entity_type.id_field();
        let term_in_lang_id = entity_type.term_in_lang_field();
        let batches: Vec<SQLtuple> = self
            .to_sql_batches_namespace(PAGE_BATCH_SIZE, namespace_id)
            .iter_mut()
            .filter_map(|sql_batch| {
                let id_params: Vec<MyValue> = sql_batch
                    .1
                    .iter()
                    .filter_map(|s2| match s2 {
                        MyValue::Bytes(b) => {
                            let s = String::from_utf8_lossy(b);
                            s.get(1..)?.parse::<u64>().ok().map(MyValue::UInt)
                        }
                        _ => None,
                    })
                    .collect();
                if id_params.is_empty() {
                    return None;
                }
                let id_placeholders = vec!["?"; id_params.len()].join(",");
                sql_batch.1 = std::iter::once(MyValue::Bytes(wikidata_language.to_owned().into()))
                    .chain(id_params)
                    .collect();
                sql_batch.0 = format!(
                    "SELECT concat('{prefix}',{field_name}) AS term_full_entity_id,
                	{namespace_id} AS dummy_namespace,
	                 wbx_text as term_text,
					 (case when wbtl_type_id = 1 then 'label'
             			when wbtl_type_id = 2 then 'description'
                		when wbtl_type_id = 3 then 'alias'
                		end) AS term_type,
					 wbxl_language as term_language
					 FROM {table}
					 INNER JOIN wbt_term_in_lang ON {term_in_lang_id} = wbtl_id
					 INNER JOIN wbt_type ON wbtl_type_id = wby_id
					 INNER JOIN wbt_text_in_lang ON wbtl_text_in_lang_id = wbxl_id
					 INNER JOIN wbt_text ON wbxl_text_id = wbx_id AND wbxl_language IN (?,'mul')
					 WHERE {field_name} IN ({id_placeholders})"
                );
                Some(sql_batch.to_owned())
            })
            .collect::<Vec<SQLtuple>>();

        let the_f = |row: my::Row, entry: &mut PageListEntry| {
            if let Ok((_page_title, _page_namespace, term_text, term_type, term_language)) =
                my::from_row_opt::<(Vec<u8>, NamespaceID, Vec<u8>, Vec<u8>, Vec<u8>)>(row)
            {
                Self::apply_wikidata_term(
                    entry,
                    &String::from_utf8_lossy(&term_text),
                    &String::from_utf8_lossy(&term_type),
                    &String::from_utf8_lossy(&term_language),
                    wikidata_language,
                );
            }
        };
        let col_title = 0;
        let col_ns = 1;
        let wiki = self
            .wiki()
            .ok_or_else(|| anyhow!("PageList::add_wikidata_labels_for_namespace: No wiki"))?;
        let state = platform.state();
        self.for_each_batch_result(&state, batches, &wiki, DbCluster::TermStore, |rows| {
            for row in rows {
                let Some(entry) = self.entry_from_row(&row, col_title, col_ns) else {
                    continue;
                };
                let Some(mut entry) = self.get_entry(&entry) else {
                    continue;
                };
                the_f(row, &mut entry);
                self.add_entry(entry);
            }
            Ok(())
        })
        .await?;
        Ok(())
    }

    /// Stores one term-store row on `entry`. The `mul` fallback row must never
    /// overwrite a term in the preferred language, and must only fill in for a
    /// term the preferred language does not have; the row order is unspecified.
    fn apply_wikidata_term(
        entry: &mut PageListEntry,
        term_text: &str,
        term_type: &str,
        term_language: &str,
        preferred_language: &str,
    ) {
        let is_preferred_language = term_language == preferred_language;
        match term_type {
            "label" if is_preferred_language || entry.get_wikidata_label().is_none() => {
                entry.set_wikidata_label(Some(term_text.to_string()));
            }
            "description"
                if is_preferred_language || entry.get_wikidata_description().is_none() =>
            {
                entry.set_wikidata_description(Some(term_text.to_string()));
            }
            _ => {}
        }
    }

    pub async fn convert_to_wiki(&self, wiki: &str, platform: &dyn QueryContext) -> Result<()> {
        // Already that wiki?
        if self.wiki().is_none() || self.wiki() == Some(wiki.to_string()) {
            return Ok(());
        }
        self.convert_to_wikidata(platform).await?;
        if wiki != "wikidatawiki" {
            self.convert_from_wikidata(wiki, platform).await?;
        }
        Ok(())
    }

    async fn convert_to_wikidata(&self, platform: &dyn QueryContext) -> Result<()> {
        if self.wiki().is_none() || self.is_wikidata() {
            return Ok(());
        }

        let batches: Vec<SQLtuple> = self.to_sql_batches(PAGE_BATCH_SIZE)
            .par_iter_mut()
            .map(|sql|{
                sql.0 = "SELECT pp_value FROM page_props,page WHERE page_id=pp_page AND pp_propname='wikibase_item' AND ".to_owned()+&sql.0;
                sql.to_owned()
            })
            .collect::<Vec<SQLtuple>>();
        self.clear_entries();
        let state = platform.state();
        let the_f = |row: my::Row| match my::from_row_opt::<Vec<u8>>(row) {
            Ok(pp_value) => {
                let pp_value = String::from_utf8_lossy(&pp_value).into_owned();
                Some(PageListEntry::new(Title::new(&pp_value, 0)))
            }
            Err(_e) => None,
        };

        let wiki = self
            .wiki()
            .ok_or_else(|| anyhow!("PageList::convert_to_wikidata: No wiki"))?;
        self.for_each_batch_result(&state, batches, &wiki, DbCluster::Core, |rows| {
            for row in rows {
                if let Some(entry) = the_f(row) {
                    self.add_entry(entry);
                }
            }
            Ok(())
        })
        .await?;

        self.set_wiki(Some("wikidatawiki".to_string()));
        Ok(())
    }

    async fn convert_from_wikidata(&self, wiki: &str, platform: &dyn QueryContext) -> Result<()> {
        if !self.is_wikidata() {
            return Ok(());
        }
        if self.is_empty() {
            // Nothing to look up, so no reason to fetch the target wiki's API client.
            self.set_wiki(Some(wiki.to_string()));
            return Ok(());
        }
        Platform::profile("PageList::convert_from_wikidata START", None);
        // Keep sitelink counts when a caller (the sitelinks filter) already
        // computed them on Wikidata. `process_pages` otherwise replaces them
        // with the target wiki's langlinks count, which is a different number.
        let entries_len = self.len();
        let sitelink_counts = sitelink_counts_by_title(&read_lock(&self.entries));
        let keep_sitelink_counts = sitelink_counts.len() == entries_len && entries_len > 0;
        let batches = self.to_sql_batches(PAGE_BATCH_SIZE*2)
            .par_iter_mut()
            .map(|sql|{
                sql.0 = "SELECT ips_site_page,page_title FROM wb_items_per_site,page WHERE ips_item_id=substr(page_title,2)*1 AND ".to_owned()+&sql.0+" AND ips_site_id=?";
                sql.1.push(MyValue::Bytes(wiki.into()));
                sql.to_owned()
            })
            .collect::<Vec<SQLtuple>>();

        Platform::profile(
            "PageList::convert_from_wikidata BATCHES CREATED",
            Some(batches.len()),
        );

        self.clear_entries();
        let api = platform
            .state()
            .get_api_for_wiki(wiki.to_string())
            .await
            .map_err(|e| anyhow!(e))?;
        Platform::profile("PageList::convert_from_wikidata STARTING BATCHES", None);

        let batches = batches.chunks(5).collect::<Vec<_>>();
        let state = platform.state();
        let mut futures = vec![];
        for batch_chunk in batches {
            let future = self.run_batch_queries(&state, batch_chunk.to_vec());
            futures.push(future);
        }

        let the_fn = |row: my::Row| {
            let (ips_site_page, item) = my::from_row_opt::<(Vec<u8>, Vec<u8>)>(row).ok()?;
            let ips_site_page = String::from_utf8_lossy(&ips_site_page).into_owned();
            let item = String::from_utf8_lossy(&item).into_owned();
            let mut entry = PageListEntry::new(Title::new_from_full(&ips_site_page, &api));
            if let Some(count) = sitelink_counts.get(&item) {
                entry.set_sitelink_count(Some(*count));
            }
            Some(entry)
        };

        let mut stream = iter(futures).buffered(MAX_CONCURRENT_DB_BATCHES);
        while let Some(chunk) = stream.next().await {
            chunk?
                .into_par_iter()
                .filter_map(&the_fn)
                .for_each(|entry| self.add_entry(entry));
        }

        Platform::profile("PageList::convert_from_wikidata ALL BATCHES COMPLETE", None);
        if keep_sitelink_counts {
            self.set_has_sitelink_counts(true);
        }
        self.set_wiki(Some(wiki.to_string()));
        Platform::profile("PageList::convert_from_wikidata END", None);
        Ok(())
    }

    pub fn regexp_filter(&self, regexp: &str) {
        // A leading `!` negates the filter, so `!^Wayside.*$` keeps everything
        // that does *not* match (issue #66). The Rust regex crate has no
        // look-around, hence this explicit syntax rather than `(?!…)`.
        let (regexp, negate) = match regexp.strip_prefix('!') {
            Some(rest) => (rest, true),
            None => (regexp, false),
        };
        let regexp_all = "^".to_string() + regexp + "$";
        let is_wikidata = self.is_wikidata();
        if let Ok(re) = Regex::new(&regexp_all) {
            self.retain_entries(&|entry: &PageListEntry| {
                let matched = match is_wikidata {
                    true => match &entry.get_wikidata_label() {
                        Some(s) => re.is_match(s.as_str()),
                        None => false,
                    },
                    false => re.is_match(entry.title().pretty()),
                };
                matched != negate
            });
        }
    }

    async fn search_entry(&self, api: &Api, search: &str, page_id: u32) -> Result<bool> {
        let params = [
            ("action".to_string(), "query".to_string()),
            ("list".to_string(), "search".to_string()),
            ("srnamespace".to_string(), "*".to_string()),
            ("srlimit".to_string(), "1".to_string()),
            ("srsearch".to_string(), format!("pageid:{page_id} {search}")),
        ]
        .iter()
        .cloned()
        .collect();
        let result = match api.get_query_api_json(&params).await {
            Ok(result) => result,
            Err(e) => return Err(anyhow!("{e}")),
        };
        let titles = Api::result_array_to_titles(&result);
        Ok(!titles.is_empty())
    }

    pub async fn search_filter(&self, platform: &dyn QueryContext, search: &str) -> Result<()> {
        let max_page_number: usize = 10000;
        if self.len() > max_page_number {
            return Err(anyhow!(
                "Too many pages ({}), maximum is {max_page_number}",
                self.len()
            ));
        }
        let wiki = match self.wiki() {
            Some(wiki) => wiki,
            None => return Ok(()),
        };
        let page_ids: Vec<u32> = read_lock(&self.entries)
            .iter()
            .filter_map(|entry| entry.page_id())
            .collect();
        let api = platform
            .state()
            .get_api_for_wiki(wiki)
            .await
            .map_err(|e| anyhow!(e))?;
        let mut futures = vec![];
        page_ids.iter().for_each(|page_id| {
            let fut = self.search_entry(&api, search, page_id.to_owned());
            futures.push(fut);
        });
        // This fans over per-page API calls rather than DB batches, but the
        // same upper bound applies — unbounded parallelism here would hammer
        // the upstream search API.
        let results: Vec<_> = iter(futures)
            .buffered(MAX_CONCURRENT_DB_BATCHES)
            .collect()
            .await;

        let mut searches_failed = false;
        let retain_page_ids: Vec<u32> = page_ids
            .iter()
            .zip(results.iter())
            .filter_map(|(page_id, result)| match result {
                Ok(true) => Some(page_id.to_owned()),
                Err(_) => {
                    searches_failed = true;
                    None
                }
                _ => None,
            })
            .collect();
        if searches_failed {
            return Err(anyhow!("Filter searches have failed"));
        }

        self.retain_entries(&|entry: &PageListEntry| match entry.page_id() {
            Some(page_id) => retain_page_ids.contains(&page_id),
            None => false,
        });
        Ok(())
    }

    pub fn is_wikidata(&self) -> bool {
        self.wiki() == Some("wikidatawiki".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn make_entry(title: &str, ns: i64) -> PageListEntry {
        PageListEntry::new(Title::new(title, ns))
    }

    #[test]
    fn wikidata_mul_label_fallback() {
        // `mul` arrives first: it fills the gap, then the preferred language wins.
        let mut mul_first = make_entry("Q42", 0);
        PageList::apply_wikidata_term(&mut mul_first, "Douglas Adams", "label", "mul", "en");
        PageList::apply_wikidata_term(&mut mul_first, "Douglas Adams (en)", "label", "en", "en");
        assert_eq!(
            mul_first.get_wikidata_label().as_deref(),
            Some("Douglas Adams (en)")
        );

        // Preferred language arrives first: `mul` must not overwrite it.
        let mut preferred_first = make_entry("Q42", 0);
        PageList::apply_wikidata_term(
            &mut preferred_first,
            "Douglas Adams (en)",
            "label",
            "en",
            "en",
        );
        PageList::apply_wikidata_term(&mut preferred_first, "Douglas Adams", "label", "mul", "en");
        assert_eq!(
            preferred_first.get_wikidata_label().as_deref(),
            Some("Douglas Adams (en)")
        );

        // Only `mul` available: used as fallback; descriptions independent.
        let mut mul_only = make_entry("Q42", 0);
        PageList::apply_wikidata_term(&mut mul_only, "Douglas Adams", "label", "mul", "en");
        PageList::apply_wikidata_term(&mut mul_only, "English writer", "description", "mul", "en");
        assert_eq!(
            mul_only.get_wikidata_label().as_deref(),
            Some("Douglas Adams")
        );
        assert_eq!(
            mul_only.get_wikidata_description().as_deref(),
            Some("English writer")
        );

        // Aliases are ignored.
        let mut alias_only = make_entry("Q42", 0);
        PageList::apply_wikidata_term(&mut alias_only, "DNA", "alias", "en", "en");
        assert_eq!(alias_only.get_wikidata_label(), None);
    }

    #[test]
    fn page_list_sort() {
        assert_eq!(
            PageListSort::new_from_params("incoming_links", true),
            PageListSort::IncomingLinks(true)
        );
        assert_eq!(
            PageListSort::new_from_params("ns_title", false),
            PageListSort::NsTitle(false)
        );
        assert_eq!(
            PageListSort::new_from_params("this is not a sort parameter", true),
            PageListSort::Default(true)
        );
    }

    #[test]
    fn test_new_from_wiki() {
        let pl = PageList::new_from_wiki("enwiki");
        assert_eq!(pl.wiki(), Some("enwiki".to_string()));
        assert!(pl.is_empty());
        assert_eq!(pl.len(), 0);
    }

    #[test]
    fn test_set_wiki() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.set_wiki(Some("dewiki".to_string()));
        assert_eq!(pl.wiki(), Some("dewiki".to_string()));
        pl.set_wiki(None);
        assert_eq!(pl.wiki(), None);
    }

    #[test]
    fn test_is_wikidata() {
        let pl = PageList::new_from_wiki("wikidatawiki");
        assert!(pl.is_wikidata());
        let pl2 = PageList::new_from_wiki("enwiki");
        assert!(!pl2.is_wikidata());
    }

    #[test]
    fn test_sitelink_counts() {
        let pl = PageList::new_from_wiki("enwiki");
        assert!(!pl.has_sitelink_counts());
        pl.set_has_sitelink_counts(true);
        assert!(pl.has_sitelink_counts());
        pl.set_has_sitelink_counts(false);
        assert!(!pl.has_sitelink_counts());
    }

    #[test]
    fn change_namespaces_keeps_metadata_when_the_namespace_is_unchanged() {
        let pl = PageList::new_from_wiki("commonswiki");
        let mut entry = make_entry("Example.jpg", 6);
        entry.set_page_id(Some(7));
        entry.set_incoming_links(Some(3));
        pl.add_entry(entry);
        pl.change_namespaces(false); // topic conversion leaves File: at 6
        let entries = pl.as_vec();
        assert_eq!(entries[0].title().namespace_id(), 6);
        assert_eq!(entries[0].page_id(), Some(7));
        assert_eq!(entries[0].incoming_links(), Some(3));
    }

    #[test]
    fn change_namespaces_drops_metadata_when_the_page_changes() {
        let pl = PageList::new_from_wiki("enwiki");
        let mut entry = make_entry("Foo", 1);
        entry.set_page_id(Some(7));
        pl.add_entry(entry);
        pl.change_namespaces(false); // Talk:Foo -> Foo
        let entries = pl.as_vec();
        assert_eq!(entries[0].title().namespace_id(), 0);
        assert_eq!(entries[0].page_id(), None);
    }

    #[test]
    fn sitelink_counts_are_keyed_by_item_title() {
        let mut with_count = make_entry("Q42", 0);
        with_count.set_sitelink_count(Some(84));
        let without_count = make_entry("Q43", 0);
        let entries = HashSet::from([with_count, without_count]);
        let counts = sitelink_counts_by_title(&entries);
        assert_eq!(counts.get("Q42"), Some(&84));
        assert!(!counts.contains_key("Q43"));
    }

    #[test]
    fn test_add_entry_len_is_empty() {
        let pl = PageList::new_from_wiki("enwiki");
        assert!(pl.is_empty());
        pl.add_entry(make_entry("Foo", 0));
        assert!(!pl.is_empty());
        assert_eq!(pl.len(), 1);
        pl.add_entry(make_entry("Bar", 0));
        assert_eq!(pl.len(), 2);
    }

    #[test]
    fn test_set_entries() {
        let pl = PageList::new_from_wiki("enwiki");
        let mut entries = HashSet::new();
        entries.insert(make_entry("Foo", 0));
        entries.insert(make_entry("Bar", 0));
        pl.set_entries(entries);
        assert_eq!(pl.len(), 2);
    }

    #[test]
    fn test_as_vec() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.add_entry(make_entry("Foo", 0));
        pl.add_entry(make_entry("Bar", 4));
        let v = pl.as_vec();
        assert_eq!(v.len(), 2);
    }

    #[test]
    fn test_clear_entries() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.add_entry(make_entry("Foo", 0));
        pl.add_entry(make_entry("Bar", 0));
        assert_eq!(pl.len(), 2);
        pl.clear_entries();
        assert!(pl.is_empty());
    }

    #[test]
    fn test_retain_entries() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.add_entry(make_entry("Foo", 0));
        pl.add_entry(make_entry("Bar", 4));
        pl.add_entry(make_entry("Baz", 0));
        pl.retain_entries(&|entry| entry.title().namespace_id() == 0);
        assert_eq!(pl.len(), 2);
    }

    #[test]
    fn test_group_by_namespace() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.add_entry(make_entry("Foo", 0));
        pl.add_entry(make_entry("Bar", 0));
        pl.add_entry(make_entry("Talk:Foo", 1));
        let groups = pl.group_by_namespace();
        assert_eq!(groups.get(&0).map(|v| v.len()), Some(2));
        assert_eq!(groups.get(&1).map(|v| v.len()), Some(1));
    }

    #[tokio::test]
    async fn test_union_same_wiki() {
        let pl1 = PageList::new_from_wiki("enwiki");
        pl1.add_entry(make_entry("Foo", 0));
        pl1.add_entry(make_entry("Bar", 0));

        let pl2 = PageList::new_from_wiki("enwiki");
        pl2.add_entry(make_entry("Bar", 0));
        pl2.add_entry(make_entry("Baz", 0));

        pl1.union(pl2, None).await.unwrap();
        assert_eq!(pl1.len(), 3); // Foo, Bar, Baz
    }

    /// Same-wiki merges must not consult the [`QueryContext`] — the cross-wiki
    /// conversion in `check_before_merging` is the only consumer, and it must
    /// short-circuit before touching state when the wikis match. Proves the
    /// dependency-inversion seam works (a stub flows through where a real
    /// `Platform` used to be required).
    #[tokio::test]
    async fn test_union_same_wiki_does_not_consult_query_context() {
        use crate::app_state::AppState;
        use crate::query_context::QueryContext;
        use std::sync::Arc;

        struct PanickingStub;
        impl QueryContext for PanickingStub {
            fn state(&self) -> Arc<AppState> {
                panic!("state() must not be called on the same-wiki union path");
            }
            fn has_param(&self, _: &str) -> bool {
                panic!("has_param() must not be called on the same-wiki union path");
            }
        }

        let pl1 = PageList::new_from_wiki("enwiki");
        pl1.add_entry(make_entry("Foo", 0));
        let pl2 = PageList::new_from_wiki("enwiki");
        pl2.add_entry(make_entry("Bar", 0));

        pl1.union(pl2, Some(&PanickingStub)).await.unwrap();
        assert_eq!(pl1.len(), 2);
    }

    #[tokio::test]
    async fn test_intersection_same_wiki() {
        let pl1 = PageList::new_from_wiki("enwiki");
        pl1.add_entry(make_entry("Foo", 0));
        pl1.add_entry(make_entry("Bar", 0));

        let pl2 = PageList::new_from_wiki("enwiki");
        pl2.add_entry(make_entry("Bar", 0));
        pl2.add_entry(make_entry("Baz", 0));

        pl1.intersection(pl2, None).await.unwrap();
        assert_eq!(pl1.len(), 1); // Only Bar
        let entries = pl1.as_vec();
        assert_eq!(entries[0].title().pretty(), "Bar");
    }

    #[tokio::test]
    async fn test_difference_same_wiki() {
        let pl1 = PageList::new_from_wiki("enwiki");
        pl1.add_entry(make_entry("Foo", 0));
        pl1.add_entry(make_entry("Bar", 0));

        let pl2 = PageList::new_from_wiki("enwiki");
        pl2.add_entry(make_entry("Bar", 0));

        pl1.difference(pl2, None).await.unwrap();
        assert_eq!(pl1.len(), 1); // Only Foo
        let entries = pl1.as_vec();
        assert_eq!(entries[0].title().pretty(), "Foo");
    }

    #[test]
    fn test_clone_is_independent() {
        let original = PageList::new_from_wiki("enwiki");
        original.add_entry(make_entry("Foo", 0));
        original.set_has_sitelink_counts(true);

        let copy = original.clone();
        original.add_entry(make_entry("Bar", 0));
        original.set_wiki(Some("dewiki".to_string()));
        original.set_has_sitelink_counts(false);

        assert_eq!(copy.len(), 1);
        assert_eq!(copy.wiki(), Some("enwiki".to_string()));
        assert!(copy.has_sitelink_counts());
    }

    #[test]
    fn test_retain_intersection_borrows_other() {
        let pl1 = PageList::new_from_wiki("enwiki");
        pl1.add_entry(make_entry("Foo", 0));
        pl1.add_entry(make_entry("Bar", 0));

        let pl2 = PageList::new_from_wiki("enwiki");
        pl2.add_entry(make_entry("Bar", 0));
        pl2.add_entry(make_entry("Baz", 0));

        pl1.retain_intersection(&pl2);
        assert_eq!(pl1.len(), 1);
        assert_eq!(pl2.len(), 2, "the seed must stay intact");
    }

    #[test]
    fn test_set_from() {
        let pl1 = PageList::new_from_wiki("enwiki");
        pl1.add_entry(make_entry("Foo", 0));
        pl1.set_has_sitelink_counts(true);

        let pl2 = PageList::new_from_wiki("dewiki");
        pl2.set_from(pl1);

        assert_eq!(pl2.wiki(), Some("enwiki".to_string()));
        assert_eq!(pl2.len(), 1);
        assert!(pl2.has_sitelink_counts());
    }

    #[test]
    fn test_replace_entries_unions_disjoint_sets() {
        // replace_entries inserts each entry from `other` into `self`,
        // overwriting any existing entry with the same title.
        let pl1 = PageList::new_from_wiki("enwiki");
        pl1.add_entry(make_entry("Foo", 0));

        let pl2 = PageList::new_from_wiki("enwiki");
        pl2.add_entry(make_entry("Bar", 0));
        pl2.add_entry(make_entry("Baz", 0));

        pl1.replace_entries(&pl2);

        let titles: std::collections::BTreeSet<String> = pl1
            .as_vec()
            .iter()
            .map(|e| e.title().pretty().to_string())
            .collect();
        assert_eq!(titles.len(), 3);
        assert!(titles.contains("Foo"));
        assert!(titles.contains("Bar"));
        assert!(titles.contains("Baz"));
    }

    #[test]
    fn test_replace_entries_overwrites_same_title() {
        // PageListEntry equality is by title only, so replace_entries on
        // a same-title entry must overwrite the existing one rather than
        // duplicate it. Pin that semantic: inject distinct field values
        // and check which one survives.
        let pl1 = PageList::new_from_wiki("enwiki");
        let mut original = make_entry("Foo", 0);
        original.set_page_bytes(Some(100));
        pl1.add_entry(original);

        let pl2 = PageList::new_from_wiki("enwiki");
        let mut replacement = make_entry("Foo", 0);
        replacement.set_page_bytes(Some(999));
        pl2.add_entry(replacement);

        pl1.replace_entries(&pl2);

        assert_eq!(pl1.len(), 1);
        let entry = pl1.as_vec().into_iter().next().unwrap();
        assert_eq!(entry.title().pretty(), "Foo");
        assert_eq!(entry.page_bytes(), Some(999));
    }

    #[test]
    fn test_drain_into_sorted_vec() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.add_entry(make_entry("Zebra", 0));
        pl.add_entry(make_entry("Apple", 0));
        pl.add_entry(make_entry("Mango", 0));

        let sorted = pl.drain_into_sorted_vec(PageListSort::Title(false));
        assert!(pl.is_empty()); // drained
        assert_eq!(sorted.len(), 3);
        assert_eq!(sorted[0].title().pretty(), "Apple");
        assert_eq!(sorted[1].title().pretty(), "Mango");
        assert_eq!(sorted[2].title().pretty(), "Zebra");
    }

    #[test]
    fn test_drain_into_sorted_vec_descending() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.add_entry(make_entry("Apple", 0));
        pl.add_entry(make_entry("Zebra", 0));

        let sorted = pl.drain_into_sorted_vec(PageListSort::Title(true));
        assert_eq!(sorted[0].title().pretty(), "Zebra");
        assert_eq!(sorted[1].title().pretty(), "Apple");
    }

    #[test]
    fn test_new_from_wiki_with_capacity() {
        let pl = PageList::new_from_wiki_with_capacity("enwiki", 100);
        assert_eq!(pl.wiki(), Some("enwiki".to_string()));
        assert!(pl.is_empty());
    }

    #[test]
    fn test_regexp_filter() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.add_entry(make_entry("Magnus_Manske", 0));
        pl.add_entry(make_entry("Count_von_Count", 0));
        pl.add_entry(make_entry("Magnus_Something", 0));

        pl.regexp_filter("Magnus.*");
        assert_eq!(pl.len(), 2);
    }

    #[test]
    fn test_regexp_filter_negated() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.add_entry(make_entry("Magnus_Manske", 0));
        pl.add_entry(make_entry("Count_von_Count", 0));
        pl.add_entry(make_entry("Magnus_Something", 0));

        // Leading `!` keeps everything that does *not* match.
        pl.regexp_filter("!Magnus.*");
        assert_eq!(pl.len(), 1);
        assert_eq!(pl.as_vec()[0].title().pretty(), "Count von Count");
    }

    #[test]
    fn test_regexp_filter_negated_full_anchors_still_apply() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.add_entry(make_entry("Wayside crosses", 0));
        pl.add_entry(make_entry("Wayside crosses (sculpture)", 0));

        // The pattern is anchored at both ends, so only the exact title is
        // excluded; negation then keeps the longer one.
        pl.regexp_filter("!^Wayside crosses$");
        assert_eq!(pl.len(), 1);
        assert_eq!(
            pl.as_vec()[0].title().pretty(),
            "Wayside crosses (sculpture)"
        );
    }

    #[tokio::test]
    async fn convert_to_wiki_on_empty_wikidata_list_skips_the_api() {
        // The default `AppState` has no SiteMatrix, so fetching an API client
        // would fail: an empty list must not need one.
        let platform = crate::test_support::make_platform(vec![]);
        let pl = PageList::new_from_wiki("wikidatawiki");
        pl.convert_to_wiki("enwiki", &platform).await.unwrap();
        assert_eq!(pl.wiki(), Some("enwiki".to_string()));
        assert!(pl.is_empty());
    }

    #[test]
    fn ensure_at_most_rejects_only_beyond_the_limit() {
        let pl = PageList::new_from_wiki("enwiki");
        pl.add_entry(make_entry("A", 0));
        pl.add_entry(make_entry("B", 0));
        assert!(pl.ensure_at_most(2).is_ok());
        let err = pl.ensure_at_most(1).unwrap_err().to_string();
        assert!(
            err.starts_with("Too many results: this query yields more than 1 pages"),
            "{err}"
        );
        assert_eq!(
            crate::app_state::AppError::classify(&err),
            crate::app_state::AppError::BadRequest
        );
    }
}
