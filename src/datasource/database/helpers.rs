//! Pure helpers extracted from `SourceDatabase`.
//!
//! These previously lived inside `impl SourceDatabase` but never touched
//! `&self`, so they're moved out as free functions to keep `SourceDatabase`
//! focused on stateful query construction and to make the helpers
//! unit-testable without a database.

use crate::app_state::InputError;
use crate::datasource::{SQLtuple, append_sql, prep_quote};
use std::collections::HashMap;
use wikimisc::mediawiki::api::{Api, NamespaceID};
use wikimisc::mediawiki::title::Title;
use wikimisc::mysql_async::Value as MyValue;

use super::SourceDatabaseCatDepth;

/// Maximum number of categories sent in one `WHERE category IN (…)` IN-list.
/// Wikimedia replicas reject very large IN-lists with `Got a packet bigger
/// than 'max_allowed_packet'`; 2 500 keeps us safely under that bound while
/// minimising round-trips for deep category traversals.
pub(super) const MAX_CATEGORY_BATCH_SIZE: usize = 2500;

/// The most batch combinations one category query may produce. Deep trees on
/// many root categories otherwise multiply into millions of combinations, and
/// building them exhausts memory before the first database round-trip.
const MAX_CATEGORY_BATCH_COMBINATIONS: usize = 1000;

/// The most category titles one query may bind across all its batches. Bounds
/// the memory the pre-built SQL statements take, even when the combination
/// count alone stays under [`MAX_CATEGORY_BATCH_COMBINATIONS`].
const MAX_CATEGORY_BATCH_PARAMS: usize = 2_000_000;

/// Parse the `Foo|3` / `Foo` / `Foo|-1` category-with-depth syntax used in
/// PetScan's `categories=` field.
///
/// - Bare names use `default_depth`.
/// - Negative depths are interpreted as "unbounded" and capped at 999.
/// - Non-integer depths are dropped (filter, not error).
pub(super) fn parse_category_depth(
    cats: &[String],
    default_depth: u16,
) -> Vec<SourceDatabaseCatDepth> {
    cats.iter()
        .filter_map(|c| {
            let mut parts = c.split('|');
            let name = parts.next()?.to_string();
            let depth = match parts.next() {
                Some(depth) => {
                    let depth_signed = depth.parse::<i32>().ok()?;
                    if depth_signed < 0 {
                        999
                    } else {
                        depth_signed as u16
                    }
                }
                None => default_depth,
            };
            Some(SourceDatabaseCatDepth { name, depth })
        })
        .collect()
}

/// Convert spaces to underscores; optionally capitalise the first letter for
/// case-insensitive namespaces (templates, categories on most wikis).
pub(super) fn s2u_ucfirst(s: &str, is_case_insensitive: bool) -> String {
    if is_case_insensitive {
        Title::spaces_to_underscores(&Title::first_letter_uppercase(s))
    } else {
        Title::spaces_to_underscores(s)
    }
}

/// Normalize one `Templates&links` input into `(namespace, underscored title)`.
///
/// Bare names default to the Template namespace (10). A leading `:` forces the
/// rest to be parsed as a full title, so `:Title` is main-namespace and
/// `:Module:Title` is the Module namespace. Any other prefix (`Module:Title`,
/// localised namespaces) is resolved through the wiki's site info when an API
/// is available; the offline fallback only knows the canonical `Module:` form.
pub(super) fn template_title(
    input: &str,
    api: Option<&Api>,
    is_case_insensitive: bool,
) -> (NamespaceID, String) {
    let input = input.trim();
    if let Some(api) = api {
        let full = if let Some(rest) = input.strip_prefix(':') {
            rest.to_string()
        } else if input.contains(':') {
            input.to_string()
        } else {
            format!("Template:{input}")
        };
        let title = Title::new_from_full(&full, api);
        return (title.namespace_id(), title.with_underscores());
    }

    if let Some(rest) = input.strip_prefix(':') {
        (0, s2u_ucfirst(rest, is_case_insensitive))
    } else if let Some(rest) = input
        .strip_prefix("Module:")
        .or_else(|| input.strip_prefix("module:"))
    {
        (828, s2u_ucfirst(rest, is_case_insensitive))
    } else {
        (10, s2u_ucfirst(input, is_case_insensitive))
    }
}

/// Append an SQL `=v` or `IN (v1, v2, …)` clause, picking the shorter form
/// when there's only one value.
pub(super) fn sql_in(input: &[String], sql: &mut SQLtuple) {
    if input.len() == 1 {
        sql.0 += "=";
        append_sql(sql, prep_quote(input));
    } else {
        sql.0 += " IN (";
        append_sql(sql, prep_quote(input));
        sql.0 += ")";
    }
}

pub(super) fn group_link_list_by_namespace(
    input: &[String],
    api: &Api,
) -> HashMap<NamespaceID, Vec<String>> {
    let mut ret: HashMap<NamespaceID, Vec<String>> = HashMap::new();
    for title in input {
        let title = Title::new_from_full(title, api);
        ret.entry(title.namespace_id())
            .or_default()
            .push(title.with_underscores());
    }
    ret
}

pub(super) fn links_from_subquery(input: &[String], api: &Api) -> SQLtuple {
    links_from_groups(&group_link_list_by_namespace(input, api))
}

/// Build the linked-from subquery from titles already grouped by namespace.
///
/// The members are `UNION`ed rather than `OR`ed: the result is used as the
/// subquery of `p.page_id IN (…)`, and `(SELECT …) OR (SELECT …)` would be
/// parsed as scalar subqueries that each have to return a single row
/// (issue #216).
///
/// The `UNION` itself sits in a derived table so MariaDB treats it as an
/// independent set. Left as the direct `IN` argument it gets merged into the
/// outer query, where the optimizer picks a plan that scans all of `page`
/// (issue #219).
fn links_from_groups(groups: &HashMap<NamespaceID, Vec<String>>) -> SQLtuple {
    let mut sql: SQLtuple = SQLtuple("(SELECT page_id FROM (".to_string(), vec![]);
    let mut first = true;
    for (namespace_id, titles) in groups {
        if !first {
            sql.0 += " UNION ";
        }
        first = false;
        // Wiki links (`[[Foo]]`) …
        sql.0 += "SELECT p_to.page_id FROM page p_to,page p_from,pagelinks,linktarget WHERE pl_target_id=lt_id AND p_from.page_namespace=";
        sql.0 += &namespace_id.to_string();
        sql.0 += "  AND p_from.page_id=pl_from AND lt_namespace=p_to.page_namespace AND lt_title=p_to.page_title AND p_from.page_title";
        sql_in(titles, &mut sql);
        // … and embedded files, including gallery images (issue #166). Those
        // are only in `imagelinks`, never in `pagelinks`.
        sql.0 += " UNION SELECT p_to.page_id FROM page p_to,page p_from,imagelinks,linktarget WHERE il_target_id=lt_id AND p_from.page_namespace=";
        sql.0 += &namespace_id.to_string();
        sql.0 += "  AND p_from.page_id=il_from AND lt_namespace=p_to.page_namespace AND lt_title=p_to.page_title AND p_from.page_title";
        sql_in(titles, &mut sql);
    }
    sql.0 += ") lf)";
    sql
}

pub(super) fn links_to_subquery(input: &[String], api: &Api) -> SQLtuple {
    links_to_groups(&group_link_list_by_namespace(input, api))
}

/// Build the links-to subquery from titles already grouped by namespace.
/// See [`links_from_groups`] for why the members are `UNION`ed and wrapped in
/// a derived table.
fn links_to_groups(groups: &HashMap<NamespaceID, Vec<String>>) -> SQLtuple {
    let mut sql: SQLtuple = SQLtuple("(SELECT page_id FROM (".to_string(), vec![]);
    let mut first = true;
    for (namespace_id, titles) in groups {
        if !first {
            sql.0 += " UNION ";
        }
        first = false;
        sql.0 += "SELECT pl_from AS page_id FROM pagelinks,linktarget WHERE pl_target_id=lt_id AND lt_namespace=";
        sql.0 += &namespace_id.to_string();
        sql.0 += " AND lt_title";
        sql_in(titles, &mut sql);
    }
    sql.0 += ") lt)";
    sql
}

/// Tables read by [`category_members_query`] and [`pages_in_categories_query`].
pub(super) const CATEGORY_MEMBERS_TABLES: &[&str] = &["page", "categorylinks", "linktarget"];

/// Build the query that fetches all member pages (`page_id`, `page_title`,
/// `page_namespace`) of the given categories.
///
/// Used to apply *negative* categories as a post-query set difference instead
/// of an inline `… NOT IN (SELECT … IN (?,?,…))` subquery. A deep category
/// tree can expand to far more titles than `MySQL`'s 65 535 prepared-statement
/// placeholder limit allows in a single statement (issue #206), so the caller
/// chunks the title list and runs this query once per chunk, then subtracts
/// the resulting pages from the result list in memory.
///
/// Titles are bound as positional parameters (no string interpolation), so
/// this is not an SQL-injection vector.
pub(super) fn category_members_query(cats: &[String]) -> SQLtuple {
    let mut sql: SQLtuple = SQLtuple(
        "SELECT DISTINCT p.page_id,p.page_title,p.page_namespace FROM page p,categorylinks,linktarget WHERE p.page_id=cl_from AND lt_id=cl_target_id AND lt_namespace=14 AND lt_title IN ("
            .to_string(),
        vec![],
    );
    append_sql(&mut sql, prep_quote(cats));
    sql.0 += ")";
    sql
}

/// Build the query that returns (`page_title`, `page_namespace`) of those
/// pages in `pages` (a [`crate::pagelist::PageList::to_sql_batches`] clause)
/// that sit directly in any of the given categories.
///
/// The counterpart of [`category_members_query`] for categories larger than
/// the result: its cost follows the size of `pages`, not of the categories.
/// `STRAIGHT_JOIN` keeps `MySQL` from starting at the (possibly huge)
/// categories instead of at the pages.
pub(super) fn pages_in_categories_query(cats: &[String], pages: SQLtuple) -> SQLtuple {
    let mut sql = SQLtuple(
        format!(
            "SELECT DISTINCT STRAIGHT_JOIN page_title,page_namespace FROM page,categorylinks,linktarget WHERE {} AND page_id=cl_from AND lt_id=cl_target_id AND lt_namespace=14 AND lt_title IN (",
            pages.0
        ),
        pages.1,
    );
    append_sql(&mut sql, prep_quote(cats));
    sql.0 += ")";
    sql
}

/// Build the query that adds up the member counts of the given categories:
/// a cheap upper-bound estimate of what [`category_members_query`] returns
/// (pages in several of the categories count more than once).
pub(super) fn category_sizes_query(cats: &[String]) -> SQLtuple {
    let mut sql = SQLtuple(
        "SELECT CAST(COALESCE(SUM(cat_pages),0) AS SIGNED) FROM category WHERE cat_title IN ("
            .to_string(),
        vec![],
    );
    append_sql(&mut sql, prep_quote(cats));
    sql.0 += ")";
    sql
}

/// Build the query that fetches the direct subcategories of the given
/// categories — one level of the breadth-first tree traversal.
///
/// Two optional filters keep deep traversals from drifting into
/// housekeeping parts of the category graph (issue #197):
/// - `skip_hidden_categories` drops subcategories marked `__HIDDENCAT__`
///   (a primary-key `page_props` lookup per candidate row). Only available
///   where `page_props` sits on the same host as `categorylinks`; on Commons
///   it has to be a separate [`hidden_categories_query`] instead.
/// - `tracking_category` drops subcategories that are themselves members of
///   the wiki's "tracking categories" container category (the local sitelink
///   of Wikidata Q6964088), via an indexed anti-join on `categorylinks`.
///
/// Both filters act on *discovered* subcategories only; the root categories
/// a user explicitly listed are never filtered. Note the deliberate absence
/// of any page-level filter: most articles sit in *some* tracking category
/// ("CS1 errors" etc.), so filtering result pages would gut the results.
/// Tables read by [`subcategories_query`], excluding the optional
/// `page_props` hidden-category filter.
pub(super) const SUBCATEGORIES_TABLES: &[&str] = &["page", "categorylinks", "linktarget"];

/// Build the query picking out which of `page_ids` are hidden categories, for
/// when [`subcategories_query`] cannot filter them inline.
///
/// Page IDs come from the database as integers and are interpolated rather
/// than bound: there is no injection surface, and a category tree level can
/// hold far more IDs than `MySQL`'s 65 535 placeholder limit allows.
pub(super) fn hidden_categories_query(page_ids: &[u32]) -> String {
    let ids = page_ids
        .iter()
        .map(u32::to_string)
        .collect::<Vec<String>>()
        .join(",");
    format!("SELECT pp_page FROM page_props WHERE pp_propname='hiddencat' AND pp_page IN ({ids})")
}

pub(super) fn subcategories_query(
    categories: &[String],
    skip_hidden_categories: bool,
    tracking_category: Option<&str>,
) -> SQLtuple {
    let mut sql: SQLtuple = SQLtuple(
        "SELECT DISTINCT page_id,page_title FROM page,categorylinks,linktarget WHERE lt_id=cl_target_id AND cl_from=page_id AND cl_type='subcat' AND lt_namespace=14 AND lt_title IN ("
            .to_string(),
        vec![],
    );
    append_sql(&mut sql, prep_quote(categories));
    sql.0 += ")";
    if skip_hidden_categories {
        sql.0 += " AND NOT EXISTS (SELECT 1 FROM page_props WHERE pp_page=page_id AND pp_propname='hiddencat')";
    }
    if let Some(tracking_category) = tracking_category {
        sql.0 += " AND NOT EXISTS (SELECT 1 FROM categorylinks cltc,linktarget lttc WHERE cltc.cl_from=page_id AND lttc.lt_id=cltc.cl_target_id AND lttc.lt_namespace=14 AND lttc.lt_title=?)";
        sql.1.push(MyValue::Bytes(tracking_category.into()));
    }
    sql
}

/// Build a cross-product of category batches, chunked by
/// [`MAX_CATEGORY_BATCH_SIZE`] × 10 to stay under `MySQL`'s packet limit.
///
/// Each combination holds slices into `categories`, so the result stays small;
/// only the SQL built from it binds the category titles. The cross-product can
/// still grow exponentially (a deep tree on every root category), so this
/// refuses queries whose combinations would not fit in memory with
/// [`InputError::TooManyCategoryBatches`].
pub(super) fn iterate_category_batches(
    categories: &[Vec<String>],
) -> Result<Vec<Vec<&[String]>>, anyhow::Error> {
    if categories.is_empty() {
        return Ok(vec![]);
    }
    let chunks: Vec<Vec<&[String]>> = categories
        .iter()
        .map(|group| group.chunks(MAX_CATEGORY_BATCH_SIZE * 10).collect())
        .collect();

    let combinations = chunks
        .iter()
        .try_fold(1_usize, |count, group| count.checked_mul(group.len()));
    // Every combination binds at most one chunk (≤ the chunk size) per group.
    let params_upper = combinations.and_then(|combinations| {
        let max_per_combination: usize = categories
            .iter()
            .map(|group| group.len().min(MAX_CATEGORY_BATCH_SIZE * 10))
            .sum();
        combinations.checked_mul(max_per_combination)
    });
    match combinations.zip(params_upper) {
        Some((combinations, params))
            if combinations <= MAX_CATEGORY_BATCH_COMBINATIONS
                && params <= MAX_CATEGORY_BATCH_PARAMS =>
        {
            Ok(combine_category_chunks(&chunks, 0))
        }
        _ => Err(InputError::TooManyCategoryBatches.into()),
    }
}

/// The cross-product of the per-group chunks, as references into `chunks`.
fn combine_category_chunks<'a>(
    chunks: &[Vec<&'a [String]>],
    start: usize,
) -> Vec<Vec<&'a [String]>> {
    if start >= chunks.len() {
        return vec![vec![]];
    }
    let mut ret = vec![];
    for chunk in &chunks[start] {
        for rest in combine_category_chunks(chunks, start + 1) {
            let mut combination = Vec::with_capacity(rest.len() + 1);
            combination.push(*chunk);
            combination.extend(rest);
            ret.push(combination);
        }
    }
    ret
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cd(name: &str, depth: u16) -> SourceDatabaseCatDepth {
        SourceDatabaseCatDepth {
            name: name.to_string(),
            depth,
        }
    }

    #[test]
    fn parse_category_depth_bare_uses_default() {
        let cats = vec!["Foo".to_string()];
        assert_eq!(parse_category_depth(&cats, 3), vec![cd("Foo", 3)]);
    }

    #[test]
    fn parse_category_depth_explicit_overrides_default() {
        let cats = vec!["Foo|7".to_string()];
        assert_eq!(parse_category_depth(&cats, 3), vec![cd("Foo", 7)]);
    }

    #[test]
    fn parse_category_depth_negative_caps_at_999() {
        let cats = vec!["Foo|-1".to_string(), "Bar|-50".to_string()];
        assert_eq!(
            parse_category_depth(&cats, 3),
            vec![cd("Foo", 999), cd("Bar", 999)]
        );
    }

    #[test]
    fn parse_category_depth_zero_is_explicit() {
        // Zero must remain zero — not collapsed to default.
        let cats = vec!["Foo|0".to_string()];
        assert_eq!(parse_category_depth(&cats, 5), vec![cd("Foo", 0)]);
    }

    #[test]
    fn parse_category_depth_non_integer_dropped() {
        let cats = vec!["Foo|abc".to_string(), "Bar|2".to_string()];
        // "Foo|abc" is silently dropped (filter_map), "Bar|2" parses normally.
        assert_eq!(parse_category_depth(&cats, 9), vec![cd("Bar", 2)]);
    }

    #[test]
    fn parse_category_depth_empty_input() {
        assert_eq!(parse_category_depth(&[], 3), vec![]);
    }

    #[test]
    fn s2u_ucfirst_case_sensitive() {
        assert_eq!(s2u_ucfirst("foo bar", false), "foo_bar");
        assert_eq!(s2u_ucfirst("Foo bar", false), "Foo_bar");
    }

    #[test]
    fn s2u_ucfirst_case_insensitive_uppercases_first() {
        assert_eq!(s2u_ucfirst("foo bar", true), "Foo_bar");
        assert_eq!(s2u_ucfirst("Foo bar", true), "Foo_bar");
    }

    #[test]
    fn template_title_offline_defaults_to_template_namespace() {
        assert_eq!(
            template_title("Infobox person", None, true),
            (10, "Infobox_person".to_string())
        );
    }

    #[test]
    fn template_title_offline_handles_module_and_leading_colon() {
        assert_eq!(
            template_title("Module:Bar", None, true),
            (828, "Bar".to_string())
        );
        assert_eq!(
            template_title(":Main page", None, true),
            (0, "Main_page".to_string())
        );
    }

    #[test]
    fn sql_in_single_value_uses_equality() {
        let mut sql: SQLtuple = SQLtuple("WHERE x".to_string(), vec![]);
        sql_in(&["alpha".to_string()], &mut sql);
        assert_eq!(sql.0, "WHERE x=?");
        assert_eq!(sql.1.len(), 1);
    }

    #[test]
    fn sql_in_multiple_values_uses_in_list() {
        let mut sql: SQLtuple = SQLtuple("WHERE x".to_string(), vec![]);
        sql_in(
            &["alpha".to_string(), "beta".to_string(), "gamma".to_string()],
            &mut sql,
        );
        assert_eq!(sql.0, "WHERE x IN (?,?,?)");
        assert_eq!(sql.1.len(), 3);
    }

    fn ns_groups(entries: &[(NamespaceID, &[&str])]) -> HashMap<NamespaceID, Vec<String>> {
        entries
            .iter()
            .map(|(id, titles)| (*id, titles.iter().map(|t| (*t).to_string()).collect()))
            .collect()
    }

    #[test]
    fn links_from_unions_links_and_embeds_instead_of_ors() {
        let SQLtuple(sql, params) = links_from_groups(&ns_groups(&[(0, &["Foo"])]));
        assert!(
            sql.starts_with("(SELECT page_id FROM (SELECT"),
            "got: {sql}"
        );
        assert!(sql.ends_with(") lf)"), "got: {sql}");
        // The union sits in a derived table so MariaDB does not merge it into
        // the outer query and scan `page` (issue #219).
        assert!(sql.contains(") lf)"), "got: {sql}");
        // `pagelinks` and `imagelinks` form one set-returning subquery.
        assert_eq!(sql.matches("SELECT").count(), 3, "got: {sql}");
        assert_eq!(sql.matches(" UNION ").count(), 1, "got: {sql}");
        // `OR`ing them would make MySQL treat each as a scalar subquery
        // needing a single row, which is the #216 regression.
        assert!(!sql.contains(" OR "), "got: {sql}");
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn links_from_unions_every_namespace_group() {
        let SQLtuple(sql, params) =
            links_from_groups(&ns_groups(&[(0, &["Foo", "Bar"]), (10, &["Baz"])]));
        assert_eq!(sql.matches("SELECT").count(), 5, "got: {sql}");
        assert_eq!(sql.matches(" UNION ").count(), 3, "got: {sql}");
        assert!(!sql.contains(" OR "), "got: {sql}");
        // Two titles in ns 0 and one in ns 10, bound once per link/embed query.
        assert_eq!(params.len(), 6);
    }

    #[test]
    fn links_to_unions_namespace_groups_instead_of_ors() {
        let SQLtuple(sql, params) = links_to_groups(&ns_groups(&[(0, &["Foo"]), (10, &["Bar"])]));
        assert!(
            sql.starts_with("(SELECT page_id FROM (SELECT pl_from AS page_id"),
            "got: {sql}"
        );
        assert!(sql.ends_with(") lt)"), "got: {sql}");
        assert_eq!(sql.matches("SELECT").count(), 3, "got: {sql}");
        assert_eq!(sql.matches(" UNION ").count(), 1, "got: {sql}");
        assert!(!sql.contains(" OR "), "got: {sql}");
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn category_members_query_binds_each_title_as_placeholder() {
        let cats = vec![
            "Geografia".to_string(),
            "Biografie".to_string(),
            "Kinematografia".to_string(),
        ];
        let SQLtuple(sql, params) = category_members_query(&cats);
        // One placeholder per title; titles are bound, never interpolated.
        assert_eq!(params.len(), 3);
        assert!(sql.ends_with("lt_title IN (?,?,?)"), "got: {sql}");
        assert!(
            sql.contains("p.page_id,p.page_title,p.page_namespace"),
            "got: {sql}"
        );
        assert!(sql.contains("lt_namespace=14"), "got: {sql}");
        // No raw title text leaks into the SQL string.
        assert!(
            !sql.contains("Geografia"),
            "titles must not be interpolated: {sql}"
        );
    }

    #[test]
    fn category_members_query_drops_empty_titles() {
        // prep_quote trims and drops empty entries, so the placeholder count
        // tracks only the real titles — keeping us well under the 65 535 limit.
        let cats = vec![
            "A".to_string(),
            "  ".to_string(),
            String::new(),
            "B".to_string(),
        ];
        let SQLtuple(sql, params) = category_members_query(&cats);
        assert_eq!(params.len(), 2);
        assert!(sql.ends_with("IN (?,?)"), "got: {sql}");
    }

    const SUBCAT_BASE: &str = "SELECT DISTINCT page_id,page_title FROM page,categorylinks,linktarget WHERE lt_id=cl_target_id AND cl_from=page_id AND cl_type='subcat' AND lt_namespace=14 AND lt_title IN (?,?)";

    #[test]
    fn subcategories_query_no_filters_matches_plain_traversal() {
        let cats = vec!["Foo".to_string(), "Bar".to_string()];
        let SQLtuple(sql, params) = subcategories_query(&cats, false, None);
        assert_eq!(sql, SUBCAT_BASE);
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn subcategories_query_skip_hidden_adds_hiddencat_anti_join() {
        let cats = vec!["Foo".to_string(), "Bar".to_string()];
        let SQLtuple(sql, params) = subcategories_query(&cats, true, None);
        assert_eq!(
            sql,
            format!(
                "{SUBCAT_BASE} AND NOT EXISTS (SELECT 1 FROM page_props WHERE pp_page=page_id AND pp_propname='hiddencat')"
            )
        );
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn subcategories_query_tracking_category_adds_bound_anti_join() {
        let cats = vec!["Foo".to_string(), "Bar".to_string()];
        let SQLtuple(sql, params) = subcategories_query(&cats, false, Some("Tracking_categories"));
        assert_eq!(
            sql,
            format!(
                "{SUBCAT_BASE} AND NOT EXISTS (SELECT 1 FROM categorylinks cltc,linktarget lttc WHERE cltc.cl_from=page_id AND lttc.lt_id=cltc.cl_target_id AND lttc.lt_namespace=14 AND lttc.lt_title=?)"
            )
        );
        // Two category titles + the tracking-category title, all bound.
        assert_eq!(params.len(), 3);
        assert!(
            !sql.contains("Tracking_categories"),
            "tracking category must be a bound parameter, not interpolated: {sql}"
        );
    }

    #[test]
    fn subcategories_query_both_filters_combine() {
        let cats = vec!["Foo".to_string()];
        let SQLtuple(sql, params) = subcategories_query(&cats, true, Some("Wartungskategorie"));
        assert!(sql.contains("pp_propname='hiddencat'"), "got: {sql}");
        assert!(sql.contains("lttc.lt_title=?"), "got: {sql}");
        assert_eq!(params.len(), 2);
    }

    #[test]
    fn hidden_categories_query_interpolates_ids() {
        let sql = hidden_categories_query(&[1, 22, 333]);
        assert_eq!(
            sql,
            "SELECT pp_page FROM page_props WHERE pp_propname='hiddencat' AND pp_page IN (1,22,333)"
        );
        // No placeholders, so no placeholder limit to hit.
        assert!(!sql.contains('?'));
    }

    #[test]
    fn iterate_category_batches_single_slot() {
        let categories = vec![vec!["a".to_string(), "b".to_string()]];
        let batches = iterate_category_batches(&categories).unwrap();
        // Single positional slot, both fit in one chunk → one outer batch
        // containing one chunk of two items.
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0], vec![categories[0].as_slice()]);
    }

    #[test]
    fn iterate_category_batches_cross_product_of_two_slots() {
        // Two positional slots, two items each → 2×2 = 4 combinations.
        let categories = vec![
            vec!["x1".to_string()],
            vec!["y1".to_string(), "y2".to_string()],
        ];
        let batches = iterate_category_batches(&categories).unwrap();
        assert_eq!(batches.len(), 1);
        // Both ys fit in the same chunk; one outer combo:
        //   [ chunk_of_x: [x1], chunk_of_y: [y1, y2] ]
        assert_eq!(batches[0].len(), 2);
        assert_eq!(batches[0][0], categories[0].as_slice());
        assert_eq!(batches[0][1], categories[1].as_slice());
    }

    #[test]
    fn iterate_category_batches_cross_products_chunks() {
        let chunk_size = MAX_CATEGORY_BATCH_SIZE * 10;
        let group = |prefix: &str| -> Vec<String> {
            (0..=chunk_size).map(|i| format!("{prefix}{i}")).collect()
        };
        let categories = vec![group("a"), group("b")];
        let batches = iterate_category_batches(&categories).unwrap();
        // Two chunks per group → 2×2 combinations, each referencing one chunk
        // from either group.
        assert_eq!(batches.len(), 4);
        assert!(batches.iter().all(|batch| batch.len() == 2));
    }

    #[test]
    fn iterate_category_batches_rejects_pathological_cross_product() {
        let chunk_size = MAX_CATEGORY_BATCH_SIZE * 10;
        // 11 groups with two chunks each → 2^11 combinations, above the cap.
        let categories: Vec<Vec<String>> = (0..11)
            .map(|g| (0..=chunk_size).map(|i| format!("g{g}c{i}")).collect())
            .collect();
        let err = iterate_category_batches(&categories).unwrap_err();
        assert!(err.to_string().contains("category"), "got: {err}");
    }

    #[test]
    fn pages_in_categories_query_starts_at_the_pages() {
        let pages = SQLtuple(
            "(page_namespace=0 AND page_title IN(?,?))".to_string(),
            vec![MyValue::from("A"), MyValue::from("B")],
        );
        let cats = vec!["Living_people".to_string()];
        let sql = pages_in_categories_query(&cats, pages);
        assert_eq!(
            sql.0,
            "SELECT DISTINCT STRAIGHT_JOIN page_title,page_namespace FROM page,categorylinks,linktarget WHERE (page_namespace=0 AND page_title IN(?,?)) AND page_id=cl_from AND lt_id=cl_target_id AND lt_namespace=14 AND lt_title IN (?)"
        );
        // Page values bind first, in text order.
        assert_eq!(
            sql.1,
            vec![
                MyValue::from("A"),
                MyValue::from("B"),
                MyValue::from("Living_people")
            ]
        );
    }

    #[test]
    fn category_sizes_query_binds_every_category() {
        let cats = vec!["A".to_string(), "B".to_string()];
        let sql = category_sizes_query(&cats);
        assert_eq!(
            sql.0,
            "SELECT CAST(COALESCE(SUM(cat_pages),0) AS SIGNED) FROM category WHERE cat_title IN (?,?)"
        );
        assert!(sql.placeholders_balanced());
    }
}
