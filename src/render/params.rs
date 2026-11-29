use crate::app_state::{AppState, valid_jsonp_callback};
use crate::platform::Platform;
use crate::render::{AUTOLIST_WIKIDATA, ApiNamespaceContext, NamespaceContext};
use anyhow::Result;
use std::sync::Arc;

/// Width in pixels for result-list images when the query does not set one.
pub const DEFAULT_IMAGE_SIZE: u32 = 120;
const MIN_IMAGE_SIZE: u32 = 20;
const MAX_IMAGE_SIZE: u32 = 1000;

/// Parse the user's `image_size` parameter, falling back to the default and
/// clamping to a sane range so a query cannot request a gigantic image (or a
/// zero-width one) from the thumbnail service.
fn parse_image_size(value: &str) -> u32 {
    value
        .trim()
        .parse::<u32>()
        .unwrap_or(DEFAULT_IMAGE_SIZE)
        .clamp(MIN_IMAGE_SIZE, MAX_IMAGE_SIZE)
}

#[derive(Debug, Clone)]
pub struct RenderParams {
    wiki: String,
    file_data: bool,
    file_usage: bool,
    thumbnails_in_wiki_output: bool,
    /// Emit `[[Title]]` instead of `[[Title|]]` in wikitext output (#37).
    wikitext_no_pipe: bool,
    /// Width in pixels for result-list images (issue #58).
    image_size: u32,
    wdi: String,
    show_wikidata_item: bool,
    is_wikidata: bool,
    add_coordinates: bool,
    add_image: bool,
    add_defaultsort: bool,
    add_disambiguation: bool,
    add_incoming_links: bool,
    add_sitelinks: bool,
    do_output_redlinks: bool,
    use_autolist: bool,
    autolist_creator_mode: bool,
    autolist_wiki_server: String,
    /// Namespace/title operations. Production holds an `ApiNamespaceContext`
    /// wrapping a live `Api`; tests can inject a stub. Behind a trait
    /// object (`Arc<dyn NamespaceContext>`) so `RenderParams` doesn't
    /// pin the upstream `Api` type — without this, tests couldn't
    /// construct a `RenderParams` because `Api` only exposes async
    /// constructors that hit the network.
    ns: Arc<dyn NamespaceContext>,
    state: Arc<AppState>,
    row_number: usize,
    json_output_compatability: String,
    json_callback: String,
    json_sparse: bool,
    json_pretty: bool,
    giu: bool,
}

impl RenderParams {
    pub async fn new(platform: &Platform, wiki: &str) -> Result<Self> {
        let api = platform.state().get_api_for_wiki(wiki.to_string()).await?;
        let ns: Arc<dyn NamespaceContext> = ApiNamespaceContext::new(api);
        let mut ret = Self {
            wiki: wiki.to_string(),
            file_data: platform.has_param("ext_image_data"),
            file_usage: platform.has_param("file_usage_data"),
            thumbnails_in_wiki_output: platform.has_param("thumbnails_in_wiki_output"),
            wikitext_no_pipe: platform.has_param("wikitext_no_pipe"),
            image_size: parse_image_size(&platform.get_param_blank("image_size")),
            wdi: platform.get_param_default("wikidata_item", "no"),
            add_coordinates: platform.has_param("add_coordinates"),
            add_image: platform.has_param("add_image")
                || platform.get_param_blank("format") == "kml",
            add_defaultsort: platform.has_param("add_defaultsort"),
            add_disambiguation: platform.has_param("add_disambiguation"),
            add_incoming_links: platform.get_param_blank("sortby") == "incoming_links",
            add_sitelinks: platform.get_param_blank("sortby") == "sitelinks",
            show_wikidata_item: false,
            is_wikidata: wiki == "wikidatawiki",
            do_output_redlinks: platform.do_output_redlinks(),
            use_autolist: false,          // Possibly set downstream
            autolist_creator_mode: false, // Possibly set downstream
            autolist_wiki_server: AUTOLIST_WIKIDATA.to_string(), // Possibly set downstream
            ns,
            state: platform.state(),
            row_number: 0,
            json_output_compatability: platform
                .get_param_default("output_compatability", "catscan"), // Default; "quick-intersection" ?
            json_callback: valid_jsonp_callback(&platform.get_param_blank("callback"))
                .unwrap_or_default()
                .to_string(),
            json_sparse: platform.has_param("sparse"),
            json_pretty: platform.has_param("json-pretty"),
            giu: platform.has_param("giu"),
        };
        ret.show_wikidata_item = ret.wdi == "any" || ret.wdi == "with";
        Ok(ret)
    }

    /// Test-only constructor that injects a custom `NamespaceContext`.
    /// All boolean knobs default to `false` (matching a fresh
    /// no-features render); mutate via the existing `*_mut` accessors
    /// for tests that need them flipped.
    #[cfg(test)]
    pub fn for_tests(wiki: &str, ns: Arc<dyn NamespaceContext>) -> Self {
        Self {
            wiki: wiki.to_string(),
            file_data: false,
            file_usage: false,
            thumbnails_in_wiki_output: false,
            wikitext_no_pipe: false,
            image_size: DEFAULT_IMAGE_SIZE,
            wdi: String::new(),
            show_wikidata_item: false,
            is_wikidata: wiki == "wikidatawiki",
            add_coordinates: false,
            add_image: false,
            add_defaultsort: false,
            add_disambiguation: false,
            add_incoming_links: false,
            add_sitelinks: false,
            do_output_redlinks: false,
            use_autolist: false,
            autolist_creator_mode: false,
            autolist_wiki_server: AUTOLIST_WIKIDATA.to_string(),
            ns,
            state: Arc::new(AppState::default()),
            row_number: 0,
            json_output_compatability: "catscan".to_string(),
            json_callback: String::new(),
            json_sparse: false,
            json_pretty: false,
            giu: false,
        }
    }

    /// Test-only constructor with an explicit `AppState`, for tests whose
    /// output depends on the site matrix (e.g. wikilinks resolved through
    /// [`Self::state`]'s `SiteMatrix`).
    #[cfg(test)]
    pub fn for_tests_with_state(
        wiki: &str,
        ns: Arc<dyn NamespaceContext>,
        state: Arc<AppState>,
    ) -> Self {
        Self {
            state,
            ..Self::for_tests(wiki, ns)
        }
    }

    pub const fn show_wikidata_item(&self) -> bool {
        self.show_wikidata_item
    }

    pub const fn file_data(&self) -> bool {
        self.file_data
    }

    pub const fn do_output_redlinks(&self) -> bool {
        self.do_output_redlinks
    }

    pub const fn row_number_mut(&mut self) -> &mut usize {
        &mut self.row_number
    }

    pub const fn thumbnails_in_wiki_output(&self) -> bool {
        self.thumbnails_in_wiki_output
    }

    pub const fn wikitext_no_pipe(&self) -> bool {
        self.wikitext_no_pipe
    }

    pub const fn image_size(&self) -> u32 {
        self.image_size
    }

    pub fn ns(&self) -> &dyn NamespaceContext {
        self.ns.as_ref()
    }

    pub const fn is_wikidata(&self) -> bool {
        self.is_wikidata
    }

    pub const fn use_autolist_mut(&mut self) -> &mut bool {
        &mut self.use_autolist
    }

    pub const fn use_autolist(&self) -> bool {
        self.use_autolist
    }

    pub const fn autolist_creator_mode_mut(&mut self) -> &mut bool {
        &mut self.autolist_creator_mode
    }

    pub fn autolist_wiki_server(&self) -> &str {
        &self.autolist_wiki_server
    }

    pub fn set_autolist_wiki_server(&mut self, autolist_wiki_server: &str) {
        self.autolist_wiki_server = autolist_wiki_server.to_string();
    }

    pub const fn row_number(&self) -> usize {
        self.row_number
    }

    pub fn state(&self) -> &AppState {
        &self.state
    }

    pub fn wiki(&self) -> &str {
        &self.wiki
    }

    pub const fn autolist_creator_mode(&self) -> bool {
        self.autolist_creator_mode
    }

    pub const fn json_pretty(&self) -> bool {
        self.json_pretty
    }

    pub const fn file_usage(&self) -> bool {
        self.file_usage
    }

    pub const fn giu(&self) -> bool {
        self.giu
    }

    pub const fn set_json_sparse(&mut self, json_sparse: bool) {
        self.json_sparse = json_sparse;
    }

    pub const fn set_file_usage(&mut self, file_usage: bool) {
        self.file_usage = file_usage;
    }

    pub fn json_output_compatability(&self) -> &str {
        &self.json_output_compatability
    }

    pub fn json_callback(&self) -> &str {
        &self.json_callback
    }

    /// Test-only setter for the wikitext trailing-pipe option.
    #[cfg(test)]
    pub const fn set_wikitext_no_pipe(&mut self, value: bool) {
        self.wikitext_no_pipe = value;
    }

    /// Test-only setter for the validated JSONP callback name.
    #[cfg(test)]
    pub fn set_json_callback(&mut self, callback: &str) {
        self.json_callback = callback.to_string();
    }

    pub const fn json_sparse(&self) -> bool {
        self.json_sparse
    }

    pub const fn add_image(&self) -> bool {
        self.add_image
    }

    pub const fn add_coordinates(&self) -> bool {
        self.add_coordinates
    }

    pub const fn add_defaultsort(&self) -> bool {
        self.add_defaultsort
    }

    pub const fn add_disambiguation(&self) -> bool {
        self.add_disambiguation
    }

    pub const fn add_incoming_links(&self) -> bool {
        self.add_incoming_links
    }

    pub const fn add_sitelinks(&self) -> bool {
        self.add_sitelinks
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_size_defaults_when_missing_or_invalid() {
        assert_eq!(parse_image_size(""), DEFAULT_IMAGE_SIZE);
        assert_eq!(parse_image_size("  "), DEFAULT_IMAGE_SIZE);
        assert_eq!(parse_image_size("wide"), DEFAULT_IMAGE_SIZE);
        assert_eq!(parse_image_size("-5"), DEFAULT_IMAGE_SIZE);
    }

    #[test]
    fn image_size_is_clamped() {
        assert_eq!(parse_image_size("250"), 250);
        assert_eq!(parse_image_size("1"), MIN_IMAGE_SIZE);
        assert_eq!(parse_image_size("99999"), MAX_IMAGE_SIZE);
    }
}
