use crate::content_type::ContentType;
use crate::pagelist_entry::PageListEntry;
use crate::platform::{MyResponse, Platform};
use crate::render::params::RenderParams;
use crate::render::{AUTOLIST_COMMONS, AUTOLIST_WIKIDATA, Render};
use anyhow::Result;
use async_trait::async_trait;
use http::StatusCode;
use std::time::{SystemTime, UNIX_EPOCH};
use wikimisc::commons;
use wikimisc::escape;
use wikimisc::mediawiki::title::Title;

static MAX_HTML_RESULTS: usize = 10000;

/// Renders HTML
#[derive(Clone, Copy, Debug)]
pub struct RenderHTML;

#[async_trait]
impl Render for RenderHTML {
    async fn response(
        &self,
        platform: &Platform,
        wiki: &str,
        mut entries: Vec<PageListEntry>,
    ) -> Result<MyResponse> {
        let mut params = RenderParams::new(platform, wiki).await?;
        let mut rows = vec![];

        rows.push("<hr/>".to_string());
        // `wiki` is a resolved db name today, but it lands in a JS string
        // literal: escape it so no future caller can break out.
        rows.push("<script>var output_wiki='".to_string() + &escape::html(wiki) + "';</script>");

        /*
        // TODO
        for ( auto a:platform->errors ) {
            ret += "<div class='alert alert-danger' role='alert'>" + a + "</div>" ;
        }
        */

        // Wikidata edit box?
        if params.do_output_redlinks() {
            // No autolist box for redlinks output.
        } else if wiki != "wikidatawiki" && platform.get_param_blank("wikidata_item") == "without" {
            rows.push("<div id='autolist_box' mode='creator'></div>".to_string());
            *params.use_autolist_mut() = true;
            *params.autolist_creator_mode_mut() = true;
        } else if wiki == "wikidatawiki" {
            rows.push("<div id='autolist_box' mode='autolist'></div>".to_string());
            *params.use_autolist_mut() = true;
        } else if wiki == "commonswiki" && entries.iter().all(|e| e.title().namespace_id() == 6) {
            // If it's Commons, and all results are files
            rows.push("<div id='autolist_box' mode='autolist'></div>".to_string());
            *params.use_autolist_mut() = true;
            params.set_autolist_wiki_server(AUTOLIST_COMMONS);
        }

        if params.use_autolist() {
            rows.push(format!(
                "<script>\nvar autolist_wiki_server='{}';\n</script>",
                params.autolist_wiki_server()
            ));
        }

        // Gallery?
        let only_files = entries
            .iter()
            .any(|entry| entry.title().namespace_id() == 6);
        if only_files
            && (!params.use_autolist() || params.autolist_wiki_server() == AUTOLIST_COMMONS)
        {
            // Keep the selected view in the permalink/URL: a saved query that
            // used thumbnails should reopen in thumbnails (issue #105).
            let thumbnails = platform.get_param_blank("results_mode") == "thumbnails";
            let (titles_checked, thumbnails_checked, titles_active, thumbnails_active) =
                if thumbnails {
                    ("", " checked", "", " active")
                } else {
                    (" checked", "", " active", "")
                };
            rows.push( "<div id='file_results' style='float:right;clear:right;' class='btn-group' data-toggle='buttons'>".to_string());
            rows.push(format!("<label class='btn btn-light{titles_active}'><input type='radio'{titles_checked} name='results_mode' value='titles' autocomplete='off' /><span tt='show_titles'></span></label>"));
            rows.push(format!("<label class='btn btn-light{thumbnails_active}'><input type='radio'{thumbnails_checked} name='results_mode' value='thumbnails' autocomplete='off' /><span tt='show_thumbnails'></span></label>"));
            rows.push("</div>".to_string());
        }

        rows.push(format!(
            "<h2><a name='results'></a><span id='num_results' num='{}'></span></h2>",
            entries.len()
        ));

        for warning in platform.warnings()? {
            rows.push(format!(
                "<div class='alert alert-warning' style='clear:both'>{warning}</div>"
            ));
        }

        let header = self.get_initial_columns(&params);
        rows.push("<div style='clear:both;overflow:auto'>".to_string());
        rows.push(self.get_table_header(&header, &params));
        rows.push("<tbody>".to_string());

        let header: Vec<(String, String)> = header
            .iter()
            .map(|x| (x.to_string(), x.to_string()))
            .collect();

        let entries_len = entries.len();
        let mut output = rows.join("\n");
        entries.drain(..).for_each(|entry| {
            if params.row_number() < MAX_HTML_RESULTS {
                *params.row_number_mut() += 1;
                let row = self.row_from_entry(&entry, &header, &params, platform);
                let row = Self::render_html_row(&row, &header);
                output += &row;
            }
        });

        let mut new_rows = vec![];
        new_rows.push("</tbody></table></div>".to_string());

        if entries_len > MAX_HTML_RESULTS {
            new_rows.push( format!("<div class='alert alert-warning' style='clear:both'>Only the first {MAX_HTML_RESULTS} results are shown in HTML, so as to not crash your browser; other formats will have complete results.</div>") );
        }

        if let Some(duration) = platform.query_time() {
            let seconds = (duration.as_millis() as f32) / 1000_f32;
            new_rows.push(format!(
                "<div style='font-size:8pt' id='query_length' sec='{seconds}'></div>"
            ));
        }
        new_rows.push("<script src='autolist.js'></script>".to_string());
        output += &new_rows.join("\n");
        let interface_language = platform.get_param_default("interface_language", "en");
        let state = platform.state();
        let html = state.get_main_page(&interface_language);
        let html = html.replace(
            "<!--querystring-->",
            &escape::html(&platform.form_parameters().to_string()),
        );
        let mut html = html.replace("<!--output-->", &output);
        if let Some(psid) = platform.psid {
            let psid_string = format!("<span name='psid' style='display:none'>{psid}</span>");
            html = html.replace("<!--psid-->", &psid_string);
        };

        Ok(MyResponse {
            s: html,
            content_type: ContentType::HTML,
            status: StatusCode::OK,
        })
    }

    fn render_cell_title(&self, entry: &PageListEntry, params: &RenderParams) -> String {
        Self::render_wikilink(
            WikilinkArgs {
                title: entry.title(),
                wiki: params.wiki(),
                alt_label: &entry.get_wikidata_label(),
                is_page_link: true,
                wikidata_description: &entry.get_wikidata_description(),
                is_redlink: entry.redlink_count().is_some(),
            },
            params,
        )
    }
    fn render_cell_wikidata_item(&self, entry: &PageListEntry, params: &RenderParams) -> String {
        match entry.get_wikidata_item() {
            Some(q) => Self::render_wikilink(
                WikilinkArgs {
                    title: &Title::new(&q, 0),
                    wiki: "wikidatawiki",
                    alt_label: &None,
                    is_page_link: false,
                    wikidata_description: &entry.get_wikidata_description(),
                    is_redlink: entry.redlink_count().is_some(),
                },
                params,
            ),
            None => String::new(),
        }
    }
    fn render_user_name(&self, user: &str, params: &RenderParams) -> String {
        let title = Title::new(user, 2);
        Self::render_wikilink(
            WikilinkArgs {
                title: &title,
                wiki: params.wiki(),
                alt_label: &None,
                is_page_link: false,
                wikidata_description: &None,
                is_redlink: false,
            },
            params,
        )
    }
    fn render_cell_image(&self, image: &Option<String>, params: &RenderParams) -> String {
        match image {
            Some(img) => {
                let server_url = match params
                    .state()
                    .site_matrix()
                    .get_server_url_for_wiki(params.wiki())
                {
                    Ok(url) => url,
                    _ => return String::new(),
                };
                let url = format!("{}/wiki/File:{}", server_url, super::escape_attribute(img));
                let width = params.image_size();
                let src = commons::redirect_file_url(&server_url, img, Some(width));
                format!(
                    "<div class='card thumbcard' style='max-height:{width}px'><a target='_blank' href='{url}'><img class='card-img thumbcard-img' style='max-height:{width}px' src='{src}' loading='lazy' /></a></div>"
                )
            }
            None => String::new(),
        }
    }
    fn render_cell_namespace(&self, entry: &PageListEntry, params: &RenderParams) -> String {
        let namespace_name = params
            .ns()
            .local_namespace_name(entry.title().namespace_id())
            .unwrap_or("UNKNOWN NAMESPACE")
            .to_string();
        if namespace_name.is_empty() {
            "<span tt='namespace_0'>Article</span>".to_string()
        } else {
            // Namespace names come from the wiki's site info; escape them so
            // an unexpected name can't inject markup.
            escape::html(&namespace_name).to_string()
        }
    }

    /// Plain-text cells (`defaultsort`, timestamps, file metadata) hold raw
    /// wiki content and must not be able to inject markup.
    fn escape_text(&self, s: String) -> String {
        escape::html(&s).to_string()
    }

    fn render_cell_fileusage(&self, entry: &PageListEntry, params: &RenderParams) -> String {
        match &entry.get_file_info() {
            Some(fi) => {
                let mut rows: Vec<String> = vec![];
                for fu in &fi.file_usage {
                    let html = "<div class='fileusage'>".to_string()
                        + &escape::html(fu.wiki())
                        + ":"
                        + &Self::render_wikilink(
                            WikilinkArgs {
                                title: fu.title(),
                                wiki: fu.wiki(),
                                alt_label: &None,
                                is_page_link: false,
                                wikidata_description: &entry.get_wikidata_description(),
                                is_redlink: entry.redlink_count().is_some(),
                            },
                            params,
                        )
                        + "</div>";
                    rows.push(html);
                }
                rows.join("\n")
            }
            None => String::new(),
        }
    }

    fn render_coordinates(&self, entry: &PageListEntry, _params: &RenderParams) -> String {
        match &entry.get_coordinates() {
            Some(coords) => {
                let lang = "en"; // TODO
                let mut url = format!(
                    "https://geohack.toolforge.org/geohack.php?language={}&params=",
                    lang
                );
                if coords.lat < 0.0 {
                    url += &format!("{}_S_", -coords.lat);
                } else {
                    url += &format!("{}_N_", coords.lat);
                };
                if coords.lon < 0.0 {
                    url += &format!("{}_W_", -coords.lon);
                } else {
                    url += &format!("{}_E_", coords.lon);
                };
                url += "globe:earth";
                format!(
                    "<a class='smaller' target='_blank' href='{}'>{}/{}</a>",
                    url, coords.lat, coords.lon
                )
            }
            None => String::new(),
        }
    }

    fn render_cell_checkbox(
        &self,
        entry: &PageListEntry,
        params: &RenderParams,
        platform: &Platform,
    ) -> String {
        let mut q = String::new();
        let checked: &str;
        if params.autolist_creator_mode() {
            // Preselect exactly those pages whose full title has no label or
            // alias yet. Titles with parentheses used to be skipped
            // unconditionally, which hid valid candidates (issue #108).
            if platform.label_exists(entry.title().pretty()) {
                checked = "";
            } else {
                checked = "checked";
            }
            q = match SystemTime::now().duration_since(UNIX_EPOCH) {
                Ok(since) => format!("create_item_{}_{}", params.row_number(), since.as_micros()),
                _ => String::new(),
            }
        } else {
            if params.autolist_wiki_server() == AUTOLIST_COMMONS {
                q = match entry.page_id() {
                    Some(id) => id.to_string(),
                    None => String::new(),
                }
            } else if params.autolist_wiki_server() == AUTOLIST_WIKIDATA {
                q = entry.title().pretty().to_string();
                if q.is_empty() {
                    return String::new();
                }
                q.remove(0);
            } else {
                // TODO paranoia
            }
            checked = "checked";
        };
        // `q` is a title or an internal id today, but it lands in an
        // attribute value; escape it so a future caller cannot inject markup.
        let q = escape::html(&q);
        format!(
            "<input type='checkbox' class='qcb' q='{q}' id='autolist_checkbox_{q}' {checked} />"
        )
    }
}

/// Bundles the six knobs `render_wikilink` used to take as positional
/// arguments. Keeping them in one struct makes the call sites readable
/// (named fields instead of a wall of positional values) and lets the
/// function signature stay within clippy's `too_many_arguments` limit.
struct WikilinkArgs<'a> {
    title: &'a Title,
    wiki: &'a str,
    alt_label: &'a Option<String>,
    is_page_link: bool,
    wikidata_description: &'a Option<String>,
    is_redlink: bool,
}

impl RenderHTML {
    pub fn new() -> Box<Self> {
        Box::new(Self {})
    }

    fn render_wikilink(link: WikilinkArgs<'_>, params: &RenderParams) -> String {
        let WikilinkArgs {
            title,
            wiki,
            alt_label,
            is_page_link,
            wikidata_description,
            is_redlink,
        } = link;
        let server = match params.state().site_matrix().get_server_url_for_wiki(wiki) {
            Ok(url) => url,
            Err(_e) => return String::new(),
        };
        let full_title = match params.ns().full_with_underscores(title) {
            Some(ft) => ft,
            None => format!("{title:?}"),
        };
        let full_title_pretty = match params.ns().full_pretty(title) {
            Some(ft) => ft,
            None => format!("{title:?}"),
        };
        let url = server + "/wiki/" + &super::escape_attribute(&full_title);
        // Link labels and titles arrive as plain text from the API, so they
        // are escaped for the anchor's text content. Wikidata labels are
        // editor-controlled and legally contain `<`/`>` (e.g. chemical
        // names such as `alpha-D-Gal-(1->6)-…`), so this is not theoretical.
        let label = match alt_label {
            Some(label) => escape::html(label),
            None => match is_page_link {
                true => escape::html(title.pretty()),
                false => escape::html(&full_title_pretty),
            },
        };
        let mut ret = "<a".to_string();
        if is_redlink {
            ret += " class='redlink'";
        } else if is_page_link {
            ret += " class='pagelink'";
        }
        ret += &(" target='_blank' href='".to_string() + &url + "'>" + &label + "</a>");

        // TODO properties?
        if is_page_link && wiki == "wikidatawiki" && title.namespace_id() == 0 {
            ret += &format!(
                "&nbsp;<small><tt>[{}]</tt></small>",
                escape::html(title.pretty())
            );
            if let Some(desc) = &wikidata_description {
                ret += &format!("<div class='smaller'>{}</div>", escape::html(desc));
            }
        }
        ret
    }

    fn render_html_row(row: &[String], header: &[(String, String)]) -> String {
        let mut ret = "<tr>".to_string();
        for (col_num, item) in row.iter().enumerate() {
            let header_key = match header.get(col_num) {
                Some(x) => x.0.to_string(),
                None => "UNKNOWN".to_string(),
            };
            let class_name = match header_key.as_str() {
                "number" | "page_id" | "timestamp" | "size" => "text-right text-monospace",
                "title" => "link_container",
                _ => "",
            };
            if class_name.is_empty() {
                ret += "<td>";
            } else {
                ret += "<td class='";
                ret += class_name;
                ret += "'>";
            }
            // Already format-ready markup: either produced by a `render_*`
            // method or escaped by `escape_text` in `row_from_entry`.
            ret += item;
            ret += "</td>";
        }
        ret += "</tr>";
        ret
    }

    fn get_table_header(&self, columns: &[&str], _params: &RenderParams) -> String {
        let mut ret = "<table class='table table-sm table-striped' id='main_table'>".to_string();
        ret += "<thead><tr>";
        let fdk = self.file_data_keys();
        for col in columns {
            let col = col.to_string();
            let x = match col.as_str() {
                "checkbox" => "<th></th>".to_string(),
                "number" => "<th class='text-right text-monospace'>#</th>".to_string(),
                "image" => "<th tt='h_image'></th>".to_string(),
                "title" => "<th class='text-nowrap' tt='h_title'></th>".to_string(),
                "page_id" => "<th class='text-nowrap' tt='h_id'></th>".to_string(),
                "namespace" => "<th class='text-nowrap' tt='h_namespace'></th>".to_string(),
                "linknumber" => "<th tt='link_number'></th>".to_string(),
                "redlink_count" => "<th tt='link_number'></th>".to_string(),
                "size" => "<th class='text-nowrap' tt='h_len'></th>".to_string(),
                "timestamp" => "<th class='text-nowrap' tt='h_touched'></th>".to_string(),
                "wikidata_item" => "<th tt='h_wikidata'></th>".to_string(),
                "coordinates" => "<th tt='h_coordinates'></th>".to_string(),
                "defaultsort" => {
                    "<th tt='h_defaultsort' style='white-space: nowrap;'></th>".to_string()
                }
                "disambiguation" => "<th tt='h_disambiguation'></th>".to_string(),
                "incoming_links" => "<th tt='h_incoming_links'></th>".to_string(),
                "sitelinks" => "<th tt='h_sitelinks'></th>".to_string(),
                "fileusage" => "<th tt='file_usage_data'></th>".to_string(),
                other => {
                    // File data etc.
                    if fdk.contains(&other) {
                        format!("<th tt='h_{}'></th>", other)
                    } else {
                        format!("<th>UNKNOWN:'{}'</th>", escape::html(other))
                    }
                }
            };
            ret += &x.to_string();
        }
        ret += "</tr></thead>";
        ret
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app_state::AppState;
    use crate::test_support::StubNamespaceContext;
    use std::sync::Arc;
    use wikimisc::site_matrix::SiteMatrix;

    fn params() -> RenderParams {
        RenderParams::for_tests("metawiki", Arc::new(StubNamespaceContext::enwiki()))
    }

    /// `AppState::default()` carries an empty site matrix, so links to
    /// `wikidatawiki` would not resolve in tests; give it a minimal one.
    fn wikidata_params() -> RenderParams {
        let matrix = SiteMatrix::from_value(
            serde_json::json!({
                "sitematrix": {
                    "0": {
                        "site": [{"dbname": "wikidatawiki", "url": "https://www.wikidata.org"}]
                    }
                }
            }),
            None,
        );
        RenderParams::for_tests_with_state(
            "wikidatawiki",
            Arc::new(StubNamespaceContext::enwiki()),
            Arc::new(AppState::for_test_with_site_matrix(matrix)),
        )
    }

    fn wikilink(title: &Title, label: &Option<String>, desc: &Option<String>) -> String {
        RenderHTML::render_wikilink(
            WikilinkArgs {
                title,
                wiki: "metawiki",
                alt_label: label,
                is_page_link: true,
                wikidata_description: desc,
                is_redlink: false,
            },
            &params(),
        )
    }

    #[test]
    fn test_render_cell_image_links_file_and_thumbnail() {
        // `metawiki` resolves without a loaded site matrix.
        let params = params();
        let cell = RenderHTML.render_cell_image(&Some("Foo_bar.jpg".to_string()), &params);
        assert!(
            cell.contains("href='https://meta.wikimedia.org/wiki/File:Foo%5Fbar%2Ejpg'"),
            "{cell}"
        );
        assert!(
            cell.contains(
                "src='https://meta.wikimedia.org/wiki/Special:Redirect/file/Foo_bar.jpg?width=120'"
            ),
            "{cell}"
        );
    }

    #[test]
    fn creator_checkbox_preselects_parenthesized_title_without_label() {
        let platform = crate::test_support::make_platform(vec![]);
        let mut params = params();
        *params.autolist_creator_mode_mut() = true;
        let entry = PageListEntry::new(Title::new("Вулиця Шараневича (Львів)", 0));
        let html = RenderHTML.render_cell_checkbox(&entry, &params, &platform);
        assert!(html.contains("checked"), "{html}");
    }

    #[test]
    fn checkbox_escapes_the_attribute_value() {
        let platform = crate::test_support::make_platform(vec![]);
        let entry = PageListEntry::new(Title::new("Q\" onmouseover=\"alert(1)", 0));
        let html = RenderHTML.render_cell_checkbox(&entry, &params(), &platform);
        assert!(!html.contains("\" onmouseover="), "{html}");
        assert!(html.contains("&quot; onmouseover=&quot;alert(1)"), "{html}");
    }

    #[test]
    fn test_render_cell_image_without_image_is_empty() {
        assert_eq!(RenderHTML.render_cell_image(&None, &params()), "");
    }

    /// Wikidata labels are plain text and may contain `<`/`>` (e.g. chemical
    /// names such as `alpha-D-Gal-(1->6)-…`), so they must be escaped before
    /// they become anchor text.
    #[test]
    fn test_render_wikilink_escapes_label() {
        let html = wikilink(
            &Title::new("Some_page", 0),
            &Some("<img src=x onerror=alert(1)>".to_string()),
            &None,
        );
        assert!(
            html.contains("&lt;img src=x onerror=alert(1)&gt;</a>"),
            "{html}"
        );
        assert!(!html.contains("<img"), "{html}");
    }

    #[test]
    fn test_render_wikilink_escapes_default_title() {
        let html = wikilink(&Title::new("Some_page", 0), &None, &None);
        assert!(html.contains(">Some page</a>"), "{html}");
    }

    /// Descriptions are arbitrary Wikidata text (readable by anyone with an
    /// account), rendered in their own `<div>`.
    #[test]
    fn test_render_wikilink_escapes_wikidata_description() {
        let html = RenderHTML::render_wikilink(
            WikilinkArgs {
                title: &Title::new("Q42", 0),
                wiki: "wikidatawiki",
                alt_label: &None,
                is_page_link: true,
                wikidata_description: &Some("<script>alert('x')</script>".to_string()),
                is_redlink: false,
            },
            &wikidata_params(),
        );
        assert!(
            html.contains(
                "<div class='smaller'>&lt;script&gt;alert(&#39;x&#39;)&lt;/script&gt;</div>"
            ),
            "{html}"
        );
    }

    /// `defaultsort` comes from `{{DEFAULTSORT:…}}` in page content, i.e. it is
    /// fully editor-controlled.
    #[test]
    fn test_defaultsort_cell_is_escaped() {
        let mut entry = PageListEntry::new(Title::new("Some_page", 0));
        entry.set_defaultsort(Some("<script>alert(1)</script>".to_string()));
        let header = vec![("defaultsort".to_string(), "defaultsort".to_string())];
        let row = RenderHTML.row_from_entry(
            &entry,
            &header,
            &params(),
            &crate::test_support::make_platform(vec![]),
        );
        assert_eq!(row, vec!["&lt;script&gt;alert(1)&lt;/script&gt;"]);
    }

    /// Formats that emit plain text must not HTML-escape their cells.
    #[test]
    fn test_escape_text_is_identity_for_plaintext_formats() {
        let tsv = crate::render::tsv::RenderTSV::new("\t");
        assert_eq!(tsv.escape_text("<b>".to_string()), "<b>");
        assert_eq!(RenderHTML.escape_text("<b>".to_string()), "&lt;b&gt;");
    }
}
