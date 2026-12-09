#![type_length_limit = "4276799"]
#![forbid(unsafe_code)]
#![warn(
    clippy::cognitive_complexity,
    clippy::dbg_macro,
    clippy::debug_assert_with_mut_call,
    clippy::doc_link_with_quotes,
    clippy::doc_markdown,
    clippy::empty_line_after_outer_attr,
    clippy::empty_structs_with_brackets,
    clippy::float_cmp,
    clippy::float_cmp_const,
    clippy::float_equality_without_abs,
    keyword_idents,
    clippy::missing_const_for_fn,
    missing_copy_implementations,
    missing_debug_implementations,
    // clippy::missing_errors_doc,
    // clippy::missing_panics_doc,

    non_ascii_idents,
    noop_method_call,
    // clippy::option_if_let_else,
    clippy::print_stderr,
    // clippy::print_stdout,
    clippy::semicolon_if_nothing_returned,
    clippy::unseparated_literal_suffix,
    clippy::shadow_unrelated,
    clippy::similar_names,
    clippy::suspicious_operation_groupings,
    unused_crate_dependencies,
    unused_extern_crates,
    unused_import_braces,
    clippy::unused_self,
    clippy::use_debug,
    clippy::used_underscore_binding,
    clippy::useless_let_if_seq,
    clippy::wildcard_dependencies,
    clippy::wildcard_imports
)]

#[macro_use]
extern crate serde_json;

pub mod app_state;
pub mod combination;
pub mod command_line;
pub mod config;
pub mod content_type;
pub mod database_manager;
pub mod datasource;
pub mod form_parameters;
pub mod key_set;
pub mod pagelist;
pub mod pagelist_entry;
pub mod platform;
pub mod query_context;
pub mod render;
pub mod telemetry;
pub mod wdfist;
pub mod webserver;

#[cfg(test)]
pub(crate) mod test_support;

// The binary's global allocator (enabled by the `jemalloc` feature).
#[cfg(feature = "jemalloc")]
use tikv_jemallocator as _;

/// Lift the soft open-file limit as far as the hard limit allows. Every
/// queued request, replica connection and TLS client holds a descriptor;
/// the inherited default of 1024 was exhausted in production, at which
/// point both `accept()` and `reqwest::Client::builder()` ("builder error")
/// fail for everyone.
pub fn raise_open_file_limit() {
    match rlimit::increase_nofile_limit(u64::MAX) {
        Ok(limit) => tracing::info!("Open-file limit is now {limit}"),
        Err(e) => tracing::warn!("Could not raise the open-file limit: {e}"),
    }
}
