use schemars::JsonSchema;
use serde::Deserialize;

use crate::connectors::logbroker::{LogbrokerAuthConfig, LogbrokerDriver};
use crate::parsers::ParserConfig;

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LogbrokerTopicConfig {
    #[schemars(title = "Topic path")]
    pub path: String,

    /// Explicit transport path; `path` remains the logical topic in records.
    #[serde(default)]
    pub read_path: Option<String>,

    #[serde(default)]
    #[schemars(
        title = "Partition IDs",
        description = "Partitions to read; leave empty to let YDB Topic assign every partition dynamically",
        extend("x-ui" = { "widget": "partition_ranges" })
    )]
    pub partitions: Vec<i64>,
}

#[derive(Debug, Clone, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct LogbrokerSourceConfig {
    pub host: String,

    pub port: u16,

    #[serde(default = "default_database")]
    pub database: String,

    #[schemars(extend("x-ui" = { "control_width": "auth" }))]
    pub auth: LogbrokerAuthConfig,

    #[schemars(extend("x-ui" = { "widget": "compact_array", "item_label": "topic" }))]
    pub topics: Vec<LogbrokerTopicConfig>,

    pub consumer_name: String,

    #[schemars(title = "Driver", extend("x-ui" = { "section": "advanced" }))]
    pub driver: LogbrokerDriver,

    #[schemars(default = "default_trusted_plaintext", extend("x-ui" = { "widget": "hidden" }))]
    pub trusted_plaintext: bool,

    #[serde(default)]
    #[schemars(
        title = "Allow TTL rewind",
        description = "Continue from the oldest retained message when committed offsets have expired",
        extend("x-ui" = { "section": "advanced" })
    )]
    pub allow_ttl_rewind: bool,

    #[schemars(
        with = "crate::parsers::config::ParserSchema",
        extend("x-ui" = { "widget": "parser" })
    )]
    pub parser: ParserConfig,

    /// Read buffer for the YDB driver. Keep the default when using `PQv1`.
    #[serde(default = "default_read_buffer_bytes")]
    #[schemars(extend("x-ui" = { "section": "performance", "widget": "byte_size" }))]
    pub read_buffer_bytes: usize,

    /// Parallel decompression across `PQv1` partition sessions. Keep the default
    /// when using the YDB driver; one partition is still decoded sequentially.
    #[serde(default = "default_pqv1_decompression_concurrency")]
    #[schemars(extend("x-ui" = { "section": "performance" }))]
    pub pqv1_decompression_concurrency: usize,

    #[serde(default)]
    #[schemars(extend("x-ui" = { "widget": "hidden" }))]
    pub pqv1_discard_before_decompression: bool,
}

#[derive(Debug, Deserialize)]
pub struct LogbrokerSourceConnectionConfig {
    pub host: String,

    pub port: u16,

    #[serde(default = "default_database")]
    pub database: String,

    pub topics: Vec<LogbrokerTopicConfig>,

    pub consumer_name: String,

    pub auth: LogbrokerAuthConfig,

    pub driver: LogbrokerDriver,

    pub trusted_plaintext: bool,

    #[serde(default = "default_read_buffer_bytes")]
    pub read_buffer_bytes: usize,
}

#[derive(Deserialize)]
pub struct LogbrokerSourceCheckConfig {
    pub host: String,

    pub port: u16,

    #[serde(default = "default_database")]
    pub database: String,

    pub auth: LogbrokerAuthConfig,

    #[serde(default)]
    pub topics: Vec<LogbrokerTopicConfig>,

    #[serde(default)]
    pub consumer_name: String,

    #[serde(default)]
    pub driver: Option<LogbrokerDriver>,

    #[serde(default)]
    pub trusted_plaintext: bool,

    #[serde(default = "default_read_buffer_bytes")]
    pub read_buffer_bytes: usize,
}

pub(super) const fn default_read_buffer_bytes() -> usize {
    1_048_576
}

pub(super) const fn default_pqv1_decompression_concurrency() -> usize {
    4
}

const fn default_trusted_plaintext() -> bool {
    true
}

fn default_database() -> String { "/Root".to_owned() }

impl LogbrokerTopicConfig {
    pub(super) fn wire_path(&self) -> &str {
        super::source::canonical_topic_path(self.read_path.as_deref().unwrap_or(&self.path))
    }

    pub(super) fn matches_wire_path(&self, database: &str, assigned: &str) -> bool {
        let assigned = super::source::canonical_topic_path(assigned);
        assigned == self.wire_path() || assigned == format!("{}/{}", database.trim_matches('/'), self.wire_path())
    }
}
