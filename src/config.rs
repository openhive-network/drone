use sequence_trie::SequenceTrie;
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::fs;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum TtlValue {
    /// Never cache the response
    NoCache,
    /// Cache the response forever
    NoExpire,
    /// If irreversible, cache forever.  Otherwise, cache for 9 seconds.  For `get_block_range`, a
    /// range that ends above the last irreversible block is cached per head block (see
    /// `DroneConfig::head_scoped_expiry_ms`)
    ExpireIfReversible,
    /// For `get_account_history`: cache for `fixed_seconds` if the page is complete and
    /// irreversible (see `account_history::classify_page`).  Otherwise, cache for the fallback
    /// number of seconds
    ExpireIfReversibleHistory {
        fallback_seconds: u32,
        fixed_seconds: u32,
    },
    /// Expect the upstream server to tell us how long to cache via a `Cache-Control: max-age=`  HTTP header
    HonorUpstreamCacheControl,
    /// Cache response for a fixed amount of time
    DurationInSeconds(u32),
}

fn default_to_true() -> bool {
    true
}
fn default_metrics_path() -> String {
    "/metrics".to_string()
}
fn default_metrics_namespace() -> String {
    "drone".to_string()
}
fn default_access_log_format() -> String {
    "simple".to_string()
}
fn default_empty_string() -> String {
    String::new()
}
fn default_client_cost_top_networks() -> usize {
    20
}
fn default_client_cost_window_seconds() -> u64 {
    300
}
fn default_stream_min_bytes() -> u64 {
    1 << 20
}
fn default_head_poll_interval_ms() -> u64 {
    500
}
fn default_head_scoped_expiry_ms() -> u64 {
    3000
}

#[derive(Clone, Deserialize, Debug)]
#[serde()]
pub struct DroneConfig {
    /// the port to listen on
    pub port: u16,

    /// the endpoint (usually an IP like 0.0.0.0, but can be a hostname if you're weird)
    pub hostname: String,

    //cache_initial_capacity: Option<u64>, // <- not sure we have any use for this
    /// initial cache capacity, roughly the max size in bytes
    pub cache_max_capacity: u64,

    /// String used to identify this software, returned in the response for / and /health endpoints
    pub operator_message: String,

    /// number of threads used for connections between drone and the backends
    pub middleware_connection_threads: usize,

    /// whether to add cors headers
    #[serde(default = "default_to_true")]
    pub add_cors_headers: bool,

    /// whether to add jussi debugging headers for analysis scripts to parse
    #[serde(default)]
    pub add_jussi_headers: bool,

    /// access log format: "simple" (human-readable) or "json" (detailed, stats.py compatible)
    #[serde(default = "default_access_log_format")]
    pub access_log_format: String,

    /// optional file path for JSON access logs (empty string = disabled)
    #[serde(default = "default_empty_string")]
    pub access_log_file: String,

    /// whether to flush access log file after every line (default: false, uses buffered writes with periodic flush)
    #[serde(default)]
    pub access_log_flush_every_line: bool,

    /// whether to trust the `X-Forwarded-For` header for the real client IP. Enable this only
    /// when drone runs behind a reverse proxy that appends to it (e.g. Caddy/HAProxy). When
    /// enabled and `CF-Connecting-IP` is not believed, the client IP is the right-most address of
    /// `X-Forwarded-For` that is not one of `trusted_proxies`, so entries the client wrote
    /// itself are ignored. Default: false.
    #[serde(default)]
    pub trust_forwarded_for: bool,

    /// whether to take the client IP from the `CF-Connecting-IP` header (set by Cloudflare).
    /// It is believed only from a peer listed in `trusted_proxies` (an empty list trusts none),
    /// takes precedence over `X-Forwarded-For`, and is ignored when it is not an address.
    /// Default: false.
    #[serde(default)]
    pub trust_cf_connecting_ip: bool,

    /// the reverse proxies (CIDR, e.g. `10.0.0.0/8`, or a single address) whose
    /// `X-Forwarded-For` entries are believed when `trust_forwarded_for` is set, and whose
    /// `CF-Connecting-IP` is believed when `trust_cf_connecting_ip` is set.  When set, a
    /// connection from a peer outside the list has its `X-Forwarded-For` ignored.  Empty (the
    /// default) trusts only the connecting peer for `X-Forwarded-For` (one proxy hop) and no
    /// peer for `CF-Connecting-IP`.
    #[serde(default)]
    pub trusted_proxies: Vec<String>,

    /// whether to enable Prometheus metrics endpoint
    #[serde(default)]
    pub metrics_enabled: bool,

    /// path for the Prometheus metrics endpoint
    #[serde(default = "default_metrics_path")]
    pub metrics_path: String,

    /// namespace prefix for Prometheus metrics
    #[serde(default = "default_metrics_namespace")]
    pub metrics_namespace: String,

    /// whether to enable debug endpoints (jemalloc stats, heap profiling)
    #[serde(default)]
    pub debug_endpoints_enabled: bool,

    /// whether to account each request's cost to its client network (`client_net`): adds
    /// `client_net` and `response_bytes` to the JSON access log, and per-network cost counters
    /// to the metrics (see `client_cost::ClientCostTracker`).  Default: true
    #[serde(default = "default_to_true")]
    pub client_cost_metrics: bool,

    /// how many client networks, by recent backend seconds, the metrics carry individually;
    /// the rest are summed as `client_net="other"`.  Default: 20
    #[serde(default = "default_client_cost_top_networks")]
    pub client_cost_top_networks: usize,

    /// the time constant, in seconds, of the decaying backend seconds the top networks are
    /// ranked by.  Default: 300
    #[serde(default = "default_client_cost_window_seconds")]
    pub client_cost_window_seconds: u64,

    /// whether backend responses drone will not cache (a `NO_CACHE` method, or a `Content-Length`
    /// above `stream_min_bytes`) are piped to the client as they arrive instead of being buffered
    /// and parsed.  Applies to single (non-batch) calls.  Default: true
    #[serde(default = "default_to_true")]
    pub stream_uncached_responses: bool,

    /// with `stream_uncached_responses`, a response whose `Content-Length` exceeds this many
    /// bytes is streamed and not cached, whatever its method's TTL.  Default: 1 MiB
    #[serde(default = "default_stream_min_bytes")]
    pub stream_min_bytes: u64,

    /// how often, in milliseconds, drone asks the backend of
    /// `appbase.database_api.get_dynamic_global_properties` for the head and last irreversible
    /// block, on top of what it learns from clients' calls.  0 disables polling.  Default: 500
    #[serde(default = "default_head_poll_interval_ms")]
    pub head_poll_interval_ms: u64,

    /// the longest, in milliseconds, an answer cached for one head block is kept (an
    /// `EXPIRE_IF_REVERSIBLE` `get_block_range` reaching past the last irreversible block).
    /// Default: 3000
    #[serde(default = "default_head_scoped_expiry_ms")]
    pub head_scoped_expiry_ms: u64,
}

fn default_cost_limit_window_seconds() -> u64 {
    60
}

/// Per-client-network budget for the backend cost of cache misses.  Read from the optional
/// top-level `cost_limit` section; see `cost_limit::CostLimiter` for how it is enforced.
#[derive(Clone, Deserialize, Debug, Default)]
#[serde(deny_unknown_fields)]
pub struct CostLimitConfig {
    /// whether the limiter is active.  Default: false
    #[serde(default)]
    pub enabled: bool,

    /// the window the budgets apply to: a network's spent cost drains at budget/window_seconds
    #[serde(default = "default_cost_limit_window_seconds")]
    pub window_seconds: u64,

    /// backend seconds of cache misses a network may spend per window (unset = not limited)
    #[serde(default)]
    pub backend_seconds: Option<f64>,

    /// response bytes of cache misses a network may receive per window (unset = not limited)
    #[serde(default)]
    pub response_bytes: Option<u64>,

    /// client networks (CIDR, e.g. `10.0.0.0/8`, or a single address) that are never throttled
    #[serde(default)]
    pub allowlist: Vec<String>,

    /// cost multiplier per method, matched like `ttls` (most specific dotted prefix wins).
    /// Methods without a match have weight 1
    #[serde(default)]
    pub method_weights: HashMap<String, f64>,
}

/// Backend information containing both the URL and friendly name
#[derive(Debug, Clone)]
pub struct BackendInfo {
    pub url: String,
    pub name: String,
}

/// AppConfig holds the parsed, ready-to-use configuration
#[derive(Debug, Clone)]
pub struct AppConfig {
    pub drone: DroneConfig,
    backends: HashMap<String, String>,
    pub translate_to_appbase: HashSet<String>,
    pub urls: SequenceTrie<String, BackendInfo>,
    pub ttls: SequenceTrie<String, TtlValue>,
    pub timeouts: SequenceTrie<String, u32>,
    pub equivalent_methods: HashMap<String, String>,
    pub cost_limit: CostLimitConfig,
}

impl AppConfig {
    pub fn lookup_backend(&self, method_name_parts: Vec<&String>) -> Option<&BackendInfo> {
        self.urls.get_ancestor(method_name_parts)
    }
    pub fn lookup_ttl(&self, method_name_parts: Vec<&String>) -> Option<&TtlValue> {
        self.ttls.get_ancestor(method_name_parts)
    }
    pub fn lookup_timeout(&self, method_name_parts: Vec<&String>) -> Option<&u32> {
        self.timeouts.get_ancestor(method_name_parts)
    }
    pub fn lookup_equivalent_method(&self, original_method_name: String) -> String {
        match self.equivalent_methods.get(&original_method_name) {
            Some(replacement_method_name) => replacement_method_name.clone(),
            None => original_method_name,
        }
    }
}

/// TtlValue enum split into two to make serde read it correctly
#[derive(Debug, Deserialize, Clone)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum YamlSpecialTtlValue {
    NoCache,
    NoExpire,
    ExpireIfReversible,
    HonorUpstreamCacheControl,
}

/// Fixed history pages are not cached forever: the backend's account-operation numbering can
/// change under drone (e.g. a HAF upgrade or replay, hive#867), and a bounded TTL corrects that.
const DEFAULT_HISTORY_FIXED_SECONDS: u32 = 3600;
fn default_history_fixed_seconds() -> u32 {
    DEFAULT_HISTORY_FIXED_SECONDS
}

/// Written in YAML as `EXPIRE_IF_REVERSIBLE_HISTORY: <fallback seconds>`, optionally with
/// `fixed_seconds: <seconds>` in the same mapping
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct YamlHistoryTtlValue {
    #[serde(rename = "EXPIRE_IF_REVERSIBLE_HISTORY")]
    fallback_seconds: u32,
    #[serde(default = "default_history_fixed_seconds")]
    fixed_seconds: u32,
}

#[derive(Debug, Deserialize, Clone)]
#[serde(untagged)]
enum YamlTtlValue {
    SpecialValue(YamlSpecialTtlValue),
    HistoryValue(YamlHistoryTtlValue),
    DurationInSeconds(u32),
}

/// and a helper function to hide the ugliness
fn ttl_value_from_yaml(ttl: &YamlTtlValue) -> TtlValue {
    match ttl {
        YamlTtlValue::SpecialValue(YamlSpecialTtlValue::NoCache) => TtlValue::NoCache,
        YamlTtlValue::SpecialValue(YamlSpecialTtlValue::NoExpire) => TtlValue::NoExpire,
        YamlTtlValue::SpecialValue(YamlSpecialTtlValue::ExpireIfReversible) => {
            TtlValue::ExpireIfReversible
        }
        YamlTtlValue::SpecialValue(YamlSpecialTtlValue::HonorUpstreamCacheControl) => {
            TtlValue::HonorUpstreamCacheControl
        }
        YamlTtlValue::HistoryValue(history) => TtlValue::ExpireIfReversibleHistory {
            fallback_seconds: history.fallback_seconds,
            fixed_seconds: history.fixed_seconds,
        },
        YamlTtlValue::DurationInSeconds(n) => TtlValue::DurationInSeconds(*n),
    }
}

/// The config file format directly loaded from file
#[derive(Debug, Deserialize)]
struct YamlConfig {
    drone: DroneConfig,
    backends: HashMap<String, String>,
    translate_to_appbase: Vec<String>,
    urls: HashMap<String, String>,
    ttls: HashMap<String, YamlTtlValue>,
    timeouts: HashMap<String, u32>,
    equivalent_methods: HashMap<String, Vec<String>>,
    #[serde(default)]
    cost_limit: CostLimitConfig,
}

/// Deep-merge two YAML values.  Fields in `override_val` take precedence.
/// For mappings, keys are merged recursively.  For all other types, the override replaces the base.
fn deep_merge(base: &mut serde_yaml::Value, override_val: serde_yaml::Value) {
    match (base, override_val) {
        (serde_yaml::Value::Mapping(base_map), serde_yaml::Value::Mapping(override_map)) => {
            for (key, override_v) in override_map {
                if let Some(base_v) = base_map.get_mut(&key) {
                    deep_merge(base_v, override_v);
                } else {
                    base_map.insert(key, override_v);
                }
            }
        }
        (base, override_val) => {
            *base = override_val;
        }
    }
}

pub fn parse_file(filename: &str) -> AppConfig {
    // Parse the base YAML config
    let yaml_string = fs::read_to_string(filename).expect("Unable to read file");

    let mut yaml_value: serde_yaml::Value =
        serde_yaml::from_str(&yaml_string).expect("Unable to parse YAML");

    // If a local override file exists, deep-merge it on top of the base config.
    // This allows operators to keep deployment-specific settings (metrics, logging, etc.)
    // in a separate file that won't conflict with upstream updates to config.yaml.
    let local_filename = filename.replace(".yaml", ".local.yaml");
    if let Ok(local_yaml_string) = fs::read_to_string(&local_filename) {
        let local_value: serde_yaml::Value = serde_yaml::from_str(&local_yaml_string)
            .unwrap_or_else(|e| panic!("Unable to parse local config {}: {}", local_filename, e));
        deep_merge(&mut yaml_value, local_value);
        eprintln!("Merged local config from {}", local_filename);
    }

    let config: YamlConfig = serde_yaml::from_value(yaml_value).expect("Unable to parse config");

    // Then move the data into our AppConfig, into a format that's easier to use at runtime
    let mut app_config = AppConfig {
        drone: DroneConfig {
            port: 80,
            hostname: "0.0.0.0".to_string(),
            cache_max_capacity: 4 << 30,
            operator_message: "Drone by Deathwing".to_string(),
            middleware_connection_threads: 8,
            add_cors_headers: true,
            add_jussi_headers: false,
            access_log_format: "simple".to_string(),
            access_log_file: String::new(),
            access_log_flush_every_line: false,
            trust_forwarded_for: false,
            trust_cf_connecting_ip: false,
            trusted_proxies: Vec::new(),
            metrics_enabled: true,
            metrics_path: "/metrics".to_string(),
            metrics_namespace: "drone".to_string(),
            debug_endpoints_enabled: false,
            client_cost_metrics: true,
            client_cost_top_networks: default_client_cost_top_networks(),
            client_cost_window_seconds: default_client_cost_window_seconds(),
            stream_uncached_responses: true,
            stream_min_bytes: default_stream_min_bytes(),
            head_poll_interval_ms: default_head_poll_interval_ms(),
            head_scoped_expiry_ms: default_head_scoped_expiry_ms(),
        },
        backends: HashMap::new(),
        translate_to_appbase: HashSet::new(),
        urls: SequenceTrie::new(),
        ttls: SequenceTrie::new(),
        timeouts: SequenceTrie::new(),
        equivalent_methods: HashMap::new(),
        cost_limit: config.cost_limit,
    };

    app_config.drone = config.drone;
    // copy the backends in to our AppConfig.  We don't have any immediate use for them now
    for (backend, url) in config.backends {
        app_config.backends.insert(backend, url);
    }
    for namespace in config.translate_to_appbase {
        app_config.translate_to_appbase.insert(namespace);
    }

    // move the urls, resolving the backend names into urls as we go
    for (method, backend_name) in config.urls {
        let parts: Vec<String> = method.split('.').map(|v| v.to_string()).collect();
        let url = app_config.backends.get(&backend_name).unwrap_or_else(|| {
            panic!(
                "Undefined backend \"{}\" for method \"{}\"",
                backend_name, method
            )
        });
        app_config.urls.insert_owned(
            parts,
            BackendInfo {
                url: url.clone(),
                name: backend_name,
            },
        );
    }
    for (method, ttl) in config.ttls {
        let parts: Vec<String> = method.split('.').map(|v| v.to_string()).collect();
        app_config
            .ttls
            .insert_owned(parts, ttl_value_from_yaml(&ttl));
    }
    for (method, timeout) in config.timeouts {
        let parts: Vec<String> = method.split('.').map(|v| v.to_string()).collect();
        app_config.timeouts.insert_owned(parts, timeout);
    }
    // flip the equivalent_methods around so we can do a direct source -> target lookup
    for (target_method, source_methods) in config.equivalent_methods {
        for source_method in source_methods {
            app_config
                .equivalent_methods
                .insert(source_method, target_method.clone());
        }
    }
    app_config
}

#[cfg(test)]
mod tests {
    use super::{parse_file, ttl_value_from_yaml, TtlValue, YamlTtlValue};

    fn parse_ttl(yaml: &str) -> TtlValue {
        ttl_value_from_yaml(&serde_yaml::from_str::<YamlTtlValue>(yaml).unwrap())
    }

    #[test]
    fn ttl_values_parse_from_yaml() {
        assert_eq!(
            parse_ttl("EXPIRE_IF_REVERSIBLE_HISTORY: 6"),
            TtlValue::ExpireIfReversibleHistory {
                fallback_seconds: 6,
                fixed_seconds: 3600
            }
        );
        assert_eq!(
            parse_ttl("{EXPIRE_IF_REVERSIBLE_HISTORY: 6, fixed_seconds: 600}"),
            TtlValue::ExpireIfReversibleHistory {
                fallback_seconds: 6,
                fixed_seconds: 600
            }
        );
        assert_eq!(
            parse_ttl("EXPIRE_IF_REVERSIBLE_HISTORY: 6\nfixed_seconds: 600"),
            TtlValue::ExpireIfReversibleHistory {
                fallback_seconds: 6,
                fixed_seconds: 600
            }
        );
        assert_eq!(
            parse_ttl("EXPIRE_IF_REVERSIBLE"),
            TtlValue::ExpireIfReversible
        );
        assert_eq!(parse_ttl("NO_CACHE"), TtlValue::NoCache);
        assert_eq!(parse_ttl("6"), TtlValue::DurationInSeconds(6));
        assert!(
            serde_yaml::from_str::<YamlTtlValue>("EXPIRE_IF_REVERSIBLE_HISTORY_TYPO: 6").is_err()
        );
        assert!(serde_yaml::from_str::<YamlTtlValue>(
            "{EXPIRE_IF_REVERSIBLE_HISTORY: 6, fixed_second: 600}"
        )
        .is_err());
        assert!(serde_yaml::from_str::<YamlTtlValue>("{fixed_seconds: 600}").is_err());
    }

    #[test]
    fn example_config_streams_uncached_responses_over_1_mib() {
        let drone = parse_file("config.example.yaml").drone;
        assert!(drone.stream_uncached_responses);
        assert_eq!(drone.stream_min_bytes, 1 << 20);
    }

    #[test]
    fn example_config_polls_the_head_every_500_ms_and_keeps_head_scoped_entries_3_s() {
        let drone = parse_file("config.example.yaml").drone;
        assert_eq!(drone.head_poll_interval_ms, 500);
        assert_eq!(drone.head_scoped_expiry_ms, 3000);
    }

    #[test]
    fn example_config_documents_a_disabled_cost_limit() {
        let cost_limit = parse_file("config.example.yaml").cost_limit;
        assert!(!cost_limit.enabled);
        assert_eq!(cost_limit.window_seconds, 60);
        assert_eq!(cost_limit.backend_seconds, Some(60.0));
        assert_eq!(cost_limit.response_bytes, Some(500_000_000));
        assert!(cost_limit.allowlist.contains(&"10.0.0.0/8".to_string()));
        assert_eq!(
            cost_limit
                .method_weights
                .get("appbase.condenser_api.get_account_history"),
            Some(&1.0)
        );
    }
}
