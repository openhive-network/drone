#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
use tikv_jemallocator::Jemalloc;

#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
#[allow(non_upper_case_globals)]
#[export_name = "_rjem_malloc_conf"]
pub static malloc_conf: &[u8] = b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:1000,prof:true,prof_active:false,lg_prof_sample:21\0";

use actix_cors::Cors;
use actix_web::body::{BodySize, MessageBody};
use actix_web::web::Bytes;
use actix_web::{
    http::StatusCode, middleware::Condition, web, App, HttpRequest, HttpResponse,
    HttpResponseBuilder, HttpServer, Responder,
};
use moka::{future::Cache, Expiry};
use reqwest::{Client, ClientBuilder};
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime};
//use actix_web::rt::time::sleep;
use actix_request_identifier::{IdReuse, RequestId, RequestIdentifier};
use chrono::DateTime;
use sha256::digest;
use tokio::sync::{mpsc, RwLock};

use log::{debug, error, info, log_enabled, trace, warn, Level::Info};

pub mod config;
use config::{AppConfig, BackendInfo, TtlValue};

pub mod method_renamer;
use method_renamer::MethodAndParams;

pub mod metrics;

pub mod account_history;
use account_history::HistoryPage;

pub mod client_net;
use client_net::{ClientIpResolver, Network};

pub mod client_cost;
use client_cost::ClientCostTracker;

pub mod cost_limit;
use cost_limit::{Admission, CostLimiter};
use metrics::DroneMetrics;

const DRONE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// JSON-RPC error code of a request refused by the cost limiter (implementation-defined server error)
const COST_LIMIT_ERROR_CODE: i32 = -32029;

/// Networks below this fraction of their budget are left out of the usage gauge, which would
/// otherwise carry a series for every network that made a cache miss in the last window
const COST_LIMIT_GAUGE_MIN_RATIO: f64 = 0.1;

/// Chunks of a streamed backend response held between the backend and the client; this bounds
/// how far drone reads ahead of a slow client
const STREAM_CHANNEL_CHUNKS: usize = 4;

struct BlockchainState {
    last_irreversible_block_number: u32,
    head_block_number: u32,
    head_block_time: SystemTime,
}

impl BlockchainState {
    pub fn new() -> BlockchainState {
        BlockchainState {
            last_irreversible_block_number: 0,
            head_block_number: 0,
            head_block_time: SystemTime::UNIX_EPOCH,
        }
    }

    /// Raises the recorded head (and its time) and last irreversible block to the given ones,
    /// never lowering them: answers from a lagging backend, or arriving out of order, must not
    /// move drone's view of the chain back.  Returns whether anything changed
    fn advance(&mut self, head: u32, lib: u32, head_time: Option<SystemTime>) -> bool {
        let mut changed = false;
        if lib > self.last_irreversible_block_number {
            self.last_irreversible_block_number = lib;
            changed = true;
        }
        if head > self.head_block_number {
            self.head_block_number = head;
            if let Some(head_time) = head_time {
                self.head_block_time = head_time;
            }
            changed = true;
        }
        changed
    }
}

/// Records the head and last irreversible block from a `get_dynamic_global_properties` result.
/// Returns false, leaving the state unchanged, when the result lacks them
async fn record_dynamic_global_properties(data: &AppData, result: &Value) -> bool {
    let new_lib = result["last_irreversible_block_num"]
        .as_u64()
        .map(|v| v as u32);
    let new_head = result["head_block_number"].as_u64().map(|v| v as u32);
    let new_time = result["time"].as_str();
    let (Some(new_lib), Some(new_head), Some(new_time)) = (new_lib, new_head, new_time) else {
        return false;
    };
    let head_time = DateTime::parse_from_rfc3339(&format!("{new_time}Z"))
        .ok()
        .map(SystemTime::from);
    let mut state = data.blockchain_state.write().await;
    if state.advance(new_head, new_lib, head_time) {
        data.metrics.update_blockchain_state(
            state.head_block_number,
            state.last_irreversible_block_number,
        );
    }
    true
}

/// Raises the recorded head to `block_num`, a block a backend has answered with
async fn record_existing_block(data: &AppData, block_num: u32) {
    if block_num <= data.blockchain_state.read().await.head_block_number {
        return;
    }
    let mut state = data.blockchain_state.write().await;
    let lib = state.last_irreversible_block_number;
    if state.advance(block_num, lib, None) {
        data.metrics
            .update_blockchain_state(state.head_block_number, lib);
    }
}

/// Timeout of one head poll (see `poll_head_block`)
const HEAD_POLL_TIMEOUT: Duration = Duration::from_secs(2);

/// Keeps `blockchain_state` current without client traffic: every `interval`, asks the backend
/// that serves `appbase.database_api.get_dynamic_global_properties` for the head and last
/// irreversible block.  Runs until the process exits
async fn poll_head_block(data: web::Data<AppData>, interval: Duration) {
    let method_parts: Vec<String> = ["appbase", "database_api", "get_dynamic_global_properties"]
        .iter()
        .map(|part| part.to_string())
        .collect();
    let Some(backend) = data.config.lookup_backend(method_parts.iter().collect()) else {
        warn!("head poll disabled: no backend is configured for appbase.database_api.get_dynamic_global_properties");
        return;
    };
    let url = backend.url.clone();
    // its own client: connections of the shared one belong to the worker runtimes
    let client = match ClientBuilder::new().timeout(HEAD_POLL_TIMEOUT).build() {
        Ok(client) => client,
        Err(err) => {
            error!("head poll disabled: unable to build its HTTP client: {err}");
            return;
        }
    };
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "database_api.get_dynamic_global_properties",
        "params": {}
    });
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // failures are logged once per outage, not once per poll
    let mut failing = false;
    loop {
        ticker.tick().await;
        let outcome = match client.post(&url).json(&request).send().await {
            Ok(response) => match response.json::<Value>().await {
                Ok(body) if record_dynamic_global_properties(&data, &body["result"]).await => {
                    Ok(())
                }
                Ok(body) => Err(format!("unexpected answer {:.200}", body.to_string())),
                Err(err) => Err(err.to_string()),
            },
            Err(err) => Err(err.to_string()),
        };
        match outcome {
            Ok(()) if failing => {
                info!("head poll of {url} recovered");
                failing = false;
            }
            Ok(()) => {}
            Err(err) if !failing => {
                warn!("head poll of {url} failed, drone's head block may lag the chain until it recovers: {err}");
                failing = true;
            }
            Err(err) => debug!("head poll of {url} still failing: {err}"),
        }
    }
}

#[derive(Serialize, Deserialize, Debug)]
struct HealthCheck {
    status: String,
    drone_version: String,
    message: String,
}

// Use Index for both / and /health.
async fn index(appdata: web::Data<AppData>) -> impl Responder {
    // Reply with health check JSON.
    HttpResponse::Ok().json(HealthCheck {
        status: "OK".to_string(),
        drone_version: DRONE_VERSION.to_string(),
        message: appdata.config.drone.operator_message.to_string(),
    })
}

async fn cache_size(appdata: web::Data<AppData>) -> impl Responder {
    HttpResponse::Ok().json(json!({"current_size": appdata.cache.weighted_size(), "max_size": appdata.config.drone.cache_max_capacity}))
}

// return a list of cache keys and their sizes.  Can be huge
async fn cache_entries(appdata: web::Data<AppData>) -> impl Responder {
    let entries: Vec<Value> = appdata
        .cache
        .iter()
        .map(|(key, value)| {
            json!({
                "key": (*key).to_string(),
                "size": value.size
            })
        })
        .collect();

    HttpResponse::Ok().json(entries)
}

async fn metrics_handler(appdata: web::Data<AppData>) -> impl Responder {
    if let Some(ref tracker) = appdata.client_costs {
        publish_client_costs(tracker, &appdata.metrics, Instant::now());
    }
    let metrics_text = appdata.metrics.encode();
    HttpResponse::Ok()
        .content_type("text/plain; version=0.0.4; charset=utf-8")
        .body(metrics_text)
}

/// Exports the top client networks' cost, and the rest as `other`, to the metrics
fn publish_client_costs(tracker: &ClientCostTracker, metrics: &DroneMetrics, now: Instant) {
    let top = tracker.top(now);
    let mut costs: Vec<(String, client_cost::Totals)> = top
        .networks
        .into_iter()
        .map(|(network, totals)| (network.to_string(), totals))
        .collect();
    if top.other.requests > 0 {
        costs.push(("other".to_string(), top.other));
    }
    metrics.update_client_net_costs(costs.iter().map(|(client_net, totals)| {
        (
            client_net.as_str(),
            totals.backend_seconds,
            totals.response_bytes,
            totals.requests,
        )
    }));
}

#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
async fn jemalloc_stats_handler() -> impl Responder {
    tikv_jemalloc_ctl::epoch::advance().unwrap();
    let allocated = tikv_jemalloc_ctl::stats::allocated::read().unwrap_or(0);
    let active = tikv_jemalloc_ctl::stats::active::read().unwrap_or(0);
    let resident = tikv_jemalloc_ctl::stats::resident::read().unwrap_or(0);
    let mapped = tikv_jemalloc_ctl::stats::mapped::read().unwrap_or(0);
    let retained = tikv_jemalloc_ctl::stats::retained::read().unwrap_or(0);
    HttpResponse::Ok().json(json!({
        "allocated_bytes": allocated, "active_bytes": active, "resident_bytes": resident,
        "mapped_bytes": mapped, "retained_bytes": retained,
        "allocated_mb": allocated / (1024 * 1024), "active_mb": active / (1024 * 1024),
        "resident_mb": resident / (1024 * 1024), "mapped_mb": mapped / (1024 * 1024),
        "retained_mb": retained / (1024 * 1024),
        "fragmentation_bytes": resident.saturating_sub(allocated),
        "fragmentation_pct": if allocated > 0 { ((resident.saturating_sub(allocated)) as f64 / allocated as f64) * 100.0 } else { 0.0 }
    }))
}

#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
async fn heap_profile_handler() -> impl Responder {
    use std::ffi::CString;
    let currently_active: bool =
        unsafe { tikv_jemalloc_ctl::raw::read(b"prof.active\0") }.unwrap_or(false);
    if !currently_active {
        if let Err(e) = unsafe { tikv_jemalloc_ctl::raw::write(b"prof.active\0", true) } {
            return HttpResponse::InternalServerError()
                .json(json!({"error": format!("Failed to activate profiling: {}", e)}));
        }
        info!("jemalloc heap profiling activated");
    }
    let path = format!("/tmp/drone_heap_{}.heap", std::process::id());
    let path_cstr = match CString::new(path.clone()) {
        Ok(c) => c,
        Err(e) => {
            return HttpResponse::InternalServerError()
                .json(json!({"error": format!("Invalid path: {}", e)}))
        }
    };
    if let Err(e) = unsafe { tikv_jemalloc_ctl::raw::write(b"prof.dump\0", path_cstr.as_ptr()) } {
        return HttpResponse::InternalServerError()
            .json(json!({"error": format!("Failed to dump profile: {}", e)}));
    }
    match std::fs::read(&path) {
        Ok(data) => {
            let _ = std::fs::remove_file(&path);
            HttpResponse::Ok()
                .content_type("application/octet-stream")
                .insert_header(("Content-Disposition", "attachment; filename=heap.prof"))
                .body(data)
        }
        Err(e) => HttpResponse::InternalServerError()
            .json(json!({"error": format!("Failed to read profile dump: {}", e)})),
    }
}

// Enum for API Requests, either single or batch.
#[derive(Deserialize, Debug)]
#[serde(untagged)]
enum APICall {
    Single(APIRequest),
    Batch(Vec<APIRequest>),
}

// Enum for id in JSONRPC body.
#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(untagged)]
enum ID {
    Str(String),
    Int(u32),
}

// Structure for API calls.
#[derive(Serialize, Deserialize, Debug)]
pub struct APIRequest {
    jsonrpc: String,
    id: ID,
    method: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    params: Option<Value>,
}

// data returned just for logging/debugging
#[derive(Clone, Debug)]
struct ResponseTrackingInfo {
    cached: bool,
    mapped_method: MethodAndParams, // the method, parsed and transformed
    backend_url: Option<String>,
    upstream_method: Option<String>,
}

impl ResponseTrackingInfo {
    fn into_headers(self, reply_builder: &mut HttpResponseBuilder) {
        reply_builder.insert_header(("X-Jussi-Cache-Hit", self.cached.to_string()));
        reply_builder.insert_header(("X-Jussi-Namespace", self.mapped_method.namespace));
        reply_builder.insert_header((
            "X-Jussi-Api",
            self.mapped_method.api.unwrap_or("<Empty>".to_string()),
        ));
        reply_builder.insert_header(("X-Jussi-Method", self.mapped_method.method));
        // removed params because it can be huge for posts, and can easily overflow nginx
        // proxy buffer
        // reply_builder.insert_header(("X-Jussi-Params", self.mapped_method.params.map_or("[]".to_string(), |v| v.to_string())));
        // instead print the hash of the parameters, we can use that to tell which calls are
        // identical even if we don't know exactly what the parameters were
        reply_builder.insert_header((
            "X-Jussi-Param-Hash",
            digest(
                self.mapped_method
                    .params
                    .map_or("[]".to_string(), |v| v.to_string()),
            ),
        ));
        if let Some(backend_url) = self.backend_url {
            reply_builder.insert_header(("X-Jussi-Backend-Url", backend_url));
        }
        if let Some(upstream_method) = self.upstream_method {
            reply_builder.insert_header(("X-Jussi-Upstream-Method", upstream_method));
        }
    }
}

// ErrorData and ApiCallResponseData are the values stored in the cache.  It's
// everything about a reply that isn't specific to the caller (i.e., not the
// `jsonrpc` and `id` fields)
#[derive(Clone, Debug)]
struct ErrorData {
    error: Value,
    http_status: StatusCode,
    /// Duration of the backend call in seconds (None if cached or no upstream call was made)
    backend_duration_secs: Option<f64>,
}

#[derive(Clone, Debug)]
struct ApiCallResponseData {
    result_json: String,
    /// Duration of the backend call in seconds (None if cached)
    backend_duration_secs: Option<f64>,
}

// The full error and response structures, including caller-specific data
#[derive(Debug, Clone)]
struct ErrorStructure {
    jsonrpc: String,
    id: ID,
    error: Value,
    http_status: StatusCode,
    tracking_info: Option<ResponseTrackingInfo>,
    /// seconds for the `Retry-After` header, when the request was refused by the cost limiter
    retry_after: Option<u64>,
}

#[derive(Clone)]
struct APICallResponse {
    /// the original value of jsonrpc request made by the caller (usually "2.0")
    jsonrpc: String,
    /// the id the caller used in their request
    id: ID,

    result_json: String,

    tracking_info: Option<ResponseTrackingInfo>,
}

/// What a call is answered with
enum Answer {
    /// a result drone has parsed (and may have cached), to be put in the caller's envelope
    Result(APICallResponse),
    /// the backend's response, piped to the client unparsed
    Streamed(StreamedResponse),
}

/// A backend response on its way to the client: the backend's status and headers, and a body
/// that a background task feeds as the backend sends it
struct StreamedResponse {
    status: StatusCode,
    headers: reqwest::header::HeaderMap,
    body: ChannelBody,
    tracking_info: ResponseTrackingInfo,
}

/// A response body fed chunk by chunk through a channel
struct ChannelBody {
    chunks: mpsc::Receiver<io::Result<Bytes>>,
    size: BodySize,
}

impl MessageBody for ChannelBody {
    type Error = io::Error;

    fn size(&self) -> BodySize {
        self.size
    }

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, Self::Error>>> {
        self.get_mut().chunks.poll_recv(cx)
    }
}

/// A backend response whose body has not been read yet
struct UpstreamStream {
    response: reqwest::Response,
    backend_name: String,
    started: Instant,
}

/// How the answer to a call reached drone
enum Fetched {
    /// parsed into a cache entry (from the cache, or read whole from the backend)
    Buffered(CacheEntry),
    /// a backend response whose body is still to be read
    Streamed(UpstreamStream),
}

/// Why a cache-filling backend call produced no cache entry: its response is streamed instead
#[derive(Debug)]
struct StreamedInstead;

/// Headers of a backend response that describe the backend connection, not the response
fn is_hop_by_hop_header(name: &reqwest::header::HeaderName) -> bool {
    matches!(
        name.as_str(),
        "connection"
            | "keep-alive"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "content-length"
    )
}

/// Forces deserialization of the inner Option so that JSON `null` becomes `Some(None)` rather
/// than being swallowed as the outer `None`. Combined with `#[serde(default)]` (absent key ->
/// outer `None`), this lets `result` distinguish three cases:
///   - key absent          -> None         (non-JSON-RPC body; an error per issue #1)
///   - `"result": null`    -> Some(None)   (a legitimate empty result)
///   - `"result": <value>` -> Some(Some(_))
fn deserialize_optional_result<'de, D>(
    deserializer: D,
) -> Result<Option<Option<Box<RawValue>>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<Box<RawValue>>::deserialize(deserializer)?))
}

/// Targeted deserialization of upstream JSON-RPC responses. The "result" field
/// is kept as an unparsed raw JSON string (via RawValue), avoiding the 3-4x memory
/// overhead of building a full serde_json::Value tree for every response.
#[derive(Deserialize)]
struct UpstreamJsonRpcResponse {
    #[serde(default, deserialize_with = "deserialize_optional_result")]
    result: Option<Option<Box<RawValue>>>,
    error: Option<Value>,
}

#[derive(Debug, Copy, Clone)]
enum CacheTtl {
    NoCache,
    NoExpire,
    CacheForDuration(Duration),
}

fn history_page_ttl(page: HistoryPage, fallback_seconds: u32, fixed_seconds: u32) -> CacheTtl {
    match page {
        HistoryPage::Fixed => CacheTtl::CacheForDuration(Duration::from_secs(fixed_seconds as u64)),
        HistoryPage::Mutable => {
            CacheTtl::CacheForDuration(Duration::from_secs(fallback_seconds as u64))
        }
        HistoryPage::Empty => CacheTtl::NoCache,
    }
}

#[derive(Clone, Debug)]
struct CacheEntry {
    result: Result<ApiCallResponseData, ErrorData>,
    size: u32,
    ttl: CacheTtl,
}

pub struct MyExpiry;

impl MyExpiry {
    fn get_expiration(&self, key: &String, value: &CacheEntry) -> Option<Duration> {
        match value.ttl {
            CacheTtl::NoExpire => {
                trace!(
                    "get_expiration called with key {key}, returning duration None (never expire)."
                );
                None
            }
            CacheTtl::NoCache => {
                trace!("get_expiration called with key {key}, returning duration 0 (don't cache).");
                Some(Duration::ZERO)
            }
            CacheTtl::CacheForDuration(duration) => {
                trace!(
                    "get_expiration called with key {key}, returning duration {:?}",
                    duration
                );
                Some(duration)
            }
        }
    }
}

impl Expiry<String, CacheEntry> for MyExpiry {
    /// Returns the duration of the expiration of the value that was just
    /// created.
    fn expire_after_create(
        &self,
        key: &String,
        value: &CacheEntry,
        _current_time: Instant,
    ) -> Option<Duration> {
        self.get_expiration(key, value)
    }
    /// We never explicitly update cache entries, we keep serving data from the cache until the
    /// cache entry expires, then when we get a cache miss we make another call to the upstream and
    /// insert the new value.
    /// But it appears that there's some lazyness -- after an entry's expiration time has passed,
    /// get() calls will return None, but the entry will still exist in the cache for a while until
    /// the entry is actually evicted, maybe on the order of ~0.3s.  If we insert a new value
    /// during that window, I think it considers that an "update" and not a "create", so we need to
    /// override expire_after_update too.
    fn expire_after_update(
        &self,
        key: &String,
        value: &CacheEntry,
        _updated_at: Instant,
        _duration_until_expiry: Option<Duration>,
    ) -> Option<Duration> {
        self.get_expiration(key, value)
    }
}

/// This is a helper function used for ExpireIfReversible methods.  This is called on the result
/// of the backend call to get the block number of the item returned
fn get_block_number_from_result(result: &Value, request_id: &RequestId) -> Option<u32> {
    // appbase get_block
    if let Some(block_num) = result
        .pointer("/block/block_id")
        .and_then(|block_id| block_id.as_str())
        .and_then(|id_str| u32::from_str_radix(&id_str[..8], 16).ok())
    {
        return Some(block_num);
    }
    // appbase get_block_header
    if let Some(prev_block_num) = result
        .pointer("/header/previous")
        .and_then(|block_id| block_id.as_str())
        .and_then(|id_str| u32::from_str_radix(&id_str[..8], 16).ok())
    {
        return Some(prev_block_num + 1);
    }
    // hived get_block
    if let Some(block_num) = result
        .pointer("/block_id")
        .and_then(|block_id| block_id.as_str())
        .and_then(|id_str| u32::from_str_radix(&id_str[..8], 16).ok())
    {
        return Some(block_num);
    }
    // hived get_block_header
    if let Some(prev_block_num) = result
        .pointer("/previous")
        .and_then(|block_id| block_id.as_str())
        .and_then(|id_str| u32::from_str_radix(&id_str[..8], 16).ok())
    {
        return Some(prev_block_num + 1);
    }

    error!(request_id=request_id.as_str(); "get_block_number_from_result() was unable to find the block number.  This may mean you marked an unsupported method as ExpireIfReversible");
    None
}

/// Returns true when a get_block / get_block_header answer carries no block.  hived answers a
/// request for a block that hasn't been produced yet (typically a client polling for head+1) with
/// `{}` or `null` rather than an error, so this is an empty result, not an unsupported method.
fn is_block_result_empty(method: &str, result: &Value) -> bool {
    if method != "get_block" && method != "get_block_header" {
        return false;
    }
    match result.as_object() {
        Some(obj) => !["block", "header", "block_id", "previous"]
            .iter()
            .any(|key| obj.contains_key(*key)),
        None => true,
    }
}

/// Returns true for a result with nothing in it: `null`, `[]`, or an object whose first member is
/// an empty `blocks` array (`{"blocks": []}`), however the backend spaced it
fn is_empty_result(result_json: &str) -> bool {
    fn skip<'a>(s: &'a str, token: &str) -> Option<&'a str> {
        s.trim_start().strip_prefix(token)
    }
    let empty_array = |s: &str| skip(s, "[").and_then(|s| skip(s, "]")).is_some();
    result_json == "null"
        || empty_array(result_json)
        || skip(result_json, "{")
            .and_then(|s| skip(s, "\"blocks\""))
            .and_then(|s| skip(s, ":"))
            .is_some_and(empty_array)
}

/// The first block and the number of blocks a `get_block_range` call asks for (named params
/// `starting_block_num`, `count`, or positional).  `None` when they are missing or `count` is 0
fn block_range_params(params: Option<&Value>) -> Option<(u64, u64)> {
    let (start, count) = match params? {
        Value::Object(named) => (named.get("starting_block_num"), named.get("count")),
        Value::Array(positional) => (positional.first(), positional.get(1)),
        _ => return None,
    };
    let (start, count) = (start?.as_u64()?, count?.as_u64()?);
    (count > 0).then_some((start, count))
}

/// The last block a `get_block_range` call asks for
fn block_range_end(params: Option<&Value>) -> Option<u64> {
    block_range_params(params).map(|(start, count)| start.saturating_add(count - 1))
}

/// The number of a block in a `get_block_range` answer
fn block_range_entry_number(block: &Value) -> Option<u32> {
    let id_prefix = |pointer: &str| {
        block
            .pointer(pointer)
            .and_then(Value::as_str)
            .and_then(|id| id.get(..8))
            .and_then(|prefix| u32::from_str_radix(prefix, 16).ok())
    };
    id_prefix("/block_id").or_else(|| id_prefix("/previous").map(|previous| previous + 1))
}

/// How long a `get_block_range` answer stays right, as decided by `classify_block_range`
#[derive(Debug, Clone, Copy, PartialEq)]
enum BlockRange {
    /// Every requested block, all irreversible: the answer never changes
    Irreversible,
    /// The range reaches past the last irreversible block, or the answer is partial or empty
    /// because it runs past the head: the answer may change with the next block
    HeadScoped,
}

/// Classifies a `get_block_range` result (`{"blocks": [...]}`) for caching.  `None` when the
/// params or the result are not a `get_block_range` call and answer
fn classify_block_range(
    params: Option<&Value>,
    result: &Value,
    last_irreversible_block_number: u32,
) -> Option<BlockRange> {
    let (start, count) = block_range_params(params)?;
    let blocks = result.get("blocks")?.as_array()?;
    let complete = blocks.len() as u64 == count;
    let last_is_irreversible = blocks
        .last()
        .and_then(block_range_entry_number)
        .is_some_and(|last| {
            last as u64 == start.saturating_add(count - 1) && last <= last_irreversible_block_number
        });
    Some(if complete && last_is_irreversible {
        BlockRange::Irreversible
    } else {
        BlockRange::HeadScoped
    })
}

/// The key a call is cached under
struct CacheKey {
    key: String,
    /// whether `key` names the head block drone knew of when the call was made, so the entry
    /// stops being found once drone sees a new head
    head_scoped: bool,
}

/// The cache key of a call: its method and params, followed by `@<head block>` for an
/// `EXPIRE_IF_REVERSIBLE` `get_block_range` whose range ends above the last irreversible block,
/// as its answer can change with every block.  While drone does not know the head, such a call is
/// not head-scoped (and its answer is not cached, see `block_range_ttl`)
async fn cache_key(
    data: &AppData,
    mapped_method: &MethodAndParams,
    ttl: Option<&TtlValue>,
    method_and_params_str: String,
) -> CacheKey {
    if mapped_method.method == "get_block_range" && ttl == Some(&TtlValue::ExpireIfReversible) {
        if let Some(end) = block_range_end(mapped_method.params.as_ref()) {
            let state = data.blockchain_state.read().await;
            if end > state.last_irreversible_block_number as u64 && state.head_block_number > 0 {
                return CacheKey {
                    key: format!("{method_and_params_str}@{}", state.head_block_number),
                    head_scoped: true,
                };
            }
        }
    }
    CacheKey {
        key: method_and_params_str,
        head_scoped: false,
    }
}

/// The TTL of an `EXPIRE_IF_REVERSIBLE` `get_block_range` answer cached under `head_scoped` (see
/// `cache_key`).  A head-scoped entry is replaced by the key of the next head, so it only needs to
/// live until then; `head_scoped_expiry` keeps it from lingering
fn block_range_ttl(
    range: Option<BlockRange>,
    head_scoped: bool,
    head_scoped_expiry: Duration,
) -> CacheTtl {
    match (range, head_scoped) {
        (None, _) => CacheTtl::NoCache,
        (Some(_), true) => CacheTtl::CacheForDuration(head_scoped_expiry),
        (Some(BlockRange::Irreversible), false) => CacheTtl::NoExpire,
        // drone does not know the head yet, or the range was irreversible when requested and the
        // backend lags drone's view of the chain
        (Some(BlockRange::HeadScoped), false) => CacheTtl::NoCache,
    }
}

// check a request to see if it's asking for a block that doesn't exist yet.  We get a lot of API
// calls that do this, presumably clients that are just polling for the next block.
// This is a case we can optimize.  Either by:
// - returning a stock error reply without contacting the upstream, or
// - if the block is expected to arrive in a few seconds, just wait.  once the block arrives, return it
// Waiting seems better, because if we don't, the client will probably just make the same request
// again (maybe after a short sleep).  And if we do it right, it may give them the block sooner
// than their polling loop would have.
async fn check_for_future_block_requests(
    mapped_method: &MethodAndParams,
    data: &web::Data<AppData>,
    request_id: &RequestId,
) {
    if mapped_method.method == "get_block" {
        if let Some(block_num) = mapped_method
            .params
            .as_ref()
            .and_then(|v| v["block_num"].as_u64())
        {
            let current_head_block_number = data.blockchain_state.read().await.head_block_number;
            if block_num as u32 > current_head_block_number {
                // we're only testing against the head block number we recorded the last
                // time someone called get_dynamic_global_properties.
                // we should also check that now() is < the predicted time the requested
                // block will be produced
                info!(request_id=request_id.as_str(); "future block requested: {block_num}, head is {current_head_block_number}");
            }
        }
    }
}

/// Sends the call to its backend, with `upstream_id` as its JSON-RPC id.  The `Err` is the cache
/// entry that answers the call when no backend takes it or the request cannot be sent
async fn send_to_upstream<'a>(
    data: &'a AppData,
    mapped_method: &MethodAndParams,
    method_and_params_str: &str,
    upstream_id: ID,
    backend_start: Instant,
    request_id: &RequestId,
) -> Result<(reqwest::Response, &'a BackendInfo), CacheEntry> {
    let backend = match data
        .config
        .lookup_backend(mapped_method.get_method_name_parts())
    {
        Some(backend) => backend,
        None => {
            return Err(CacheEntry {
                result: Err(ErrorData {
                    error: json!({
                        "code": -32603, // or 32601?
                        "message": "Unable to map request to endpoint.",
                        "error": "Unable to map request to endpoint."
                    }),
                    http_status: StatusCode::NOT_FOUND,
                    backend_duration_secs: None,
                }),
                size: 0,
                ttl: CacheTtl::NoCache,
            });
        }
    };

    let mut upstream_request = mapped_method.format_for_upstream(&data.config);
    upstream_request.id = upstream_id;
    debug!(request_id=request_id.as_str(); "Making upstream request for {method_and_params_str}");
    // using method {:?} and params {:?}", upstream_request.method, upstream_request.params);

    let client = data.webclient.clone();

    // Send the request to the endpoints.
    match client
        .post(&backend.url)
        .json(&upstream_request)
        .send()
        .await
    {
        Ok(response) => Ok((response, backend)),
        Err(err) => {
            let mut error_message = err.without_url().to_string();
            error_message.push_str(&backend.url);
            debug!(request_id=request_id.as_str(); "Error making updstream request: {error_message}");
            let backend_duration_secs = backend_start.elapsed().as_secs_f64();
            Err(CacheEntry {
                result: Err(ErrorData {
                    error: json!({
                        "code": -32700,
                        "message": "Unable to send request to endpoint.",
                        "error": error_message
                    }),
                    http_status: StatusCode::SERVICE_UNAVAILABLE,
                    backend_duration_secs: Some(backend_duration_secs),
                }),
                size: 0,
                ttl: CacheTtl::NoCache,
            })
        }
    }
}

/// Calls the backend for a call whose response may be cached.  With `stream_above`, a response
/// whose `Content-Length` exceeds it is returned unread as the `Err`, to be streamed and not cached
async fn request_from_upstream(
    data: web::Data<AppData>,
    mapped_method: MethodAndParams,
    method_and_params_str: String,
    head_scoped: bool,
    upstream_id: ID,
    stream_above: Option<u64>,
    request_id: &RequestId,
) -> Result<CacheEntry, Box<UpstreamStream>> {
    let backend_start = Instant::now();
    let (res, backend) = match send_to_upstream(
        &data,
        &mapped_method,
        &method_and_params_str,
        upstream_id,
        backend_start,
        request_id,
    )
    .await
    {
        Ok(sent) => sent,
        Err(cache_entry) => return Ok(cache_entry),
    };
    if let (Some(limit), Some(length)) = (stream_above, res.content_length()) {
        if length > limit {
            debug!(request_id=request_id.as_str(); "{method_and_params_str}: response of {length} bytes is over stream_min_bytes, streaming it uncached");
            return Err(Box::new(UpstreamStream {
                response: res,
                backend_name: backend.name.clone(),
                started: backend_start,
            }));
        }
    }
    Ok(buffer_upstream_response(
        &data,
        &mapped_method,
        &CacheKey {
            key: method_and_params_str,
            head_scoped,
        },
        res,
        backend,
        backend_start,
        request_id,
    )
    .await)
}

/// Calls the backend for a call whose response is streamed to the client
async fn stream_from_upstream(
    data: &AppData,
    mapped_method: &MethodAndParams,
    method_and_params_str: &str,
    upstream_id: ID,
    request_id: &RequestId,
) -> Fetched {
    let backend_start = Instant::now();
    match send_to_upstream(
        data,
        mapped_method,
        method_and_params_str,
        upstream_id,
        backend_start,
        request_id,
    )
    .await
    {
        Ok((response, backend)) => Fetched::Streamed(UpstreamStream {
            response,
            backend_name: backend.name.clone(),
            started: backend_start,
        }),
        Err(cache_entry) => Fetched::Buffered(cache_entry),
    }
}

/// Reads and parses a backend response into the cache entry for the call
async fn buffer_upstream_response(
    data: &AppData,
    mapped_method: &MethodAndParams,
    cache_key: &CacheKey,
    res: reqwest::Response,
    backend: &BackendInfo,
    backend_start: Instant,
    request_id: &RequestId,
) -> CacheEntry {
    // to simulate slow calls, put a sleep here
    // sleep(Duration::from_secs(10)).await;

    // Capture the HTTP status before the body is consumed. Backends like PostgREST report
    // failures (e.g. statement timeout) via a non-2xx status with a non-JSON-RPC error body.
    let upstream_status = res.status();

    let body = match res.text().await {
        Ok(text) => text,
        Err(err) => {
            debug!(request_id=request_id.as_str(); "Received an invalid response from the endpoint: {err}");
            let backend_duration_secs = backend_start.elapsed().as_secs_f64();
            return CacheEntry {
                result: Err(ErrorData {
                    error: json!({
                        "code": -32600,
                        "message": "Received an invalid response from the endpoint.",
                        "error": err.to_string(),
                    }),
                    http_status: StatusCode::INTERNAL_SERVER_ERROR,
                    backend_duration_secs: Some(backend_duration_secs),
                }),
                size: 0,
                ttl: CacheTtl::NoCache,
            };
        }
    };
    let upstream_resp: UpstreamJsonRpcResponse = match serde_json::from_str(&body) {
        Ok(parsed) => parsed,
        Err(err) => {
            debug!(request_id=request_id.as_str(); "Unable to parse endpoint data: {err}");
            let backend_duration_secs = backend_start.elapsed().as_secs_f64();
            return CacheEntry {
                result: Err(ErrorData {
                    error: json!({
                        "code": -32602,
                        "message": "Unable to parse endpoint data.",
                        "error": err.to_string(),
                    }),
                    http_status: StatusCode::INTERNAL_SERVER_ERROR,
                    backend_duration_secs: Some(backend_duration_secs),
                }),
                size: 0,
                ttl: CacheTtl::NoCache,
            };
        }
    };

    // Check for error response
    if let Some(ref error) = upstream_resp.error {
        if error.is_object() {
            trace!(request_id=request_id.as_str(); "Upstream response was an error: {}", error);
            let backend_duration_secs = backend_start.elapsed().as_secs_f64();
            return CacheEntry {
                result: Err(ErrorData {
                    error: error.clone(),
                    http_status: StatusCode::OK,
                    backend_duration_secs: Some(backend_duration_secs),
                }),
                size: 0,
                ttl: CacheTtl::NoCache,
            };
        }
    }

    // Surface a retryable error instead of silently returning result: null (issue #1):
    //   (a) the backend reported a non-success HTTP status, or
    //   (b) the body is not a JSON-RPC envelope (no `result` key and no `error`).
    // upstream_resp.result.is_none() means the `result` key was absent; a legitimate
    // `"result": null` deserializes to Some(None) and is left untouched below.
    if !upstream_status.is_success() || upstream_resp.result.is_none() {
        let snippet = &body[..body.len().min(2048)];
        debug!(request_id=request_id.as_str(); "Upstream returned a non-JSON-RPC error (status {}): {}", upstream_status, snippet);
        let backend_duration_secs = backend_start.elapsed().as_secs_f64();
        return CacheEntry {
            result: Err(ErrorData {
                error: json!({
                    "code": -32603,
                    "message": "Upstream backend returned an error.",
                    "error": snippet,
                    "http_status": upstream_status.as_u16(),
                }),
                http_status: StatusCode::BAD_GATEWAY,
                backend_duration_secs: Some(backend_duration_secs),
            }),
            size: 0,
            ttl: CacheTtl::NoCache,
        };
    }

    // Get raw result string
    let result_json_str = match upstream_resp.result {
        Some(Some(ref raw)) => raw.get(),
        // Explicit `"result": null` — a legitimate empty result. The absent-key case is already
        // handled by the guard above, so this `None` arm is just a defensive fallback.
        Some(None) | None => "null",
    };

    // if the call was to get_dynamic_global_properties, save off the last irreversible block
    let method_name_only = &mapped_method.method;
    debug!(request_id=request_id.as_str(); "Mapped method is {}", method_name_only);

    let method_and_params_str = cache_key.key.as_str();
    // Check for empty results using string comparisons (avoids full parse)
    let is_empty_result = is_empty_result(result_json_str);

    // Look up TTL from config
    let ttl_from_config = *data
        .config
        .lookup_ttl(mapped_method.get_method_name_parts())
        .unwrap_or(&TtlValue::NoCache);
    debug!(request_id=request_id.as_str(); "lookup_ttl for {method_and_params_str} returns {ttl_from_config:?}");

    // Only parse the result JSON for methods that actually need it
    let needs_parsed_result = method_name_only == "get_dynamic_global_properties"
        || ttl_from_config == TtlValue::ExpireIfReversible
        || matches!(ttl_from_config, TtlValue::ExpireIfReversibleHistory { .. });

    let parsed_result: Option<Value> = if needs_parsed_result {
        serde_json::from_str(result_json_str).ok()
    } else {
        None
    };

    if method_name_only == "get_dynamic_global_properties" {
        if let Some(ref result_val) = parsed_result {
            if !record_dynamic_global_properties(data, result_val).await {
                warn!(request_id=request_id.as_str(); "Invalid get_dynamic_global_properties result, ignoring");
            }
        }
    }

    // an empty get_block_range answer (a range past the head) is cached for its head block
    let is_block_range =
        method_name_only == "get_block_range" && ttl_from_config == TtlValue::ExpireIfReversible;
    let ttl = if is_empty_result && !is_block_range {
        // empty results shouldn't be cached
        CacheTtl::NoCache
    } else {
        match ttl_from_config {
            TtlValue::NoCache => CacheTtl::NoCache,
            TtlValue::NoExpire => CacheTtl::NoExpire,
            TtlValue::ExpireIfReversible if is_block_range => {
                if let Some(highest) = parsed_result
                    .as_ref()
                    .and_then(|v| v.get("blocks")?.as_array()?.last())
                    .and_then(block_range_entry_number)
                {
                    record_existing_block(data, highest).await;
                }
                let last_irreversible_block_number = data
                    .blockchain_state
                    .read()
                    .await
                    .last_irreversible_block_number;
                let range = parsed_result.as_ref().and_then(|v| {
                    classify_block_range(
                        mapped_method.params.as_ref(),
                        v,
                        last_irreversible_block_number,
                    )
                });
                debug!(request_id=request_id.as_str(); "{method_and_params_str} is a {range:?} block range");
                block_range_ttl(
                    range,
                    cache_key.head_scoped,
                    Duration::from_millis(data.config.drone.head_scoped_expiry_ms),
                )
            }
            TtlValue::ExpireIfReversible => {
                // we cache forever if the block is irreversible, or 9 seconds if it's reversible
                if parsed_result
                    .as_ref()
                    .is_some_and(|v| is_block_result_empty(method_name_only, v))
                {
                    debug!(request_id=request_id.as_str(); "{method_and_params_str} returned no block, not caching");
                    CacheTtl::NoCache
                } else if let Some(block_number) = parsed_result
                    .as_ref()
                    .and_then(|v| get_block_number_from_result(v, request_id))
                {
                    record_existing_block(data, block_number).await;
                    let last_irreversible_block_number = data
                        .blockchain_state
                        .read()
                        .await
                        .last_irreversible_block_number;
                    if block_number > last_irreversible_block_number {
                        CacheTtl::CacheForDuration(Duration::from_secs(9))
                    } else {
                        CacheTtl::NoExpire
                    }
                } else {
                    // we couldn't extract a block number from the result.  probably an error
                    // result, or the config has specified ExpireIfReversible for a call that isn't
                    // supported by get_block_number_from_result
                    CacheTtl::NoCache
                }
            }
            TtlValue::ExpireIfReversibleHistory {
                fallback_seconds,
                fixed_seconds,
            } => match parsed_result.as_ref() {
                Some(result_val) => {
                    let last_irreversible_block_number = data
                        .blockchain_state
                        .read()
                        .await
                        .last_irreversible_block_number;
                    let page = account_history::classify_page(
                        mapped_method.params.as_ref(),
                        result_val,
                        last_irreversible_block_number,
                    );
                    history_page_ttl(page, fallback_seconds, fixed_seconds)
                }
                None => CacheTtl::NoCache,
            },
            TtlValue::HonorUpstreamCacheControl => {
                CacheTtl::NoCache /* TODO: implement this */
            }
            TtlValue::DurationInSeconds(seconds) => {
                CacheTtl::CacheForDuration(Duration::from_secs(seconds as u64))
            }
        }
    };

    // Record backend duration metrics
    let backend_duration = backend_start.elapsed().as_secs_f64();
    data.metrics.record_backend_duration(
        &mapped_method.namespace,
        mapped_method.api.as_deref().unwrap_or(""),
        &mapped_method.method,
        &backend.name,
        backend_duration,
    );

    let backend_duration_secs = backend_duration;
    trace!(request_id=request_id.as_str(); "Upstream call succeeded, returning cache entry with ttl {:?}", ttl);

    let result_json = result_json_str.to_owned();
    let result_json_len = result_json.len() as u32;
    drop(parsed_result);
    drop(upstream_resp);
    drop(body);

    CacheEntry {
        result: Ok(ApiCallResponseData {
            result_json,
            backend_duration_secs: Some(backend_duration_secs),
        }),
        size: result_json_len,
        ttl,
    }
}

/// A request's cost to its client network, accounted when `client_cost_metrics` is on
struct RequestCost {
    /// `None` when the client address does not parse
    client_net: Option<Network>,
    response_bytes: usize,
}

/// Charges a request's cost to the client cost tracker, if there is one
fn record_client_cost(data: &AppData, cost: Option<&RequestCost>, backend_time: Option<f64>) {
    if let (Some(cost), Some(tracker)) = (cost, data.client_costs.as_ref()) {
        tracker.record(
            cost.client_net,
            backend_time.unwrap_or(0.0),
            cost.response_bytes as u64,
            Instant::now(),
        );
    }
}

/// Build a JSON access log entry for file logging
#[allow(clippy::too_many_arguments)] // one flat log record; each argument is one of its fields
fn build_access_log_json(
    client_ip: &str,
    mapped_method: &MethodAndParams,
    duration_seconds: f64,
    backend_time: Option<f64>,
    cached: bool,
    request_body_json: &str,
    request_id: &str,
    status: u16,
    cost: Option<&RequestCost>,
) -> Value {
    let now = chrono::Local::now();
    let time_local = now.format("%d/%b/%Y:%H:%M:%S %z").to_string();

    let mut entry = json!({
        "time_local": time_local,
        "status": status,
        "request": "POST / HTTP/1.1",
        "remote_addr": client_ip,
        "namespace": mapped_method.namespace,
        "api": mapped_method.api.as_deref().unwrap_or(""),
        "method": mapped_method.method,
        "request_time": duration_seconds,
        "backend_time": backend_time,
        "cache_hit": cached,
        "request_body": request_body_json,
        "request_id": request_id
    });
    if let Some(cost) = cost {
        entry["client_net"] = json!(cost.client_net.map(|network| network.to_string()));
        entry["response_bytes"] = json!(cost.response_bytes);
    }
    entry
}

/// Writes the access log entry of a finished call to the access log file, if configured, and to
/// the console when the access log format is "json"
#[allow(clippy::too_many_arguments)] // one flat log record; each argument is one of its fields
fn write_access_log(
    data: &AppData,
    client_ip: &str,
    mapped_method: &MethodAndParams,
    duration_seconds: f64,
    backend_time: Option<f64>,
    cached: bool,
    request_body_json: &str,
    request_id: &str,
    status: u16,
    cost: Option<&RequestCost>,
) {
    // Write to access log file if configured (always JSON format)
    if let Some(ref writer) = data.access_log_writer {
        let log_entry = build_access_log_json(
            client_ip,
            mapped_method,
            duration_seconds,
            backend_time,
            cached,
            request_body_json,
            request_id,
            status,
            cost,
        );
        if let Ok(mut w) = writer.lock() {
            let _ = writeln!(w, "{}", log_entry);
            if data.access_log_flush_every_line {
                let _ = w.flush();
            }
        }
    }

    // JSON access log format for console (logs after request processing with full details)
    if data.config.drone.access_log_format == "json" && log_enabled!(target: "access_log", Info) {
        let log_entry = build_access_log_json(
            client_ip,
            mapped_method,
            duration_seconds,
            backend_time,
            cached,
            request_body_json,
            request_id,
            status,
            cost,
        );
        info!(target: "access_log", "{}", log_entry);
    }
}

/// The request body as the JSON access log records it; empty when no JSON access log is written
fn access_log_request_body(data: &AppData, request: &APIRequest) -> String {
    let needs_json_logging =
        data.config.drone.access_log_format == "json" || data.access_log_writer.is_some();
    if needs_json_logging {
        serde_json::to_string(request).unwrap_or_default()
    } else {
        String::new()
    }
}

/// The debug headers' description of a call
fn tracking_info(
    data: &AppData,
    mapped_method: MethodAndParams,
    cached: bool,
) -> ResponseTrackingInfo {
    let backend_url = data
        .config
        .lookup_backend(mapped_method.get_method_name_parts())
        .map(|b| b.url.clone());
    let upstream_method = mapped_method.format_for_upstream(&data.config).method;
    ResponseTrackingInfo {
        cached,
        mapped_method,
        backend_url,
        upstream_method: Some(upstream_method),
    }
}

/// What a streamed call is recorded with once its body has been sent
struct StreamAccounting {
    data: web::Data<AppData>,
    mapped_method: MethodAndParams,
    client_ip: String,
    request_id: String,
    request_body_json: String,
    request_start: Instant,
    /// the network the cost limiter charges the backend cost to
    cost_limit_network: Option<Network>,
    /// `Some` when client cost is accounted (`client_cost_metrics`): the client's network, `None`
    /// inside when the address does not parse
    client_net: Option<Option<Network>>,
}

impl StreamAccounting {
    /// Records a streamed call once its body is done: `complete` is false when the backend or the
    /// client ended the transfer early, after `bytes` bytes.  The call is charged to the cost
    /// limiter and the client cost tracker with its backend time and the bytes actually sent.
    fn record(
        self,
        backend_name: &str,
        status: StatusCode,
        complete: bool,
        backend_seconds: f64,
        bytes: u64,
    ) {
        let data = &self.data;
        let mapped_method = &self.mapped_method;
        let api = mapped_method.api.as_deref().unwrap_or("");
        let duration_seconds = self.request_start.elapsed().as_secs_f64();

        data.metrics.record_backend_duration(
            &mapped_method.namespace,
            api,
            &mapped_method.method,
            backend_name,
            backend_seconds,
        );
        data.metrics.record_streamed_response(
            &mapped_method.namespace,
            api,
            &mapped_method.method,
            bytes,
        );
        if status.is_success() && complete {
            data.metrics.record_request_success(
                &mapped_method.namespace,
                api,
                &mapped_method.method,
                false,
                duration_seconds,
            );
        } else {
            data.metrics.record_request_error(
                &mapped_method.namespace,
                api,
                &mapped_method.method,
                -32603,
                false,
                duration_seconds,
            );
        }
        data.metrics.dec_active_requests();

        if let (Some(network), Some(limiter)) =
            (self.cost_limit_network, data.cost_limiter.as_ref())
        {
            limiter.charge(
                network,
                mapped_method.get_method_name_parts(),
                backend_seconds,
                bytes,
                Instant::now(),
            );
        }

        let cost = self.client_net.map(|client_net| RequestCost {
            client_net,
            response_bytes: bytes as usize,
        });
        record_client_cost(data, cost.as_ref(), Some(backend_seconds));

        write_access_log(
            data,
            &self.client_ip,
            mapped_method,
            duration_seconds,
            Some(backend_seconds),
            false,
            &self.request_body_json,
            &self.request_id,
            status.as_u16(),
            cost.as_ref(),
        );
    }
}

/// Starts piping a backend response to the client: a background task copies the backend's body
/// into the returned response's body as it arrives, and records the call when it is done
fn stream_to_client(
    upstream: UpstreamStream,
    tracking_info: ResponseTrackingInfo,
    accounting: StreamAccounting,
) -> StreamedResponse {
    let status = upstream.response.status();
    let headers = upstream.response.headers().clone();
    let size = upstream
        .response
        .content_length()
        .map_or(BodySize::Stream, BodySize::Sized);
    let (chunks, receiver) = mpsc::channel(STREAM_CHANNEL_CHUNKS);
    tokio::spawn(pump_upstream_body(upstream, chunks, accounting));
    StreamedResponse {
        status,
        headers,
        body: ChannelBody {
            chunks: receiver,
            size,
        },
        tracking_info,
    }
}

async fn pump_upstream_body(
    mut upstream: UpstreamStream,
    chunks: mpsc::Sender<io::Result<Bytes>>,
    accounting: StreamAccounting,
) {
    let status = upstream.response.status();
    let mut bytes: u64 = 0;
    let complete = loop {
        match upstream.response.chunk().await {
            Ok(Some(chunk)) => {
                bytes += chunk.len() as u64;
                if chunks.send(Ok(chunk)).await.is_err() {
                    debug!(request_id=accounting.request_id.as_str(); "Client went away after {bytes} bytes of a streamed response");
                    break false;
                }
            }
            Ok(None) => break true,
            Err(err) => {
                warn!(request_id=accounting.request_id.as_str(); "Backend failed after {bytes} bytes of a streamed response: {err}");
                // the error aborts the client's response; a client that is already gone needs nothing
                let _ = chunks.send(Err(io::Error::other(err))).await;
                break false;
            }
        }
    };
    let backend_seconds = upstream.started.elapsed().as_secs_f64();
    drop(upstream.response);
    accounting.record(
        &upstream.backend_name,
        status,
        complete,
        backend_seconds,
        bytes,
    );
}

/// Answers one call.  With `streamable`, a response drone will not cache may be answered with
/// the backend's response itself, unparsed (see `stream_uncached_responses`)
// The error is built at most once per request and immediately rendered, so its size costs nothing
// worth boxing it for.
#[allow(clippy::result_large_err)]
async fn handle_request(
    request: APIRequest,
    data: &web::Data<AppData>,
    client_ip: &String,
    request_id: &RequestId,
    streamable: bool,
) -> Result<Answer, ErrorStructure> {
    let request_start = Instant::now();
    data.metrics.inc_active_requests();

    // perform any requested mappings, this may give us different method names & and params
    let mapped_method =
        method_renamer::map_method_name(&data.config, &request.method, &request.params).map_err(
            |_| {
                data.metrics.dec_active_requests();
                ErrorStructure {
                    jsonrpc: request.jsonrpc.clone(),
                    id: request.id.clone(),
                    error: json!({
                        "code": -32700,
                        "message": "Unable to parse request method.",
                        "error": "Unable to parse request method."
                    }),
                    http_status: StatusCode::NOT_FOUND,
                    tracking_info: None,
                    retry_after: None,
                }
            },
        )?;

    check_for_future_block_requests(&mapped_method, data, request_id).await;

    // Simple access log format (logs before request processing)
    if data.config.drone.access_log_format == "simple" && log_enabled!(target: "access_log", Info) {
        // Get humantime for logging.
        let human_timestamp = humantime::format_rfc3339_seconds(std::time::SystemTime::now());
        if let Some(params) = &request.params {
            info!(target: "access_log",
                  "Timestamp: {} || IP: {} || Request Method: {} || Request Params: {} || Request Id: {}",
                  human_timestamp, client_ip, request.method, params, request_id.as_str())
        } else {
            info!(target: "access_log",
                  "Timestamp: {} || IP: {} || Request Method: {} || Request Id: {}",
                  human_timestamp, client_ip, request.method, request_id.as_str())
        }
    }

    // Get the result of the call.  The get_with() call below will:
    // - see if the result of the call is cached.  If so, return the result immediately
    // - if not, it checks whether some other task is currently calling the upstream to
    //   get the result of this same call.  If so, it will just share their result instead
    //   of initiating a second call
    // - otherwise, it will call the closure (request_from_upstream()) to get the result,
    //   then insert it into the cache
    //
    // notes:
    // - moka is in charge of this behavior, and it behaves the way we want, but that means
    //   we have less information about exactly what happened when we call get_with().
    //   We say that the result is "cached" if the closure didn't get executed; that could
    //   mean that the result was already in the cache, or it could mean that another task/thread
    //   was already in the process of requesting it.  That means times for some "cached" calls
    //   could be as long as non-cached calls.  Just something to be aware of.
    // - to get this "combining multiple simultaneous calls" behavior, we're inserting every
    //   result into the cache, even if it's marked as something we don't want to cache in the
    //   config (we just insert them with a TTL of zero).  That may cause some
    //   unnecessary/unwanted effects, but so far performance seems to be the same compared to
    //   an alternate implementation where the caching and combining were handled separately.
    // - streamed responses (see stream_uncached_responses) bypass the cache: NO_CACHE calls do
    //   not go through it at all, and a response over stream_min_bytes is not inserted, so
    //   the calls that waited for it make their own backend call
    let params_str = request
        .params
        .as_ref()
        .map_or("[]".to_string(), |v: &Value| v.to_string());
    let method_and_params_str = mapped_method.get_dotted_method_name() + "(" + &params_str + ")";

    // `Some` when client cost is accounted
    let client_net = data
        .config
        .drone
        .client_cost_metrics
        .then(|| Network::of_client(client_ip));

    let admission = data
        .cost_limiter
        .as_ref()
        .map_or(Admission::Exempt, |limiter| {
            limiter.admit(client_ip, Instant::now())
        });

    // get_dynamic_global_properties is never streamed: drone reads the chain state from its result
    let stream_above = (streamable
        && data.config.drone.stream_uncached_responses
        && mapped_method.method != "get_dynamic_global_properties")
        .then_some(data.config.drone.stream_min_bytes);
    // a streamed response reaches the client with the backend's JSON-RPC id, so the backend gets
    // the caller's id
    let upstream_id = if stream_above.is_some() {
        request.id.clone()
    } else {
        ID::Int(1)
    };
    let ttl = data
        .config
        .lookup_ttl(mapped_method.get_method_name_parts());
    let uncacheable = matches!(ttl, None | Some(TtlValue::NoCache));
    let cache_key = cache_key(data, &mapped_method, ttl, method_and_params_str.clone()).await;

    let mut upstream_was_called = false;
    let fetched = match admission {
        Admission::Throttled {
            network,
            retry_after,
        } => {
            // an over-budget network is still served from the cache, since hits cost the backend nothing
            match data.cache.get(&cache_key.key).await {
                Some(cache_entry) => Fetched::Buffered(cache_entry),
                None => {
                    data.metrics.dec_active_requests();
                    let network = network.to_string();
                    let retry_after_secs = retry_after.as_secs_f64().ceil().max(1.0) as u64;
                    debug!(request_id=request_id.as_str(); "cost_limit: refusing {} from {client_ip} ({network}), retry after {retry_after_secs}s", request.method);
                    data.metrics.record_cost_limit_throttled(&network);
                    data.metrics.record_request_error(
                        &mapped_method.namespace,
                        mapped_method.api.as_deref().unwrap_or(""),
                        &mapped_method.method,
                        COST_LIMIT_ERROR_CODE,
                        false,
                        request_start.elapsed().as_secs_f64(),
                    );
                    let error = throttled_error(request, &network, retry_after_secs);
                    let cost = client_net.map(|client_net| RequestCost {
                        client_net,
                        response_bytes: error.error.to_string().len(),
                    });
                    record_client_cost(data, cost.as_ref(), None);
                    return Err(error);
                }
            }
        }
        Admission::Exempt | Admission::Allowed(_) if stream_above.is_some() && uncacheable => {
            stream_from_upstream(
                data,
                &mapped_method,
                &method_and_params_str,
                upstream_id,
                request_id,
            )
            .await
        }
        Admission::Exempt | Admission::Allowed(_) => {
            let mut oversized = None;
            let cached = data
                .cache
                .try_get_with_by_ref(&cache_key.key, async {
                    upstream_was_called = true;
                    request_from_upstream(
                        data.clone(),
                        mapped_method.clone(),
                        cache_key.key.clone(),
                        cache_key.head_scoped,
                        upstream_id.clone(),
                        stream_above,
                        request_id,
                    )
                    .await
                    .map_err(|upstream| {
                        oversized = Some(*upstream);
                        StreamedInstead
                    })
                })
                .await;
            match (cached, oversized) {
                (Ok(cache_entry), _) => Fetched::Buffered(cache_entry),
                (Err(_), Some(upstream)) => Fetched::Streamed(upstream),
                // another call's backend response was over stream_min_bytes, and is streamed to it
                (Err(_), None) => {
                    stream_from_upstream(
                        data,
                        &mapped_method,
                        &method_and_params_str,
                        upstream_id,
                        request_id,
                    )
                    .await
                }
            }
        }
    };

    let cache_entry = match fetched {
        Fetched::Buffered(cache_entry) => cache_entry,
        Fetched::Streamed(upstream) => {
            // the backend cost and the bytes are charged (cost limit and client cost) by
            // StreamAccounting::record, once the body has been sent
            let cost_limit_network = match admission {
                Admission::Allowed(network) => Some(network),
                Admission::Exempt | Admission::Throttled { .. } => None,
            };
            let accounting = StreamAccounting {
                data: data.clone(),
                mapped_method: mapped_method.clone(),
                client_ip: client_ip.clone(),
                request_id: request_id.as_str().to_string(),
                request_body_json: access_log_request_body(data, &request),
                request_start,
                cost_limit_network,
                client_net,
            };
            return Ok(Answer::Streamed(stream_to_client(
                upstream,
                tracking_info(data, mapped_method, false),
                accounting,
            )));
        }
    };

    if let (Admission::Allowed(network), Some(limiter), true) =
        (admission, data.cost_limiter.as_ref(), upstream_was_called)
    {
        let backend_seconds = match &cache_entry.result {
            Ok(response) => response.backend_duration_secs,
            Err(error) => error.backend_duration_secs,
        };
        limiter.charge(
            network,
            mapped_method.get_method_name_parts(),
            backend_seconds.unwrap_or(0.0),
            cache_entry.size as u64,
            Instant::now(),
        );
    }

    let duration_seconds = request_start.elapsed().as_secs_f64();
    data.metrics.dec_active_requests();

    // Serialize request body early for JSON access logging (before request is moved)
    let request_body_json = access_log_request_body(data, &request);

    match cache_entry.result {
        Ok(api_call_response) => {
            trace!(request_id=request_id.as_str(); "Result was a regular non-error response, upstream_was_called = {upstream_was_called}");
            let backend_duration_secs = api_call_response.backend_duration_secs;
            let cached = !upstream_was_called;

            // Record success metrics
            data.metrics.record_request_success(
                &mapped_method.namespace,
                mapped_method.api.as_deref().unwrap_or(""),
                &mapped_method.method,
                cached,
                duration_seconds,
            );

            let backend_time: Option<f64> = if cached { None } else { backend_duration_secs };
            let cost = client_net.map(|client_net| RequestCost {
                client_net,
                response_bytes: api_call_response.result_json.len(),
            });
            record_client_cost(data, cost.as_ref(), backend_time);
            write_access_log(
                data,
                client_ip,
                &mapped_method,
                duration_seconds,
                backend_time,
                cached,
                &request_body_json,
                request_id.as_str(),
                200,
                cost.as_ref(),
            );

            // Construct tracking_info from mapped_method (not from cache entry)
            Ok(Answer::Result(APICallResponse {
                jsonrpc: request.jsonrpc,
                id: request.id,
                result_json: api_call_response.result_json,
                tracking_info: Some(tracking_info(data, mapped_method, cached)),
            }))
        }
        Err(error_data) => {
            trace!(request_id=request_id.as_str(); "Result was an error response, upstream_was_called = {upstream_was_called}, http status should be {}", error_data.http_status);
            let backend_duration_secs = error_data.backend_duration_secs;
            let error_http_status = error_data.http_status;
            let response = ErrorStructure {
                jsonrpc: request.jsonrpc.clone(),
                id: request.id,
                error: error_data.error.clone(),
                http_status: error_http_status,
                tracking_info: None,
                retry_after: None,
            };
            let cached = !upstream_was_called;

            // Record error metrics - extract error code from JSON error object
            let error_code = error_data
                .error
                .get("code")
                .and_then(|c| c.as_i64())
                .unwrap_or(-32000) as i32;
            data.metrics.record_request_error(
                &mapped_method.namespace,
                mapped_method.api.as_deref().unwrap_or(""),
                &mapped_method.method,
                error_code,
                cached,
                duration_seconds,
            );

            let backend_time: Option<f64> = if cached { None } else { backend_duration_secs };
            let cost = client_net.map(|client_net| RequestCost {
                client_net,
                response_bytes: error_data.error.to_string().len(),
            });
            record_client_cost(data, cost.as_ref(), backend_time);
            write_access_log(
                data,
                client_ip,
                &mapped_method,
                duration_seconds,
                backend_time,
                cached,
                &request_body_json,
                request_id.as_str(),
                error_http_status.as_u16(),
                cost.as_ref(),
            );

            Err(response)
        }
    }
}

/// The answer to a cache-missing request from a network that is over its cost budget
fn throttled_error(request: APIRequest, network: &str, retry_after_secs: u64) -> ErrorStructure {
    ErrorStructure {
        jsonrpc: request.jsonrpc,
        id: request.id,
        error: json!({
            "code": COST_LIMIT_ERROR_CODE,
            "message": "Too many expensive requests from your network, retry later.",
            "error": format!("Backend cost budget of {network} exceeded, retry after {retry_after_secs} seconds."),
            "retry_after": retry_after_secs
        }),
        http_status: StatusCode::TOO_MANY_REQUESTS,
        tracking_info: None,
        retry_after: Some(retry_after_secs),
    }
}

/// The client's address, resolved from the request's `CF-Connecting-IP` / `X-Forwarded-For`
/// headers and its peer as `resolver` allows
fn resolve_client_ip(req: &HttpRequest, resolver: &ClientIpResolver) -> String {
    let header = |name: &str| {
        req.headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
    };
    resolver
        .resolve(
            header("CF-Connecting-IP"),
            header("X-Forwarded-For"),
            req.peer_addr().unwrap().ip(),
        )
        .to_string()
}

async fn api_call(
    req: HttpRequest,
    call: web::Json<APICall>,
    data: web::Data<AppData>,
    request_id: RequestId,
) -> impl Responder {
    let user_ip = resolve_client_ip(&req, &data.client_ip_resolver);

    match call.0 {
        APICall::Single(request) => {
            let result = handle_request(request, &data, &user_ip, &request_id, true).await;
            match result {
                Ok(Answer::Streamed(streamed)) => {
                    let mut reply_builder = HttpResponse::build(streamed.status);
                    for (name, value) in streamed
                        .headers
                        .iter()
                        .filter(|(name, _)| !is_hop_by_hop_header(name))
                    {
                        reply_builder.append_header((name.clone(), value.clone()));
                    }
                    reply_builder.insert_header(("Drone-Version", DRONE_VERSION));
                    if data.config.drone.add_jussi_headers {
                        streamed.tracking_info.into_headers(&mut reply_builder);
                    }
                    reply_builder.body(streamed.body)
                }
                Ok(Answer::Result(response)) => {
                    let mut reply_builder = HttpResponse::Ok();
                    reply_builder.insert_header(("Drone-Version", DRONE_VERSION));
                    if data.config.drone.add_jussi_headers {
                        if let Some(tracking_info) = response.tracking_info {
                            tracking_info.into_headers(&mut reply_builder);
                        }
                    }
                    let id_json = serde_json::to_string(&response.id).unwrap();
                    reply_builder.content_type("application/json").body(format!(
                        r#"{{"jsonrpc":"{}","result":{},"id":{}}}"#,
                        response.jsonrpc, response.result_json, id_json
                    ))
                }
                Err(err) => {
                    debug!(request_id=request_id.as_str(); "Constructing HttpResponse for an Err, status should be {}", err.http_status);
                    let mut reply_builder = HttpResponse::build(err.http_status);
                    reply_builder.insert_header(("Drone-Version", DRONE_VERSION));
                    if let Some(retry_after) = err.retry_after {
                        reply_builder.insert_header(("Retry-After", retry_after.to_string()));
                    }
                    if let Some(tracking_info) = err.tracking_info {
                        tracking_info.into_headers(&mut reply_builder);
                    }
                    reply_builder.json(json!({
                        "jsonrpc": err.jsonrpc,
                        "id": err.id,
                        "error": err.error
                    }))
                }
            }
        }
        APICall::Batch(requests) => {
            if requests.len() > 100 {
                return HttpResponse::InternalServerError().json(json!({
                    "jsonrpc": "2.0".to_string(),
                    "id": 0,
                    "error": json!({
                        "code": -32600,
                        "message": "Request parameter error.",
                        "error": "Batch size too large, maximum allowed is 100."
                    }),
                }));
            }

            let mut responses: Vec<String> = Vec::new();
            // we'll say that the result was cached if all non-error responses came from the cache.
            // the "cached" property isn't particularly useful for batch requests, so don't
            // overthink it
            let mut cached = true;
            // a batch answers 200 with per-request errors; Retry-After covers its throttled requests
            let mut retry_after: Option<u64> = None;
            for request in requests {
                let result = handle_request(request, &data, &user_ip, &request_id, false).await;
                match result {
                    Ok(Answer::Streamed(_)) => {
                        unreachable!("batch calls are handled without streaming")
                    }
                    Ok(Answer::Result(response)) => {
                        if !response.tracking_info.is_some_and(|v| v.cached) {
                            cached = false;
                        }
                        let id_json = serde_json::to_string(&response.id).unwrap();
                        responses.push(format!(
                            r#"{{"jsonrpc":"{}","result":{},"id":{}}}"#,
                            response.jsonrpc, response.result_json, id_json
                        ));
                    }
                    Err(err) => {
                        retry_after = retry_after.max(err.retry_after);
                        let id_json = serde_json::to_string(&err.id).unwrap();
                        let error_json = serde_json::to_string(&err.error).unwrap();
                        responses.push(format!(
                            r#"{{"jsonrpc":"{}","id":{},"error":{}}}"#,
                            err.jsonrpc, id_json, error_json
                        ));
                    }
                }
            }
            let body = format!("[{}]", responses.join(","));
            let mut reply_builder = HttpResponse::Ok();
            reply_builder
                .insert_header(("Drone-Version", DRONE_VERSION))
                .insert_header(("Cache-Status", cached.to_string()));
            if let Some(retry_after) = retry_after {
                reply_builder.insert_header(("Retry-After", retry_after.to_string()));
            }
            reply_builder.content_type("application/json").body(body)
        }
    }
}

struct AppData {
    cache: Cache<String, CacheEntry>,
    webclient: Client,
    config: AppConfig,
    blockchain_state: Arc<RwLock<BlockchainState>>,
    metrics: Arc<DroneMetrics>,
    access_log_writer: Option<Arc<Mutex<BufWriter<File>>>>,
    access_log_flush_every_line: bool,
    cost_limiter: Option<Arc<CostLimiter>>,
    client_costs: Option<ClientCostTracker>,
    client_ip_resolver: ClientIpResolver,
}

fn build_cache(max_capacity: u64) -> Cache<String, CacheEntry> {
    // helpers for the cach
    let expiry = MyExpiry;
    let eviction_listener = |key, _value, cause| {
        debug!("Evicted key {key}. Cause: {cause:?}");
    };
    let weigher = |_key: &String, value: &CacheEntry| -> u32 { value.size };

    Cache::builder()
        .max_capacity(max_capacity)
        .expire_after(expiry)
        .eviction_listener(eviction_listener)
        .weigher(weigher)
        .build()
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    env_logger::init();
    // Load config.
    let app_config = config::parse_file("config.yaml");

    let cost_limiter = CostLimiter::from_config(&app_config.cost_limit)
        .unwrap_or_else(|e| panic!("Invalid cost_limit config: {}", e))
        .map(Arc::new);

    let client_costs = ClientCostTracker::from_config(&app_config.drone)
        .unwrap_or_else(|e| panic!("Invalid client cost config: {}", e));

    let client_ip_resolver = ClientIpResolver::from_config(&app_config.drone)
        .unwrap_or_else(|e| panic!("Invalid drone.trusted_proxies config: {}", e));

    // Initialize metrics
    let metrics = Arc::new(DroneMetrics::new(&app_config.drone.metrics_namespace));

    let cache = build_cache(app_config.drone.cache_max_capacity);

    // Clone cache and metrics for background task
    let cache_for_metrics = cache.clone();
    let metrics_for_task = Arc::clone(&metrics);

    // Spawn background task to update cache metrics every 15 seconds
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(15));
        loop {
            interval.tick().await;
            let size_bytes = cache_for_metrics.weighted_size();
            let entry_count = cache_for_metrics.entry_count();
            metrics_for_task.update_cache_metrics(size_bytes, entry_count);
        }
    });

    // Spawn background task to refresh the cost limiter's usage gauge (and forget drained
    // networks) every 15 seconds
    if let Some(ref limiter) = cost_limiter {
        info!("cost_limit enabled: {:?}", app_config.cost_limit);
        let limiter_for_task = Arc::clone(limiter);
        let metrics_for_task = Arc::clone(&metrics);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(15));
            loop {
                interval.tick().await;
                let ratios: Vec<(String, &str, f64)> = limiter_for_task
                    .usage_ratios(Instant::now())
                    .into_iter()
                    .filter(|usage| usage.ratio >= COST_LIMIT_GAUGE_MIN_RATIO)
                    .map(|usage| (usage.network.to_string(), usage.resource, usage.ratio))
                    .collect();
                metrics_for_task.update_cost_limit_usage(
                    ratios
                        .iter()
                        .map(|(network, resource, ratio)| (network.as_str(), *resource, *ratio)),
                );
            }
        });
    }

    // Initialize access log file if configured
    // Use 32KB buffer (same as nginx default) for high-throughput scenarios
    const ACCESS_LOG_BUFFER_SIZE: usize = 32 * 1024;

    let access_log_writer = if !app_config.drone.access_log_file.is_empty() {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&app_config.drone.access_log_file)
            .unwrap_or_else(|e| {
                panic!(
                    "Failed to open access log file '{}': {}",
                    app_config.drone.access_log_file, e
                )
            });
        info!(
            "Access log file enabled: {}",
            app_config.drone.access_log_file
        );
        Some(Arc::new(Mutex::new(BufWriter::with_capacity(
            ACCESS_LOG_BUFFER_SIZE,
            file,
        ))))
    } else {
        None
    };

    // Spawn background task to flush access log every 5 seconds (unless flush_every_line is enabled)
    if let Some(ref writer) = access_log_writer {
        if !app_config.drone.access_log_flush_every_line {
            let writer_for_flush = Arc::clone(writer);
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(5));
                loop {
                    interval.tick().await;
                    if let Ok(mut w) = writer_for_flush.lock() {
                        let _ = w.flush();
                    }
                }
            });
        }
    }

    let access_log_flush_every_line = app_config.drone.access_log_flush_every_line;

    let app_data = web::Data::new(AppData {
        cache,
        webclient: ClientBuilder::new()
            .pool_max_idle_per_host(app_config.drone.middleware_connection_threads)
            .pool_idle_timeout(Duration::from_secs(90))
            .timeout(Duration::from_secs(90))
            .build()
            .unwrap(),
        config: app_config.clone(),
        blockchain_state: Arc::new(RwLock::new(BlockchainState::new())),
        metrics,
        access_log_writer,
        access_log_flush_every_line,
        cost_limiter,
        client_costs,
        client_ip_resolver,
    });

    if app_config.drone.head_poll_interval_ms > 0 {
        tokio::spawn(poll_head_block(
            app_data.clone(),
            Duration::from_millis(app_config.drone.head_poll_interval_ms),
        ));
    }

    let metrics_enabled = app_config.drone.metrics_enabled;
    let metrics_path = app_config.drone.metrics_path.clone();
    #[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
    let debug_endpoints_enabled = app_config.drone.debug_endpoints_enabled;

    info!("Drone is running on port {}.", app_config.drone.port);
    if metrics_enabled {
        info!("Prometheus metrics enabled at {}", metrics_path);
    }

    HttpServer::new(move || {
        let mut app = App::new()
            .wrap(RequestIdentifier::with_uuid().use_incoming_id(IdReuse::UseIncoming))
            .wrap(Condition::new(
                app_config.drone.add_cors_headers,
                Cors::permissive(),
            ))
            .app_data(
                web::JsonConfig::default()
                    .content_type(|_| true)
                    .content_type_required(false)
                    .limit(1024 * 100),
            ) // 100kb
            .app_data(app_data.clone())
            .route("/", web::get().to(index))
            .route("/", web::post().to(api_call))
            .route("/health", web::get().to(index))
            .route("/cache-entries", web::get().to(cache_entries))
            .route("/cache-size", web::get().to(cache_size));

        // Add metrics endpoint if enabled
        if metrics_enabled {
            app = app.route(&metrics_path, web::get().to(metrics_handler));
        }

        #[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
        if debug_endpoints_enabled {
            app = app.route(
                "/debug/jemalloc_stats",
                web::get().to(jemalloc_stats_handler),
            );
            app = app.route("/debug/heap_profile", web::get().to(heap_profile_handler));
        }

        app
    })
    .bind((app_config.drone.hostname, app_config.drone.port))?
    .run()
    .await
}

#[cfg(test)]
mod tests {
    use super::{
        api_call, block_range_ttl, build_cache, classify_block_range, config, history_page_ttl,
        is_block_result_empty, is_empty_result, metrics_handler, poll_head_block,
        resolve_client_ip, AppData, BlockRange, BlockchainState, CacheTtl, ChannelBody,
        ClientCostTracker, ClientIpResolver, CostLimiter, DroneMetrics, HistoryPage,
        UpstreamJsonRpcResponse,
    };
    use actix_request_identifier::RequestIdentifier;
    use actix_web::body::{BodySize, MessageBody};
    use actix_web::web::Bytes;
    use actix_web::{test as actix_test, web, App, HttpResponse, HttpServer};
    use serde_json::{json, Value};
    use std::collections::HashMap;
    use std::fs::File;
    use std::io::BufWriter;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::{mpsc, RwLock};

    /// The moka expiry the TTL maps to: `None` never expires, `Some(ZERO)` is not cached
    fn expiry(ttl: CacheTtl) -> Option<Duration> {
        match ttl {
            CacheTtl::CacheForDuration(duration) => Some(duration),
            CacheTtl::NoCache => Some(Duration::ZERO),
            CacheTtl::NoExpire => None,
        }
    }

    #[test]
    fn get_block_without_a_block_is_empty() {
        // appbase block_api.get_block / get_block_header for a block not produced yet
        assert!(is_block_result_empty("get_block", &json!({})));
        assert!(is_block_result_empty("get_block_header", &json!({})));
        // hived (condenser / database_api) shape
        assert!(is_block_result_empty("get_block", &json!(null)));
        assert!(is_block_result_empty("get_block_header", &json!(null)));
    }

    #[test]
    fn get_block_with_a_block_is_not_empty() {
        let block_id = "04c9b5a0e1a6c1f0e7b5d3c2a1f0e9d8c7b6a5f4";
        assert!(!is_block_result_empty(
            "get_block",
            &json!({"block": {"block_id": block_id}})
        ));
        assert!(!is_block_result_empty(
            "get_block_header",
            &json!({"header": {"previous": block_id}})
        ));
        assert!(!is_block_result_empty(
            "get_block",
            &json!({"block_id": block_id, "transactions": []})
        ));
        assert!(!is_block_result_empty(
            "get_block_header",
            &json!({"previous": block_id})
        ));
    }

    #[test]
    fn other_methods_are_never_treated_as_empty_blocks() {
        // a misconfigured EXPIRE_IF_REVERSIBLE method must still reach the ERROR path
        assert!(!is_block_result_empty("get_accounts", &json!({})));
        assert!(!is_block_result_empty(
            "get_dynamic_global_properties",
            &json!({"head_block_number": 1})
        ));
    }

    #[test]
    fn empty_results_are_recognized_however_they_are_spaced() {
        for empty in [
            "null",
            "[]",
            "[ ]",
            r#"{"blocks":[]}"#,
            r#"{"blocks": []}"#,
            "{ \"blocks\" :\n[ ] }",
        ] {
            assert!(is_empty_result(empty), "{empty} is empty");
        }
        for not_empty in [
            "{}",
            "[1]",
            r#"{"blocks": [{"block_id": "00000001"}]}"#,
            r#"{"other": [], "blocks": []}"#,
            r#""blocks""#,
        ] {
            assert!(!is_empty_result(not_empty), "{not_empty} is not empty");
        }
    }

    /// A `get_block_range` answer entry for block `n`, as block_api returns it
    fn range_block(n: u32) -> Value {
        json!({"block_id": format!("{n:08x}{}", "0".repeat(32)), "transaction_ids": []})
    }

    fn range_params(start: u32, count: u32) -> Value {
        json!({"starting_block_num": start, "count": count})
    }

    #[test]
    fn complete_irreversible_block_range_never_changes() {
        let blocks: Vec<Value> = (100..105).map(range_block).collect();
        let result = json!({ "blocks": blocks });
        assert_eq!(
            classify_block_range(Some(&range_params(100, 5)), &result, 104),
            Some(BlockRange::Irreversible)
        );
        assert_eq!(
            classify_block_range(Some(&json!([100, 5])), &result, 200),
            Some(BlockRange::Irreversible)
        );
    }

    #[test]
    fn reversible_partial_and_empty_block_ranges_are_head_scoped() {
        let blocks: Vec<Value> = (100..105).map(range_block).collect();
        let complete = json!({ "blocks": blocks });
        // reaches past LIB
        assert_eq!(
            classify_block_range(Some(&range_params(100, 5)), &complete, 103),
            Some(BlockRange::HeadScoped)
        );
        // partial: the range runs past head, even with the returned blocks irreversible
        assert_eq!(
            classify_block_range(Some(&range_params(100, 10)), &complete, 200),
            Some(BlockRange::HeadScoped)
        );
        // empty, as hafah and hived space it
        for empty in [r#"{"blocks": []}"#, r#"{"blocks":[]}"#] {
            let result: Value = serde_json::from_str(empty).unwrap();
            assert_eq!(
                classify_block_range(Some(&range_params(105, 1)), &result, 200),
                Some(BlockRange::HeadScoped)
            );
        }
        // not a get_block_range call or answer
        assert_eq!(classify_block_range(None, &complete, 200), None);
        assert_eq!(
            classify_block_range(Some(&range_params(100, 0)), &complete, 200),
            None
        );
        assert_eq!(
            classify_block_range(Some(&range_params(100, 5)), &json!({}), 200),
            None
        );
    }

    #[test]
    fn head_scoped_block_range_entries_expire_after_the_cap() {
        let cap = Duration::from_secs(3);
        for range in [BlockRange::Irreversible, BlockRange::HeadScoped] {
            assert_eq!(expiry(block_range_ttl(Some(range), true, cap)), Some(cap));
        }
        assert_eq!(
            expiry(block_range_ttl(Some(BlockRange::Irreversible), false, cap)),
            None
        );
        assert_eq!(
            expiry(block_range_ttl(Some(BlockRange::HeadScoped), false, cap)),
            Some(Duration::ZERO)
        );
        assert_eq!(
            expiry(block_range_ttl(None, true, cap)),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn fixed_history_page_is_cached_for_fixed_seconds_not_forever() {
        let ttl = expiry(history_page_ttl(HistoryPage::Fixed, 6, 3600))
            .expect("fixed pages must not be cached forever");
        assert!(ttl > Duration::from_secs(12));
        assert_eq!(ttl, Duration::from_secs(3600));
        assert_eq!(
            expiry(history_page_ttl(HistoryPage::Fixed, 6, 600)),
            Some(Duration::from_secs(600))
        );
    }

    #[test]
    fn mutable_and_empty_history_pages_ignore_fixed_seconds() {
        assert_eq!(
            expiry(history_page_ttl(HistoryPage::Mutable, 6, 600)),
            Some(Duration::from_secs(6))
        );
        assert_eq!(
            expiry(history_page_ttl(HistoryPage::Empty, 6, 600)),
            Some(Duration::ZERO)
        );
    }

    // The issue #1 fix relies on `Option<Option<Box<RawValue>>>` + `#[serde(default)]`
    // distinguishing an absent `result` key from an explicit `"result": null`. If this ever
    // regressed (e.g. someone "simplified" it back to `Option<Box<RawValue>>`), a backend error
    // body with neither key would again be masked as a legitimate null result.
    #[test]
    fn result_key_presence_is_distinguishable() {
        // Present value -> Some(Some(_))
        let v: UpstreamJsonRpcResponse = serde_json::from_str(r#"{"result":5}"#).unwrap();
        assert!(matches!(v.result, Some(Some(_))));
        assert!(v.error.is_none());

        // Explicit null -> Some(None) (a legitimate empty result, must NOT be treated as an error)
        let n: UpstreamJsonRpcResponse = serde_json::from_str(r#"{"result":null}"#).unwrap();
        assert!(matches!(n.result, Some(None)));

        // Non-JSON-RPC error body (no result, no error keys) -> None (the masked-error case)
        let e: UpstreamJsonRpcResponse = serde_json::from_str(
            r#"{"code":"57014","message":"canceling statement due to statement timeout"}"#,
        )
        .unwrap();
        assert!(e.result.is_none());
        assert!(e.error.is_none());
    }

    /// A resolver for the `drone` section with `drone_yaml` (`key: value, ...`) added
    fn client_ip_resolver(drone_yaml: &str) -> ClientIpResolver {
        let drone: config::DroneConfig = serde_yaml::from_str(&format!(
            "{{port: 0, hostname: h, cache_max_capacity: 1, operator_message: m, middleware_connection_threads: 1, {drone_yaml}}}"
        ))
        .unwrap();
        ClientIpResolver::from_config(&drone).unwrap()
    }

    #[test]
    fn client_ip_comes_from_x_forwarded_for_only_when_trusted() {
        let peer = "10.0.0.1:5000".parse().unwrap();
        let spoofed = actix_test::TestRequest::default()
            .peer_addr(peer)
            .insert_header(("X-Forwarded-For", "1.2.3.4, 203.0.113.7"))
            .to_http_request();
        assert_eq!(
            resolve_client_ip(&spoofed, &client_ip_resolver("trust_forwarded_for: true")),
            "203.0.113.7"
        );
        assert_eq!(
            resolve_client_ip(&spoofed, &client_ip_resolver("")),
            "10.0.0.1"
        );
    }

    #[test]
    fn client_ip_comes_from_cf_connecting_ip_only_when_enabled_and_the_peer_is_trusted() {
        let request = |peer: &str| {
            actix_test::TestRequest::default()
                .peer_addr(peer.parse().unwrap())
                .insert_header(("CF-Connecting-IP", "203.0.113.7"))
                .insert_header(("X-Forwarded-For", "198.51.100.4"))
                .to_http_request()
        };
        let trusted = "trusted_proxies: [10.0.0.0/8]";
        let from_proxy = request("10.0.0.1:5000");
        let direct = request("192.0.2.5:5000");

        assert_eq!(
            resolve_client_ip(&from_proxy, &client_ip_resolver("")),
            "10.0.0.1"
        );
        assert_eq!(
            resolve_client_ip(
                &from_proxy,
                &client_ip_resolver(&format!("trust_forwarded_for: true, {trusted}"))
            ),
            "198.51.100.4"
        );
        let cf_on = client_ip_resolver(&format!("trust_cf_connecting_ip: true, {trusted}"));
        assert_eq!(resolve_client_ip(&from_proxy, &cf_on), "203.0.113.7");
        assert_eq!(resolve_client_ip(&direct, &cf_on), "192.0.2.5");
    }

    const BACKEND_RESULT_BYTES: usize = 1000;

    /// Starts a backend answering every call with a string result of `BACKEND_RESULT_BYTES`
    /// characters, and returns its URL and its call counter
    fn start_backend() -> (String, Arc<AtomicUsize>) {
        start_slow_backend(Duration::ZERO)
    }

    /// `start_backend`, answering each call after `delay`
    fn start_slow_backend(delay: Duration) -> (String, Arc<AtomicUsize>) {
        start_backend_after(delay, |_| {
            HttpResponse::Ok()
                .content_type("application/json")
                .body(format!(
                    r#"{{"jsonrpc":"2.0","result":"{}","id":1}}"#,
                    "x".repeat(BACKEND_RESULT_BYTES)
                ))
        })
    }

    /// Starts a backend answering every call (its JSON body) with `reply`, and returns its URL
    /// and its call counter
    fn start_backend_with<F>(reply: F) -> (String, Arc<AtomicUsize>)
    where
        F: Fn(Value) -> HttpResponse + Clone + Send + 'static,
    {
        start_backend_after(Duration::ZERO, reply)
    }

    /// `start_backend_with`, answering each call after `delay`
    fn start_backend_after<F>(delay: Duration, reply: F) -> (String, Arc<AtomicUsize>)
    where
        F: Fn(Value) -> HttpResponse + Clone + Send + 'static,
    {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_server = calls.clone();
        let server = HttpServer::new(move || {
            let calls = calls_for_server.clone();
            let reply = reply.clone();
            App::new().route(
                "/",
                web::post().to(move |body: web::Json<Value>| {
                    let calls = calls.clone();
                    let reply = reply.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        actix_web::rt::time::sleep(delay).await;
                        reply(body.into_inner())
                    }
                }),
            )
        })
        .workers(1)
        .bind(("127.0.0.1", 0))
        .unwrap();
        let url = format!("http://{}", server.addrs()[0]);
        actix_web::rt::spawn(server.run());
        (url, calls)
    }

    fn app_data(backend_url: &str, cost_limit_yaml: &str) -> AppData {
        app_data_with(backend_url, cost_limit_yaml, "")
    }

    /// `app_data` with `drone_yaml` (`key: value, ...`) added to the `drone` section
    fn app_data_with(backend_url: &str, cost_limit_yaml: &str, drone_yaml: &str) -> AppData {
        app_data_with_ttls(backend_url, cost_limit_yaml, drone_yaml, "{appbase: 60}")
    }

    /// `app_data_with`, with `ttls_yaml` as the `ttls` section
    fn app_data_with_ttls(
        backend_url: &str,
        cost_limit_yaml: &str,
        drone_yaml: &str,
        ttls_yaml: &str,
    ) -> AppData {
        let drone_yaml = if drone_yaml.is_empty() {
            String::new()
        } else {
            format!(", {drone_yaml}")
        };
        static CONFIG_FILES: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "drone-cost-limit-test-{}-{}.yaml",
            std::process::id(),
            CONFIG_FILES.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::write(&path, format!(r#"
drone: {{port: 0, hostname: 127.0.0.1, cache_max_capacity: 10000000, operator_message: test, middleware_connection_threads: 1, add_jussi_headers: true, trust_forwarded_for: true{drone_yaml}}}
backends: {{hived: "{backend_url}"}}
translate_to_appbase: []
urls: {{appbase: hived}}
ttls: {ttls_yaml}
timeouts: {{appbase: 3}}
equivalent_methods: {{}}
cost_limit: {cost_limit_yaml}
"#)).unwrap();
        let app_config = config::parse_file(path.to_str().unwrap());
        std::fs::remove_file(&path).unwrap();
        AppData {
            cache: build_cache(app_config.drone.cache_max_capacity),
            webclient: reqwest::Client::new(),
            cost_limiter: CostLimiter::from_config(&app_config.cost_limit)
                .unwrap()
                .map(Arc::new),
            client_costs: ClientCostTracker::from_config(&app_config.drone).unwrap(),
            client_ip_resolver: ClientIpResolver::from_config(&app_config.drone).unwrap(),
            config: app_config,
            blockchain_state: Arc::new(RwLock::new(BlockchainState::new())),
            metrics: Arc::new(DroneMetrics::new("drone_test")),
            access_log_writer: None,
            access_log_flush_every_line: false,
        }
    }

    fn call(client_ip: &str, body: Value) -> actix_test::TestRequest {
        actix_test::TestRequest::post()
            .uri("/")
            .peer_addr("10.0.0.1:5000".parse().unwrap())
            .insert_header(("X-Forwarded-For", client_ip))
            .set_json(body)
    }

    fn get_accounts(account: &str) -> Value {
        json!({"jsonrpc": "2.0", "id": 1, "method": "condenser_api.get_accounts", "params": [[account]]})
    }

    #[actix_web::test]
    async fn spoofed_x_forwarded_for_entries_do_not_escape_the_cost_limit() {
        let (backend_url, _backend_calls) = start_backend();
        // two misses (about 2 x 1000 bytes) exceed the budget
        let data = web::Data::new(app_data_with(
            &backend_url,
            "{enabled: true, window_seconds: 60, response_bytes: 1500}",
            "trusted_proxies: [10.0.0.0/8]",
        ));
        let app = actix_test::init_service(
            App::new()
                .wrap(RequestIdentifier::with_uuid())
                .app_data(data.clone())
                .route("/", web::post().to(api_call)),
        )
        .await;

        // the client sends a fresh X-Forwarded-For each time; the proxy appends its real address
        let mut statuses = Vec::new();
        for (spoofed, account) in [("1.2.3.4", "a"), ("5.6.7.8", "b"), ("9.10.11.12", "c")] {
            let response = actix_test::call_service(
                &app,
                call(&format!("{spoofed}, 203.0.113.7"), get_accounts(account)).to_request(),
            )
            .await;
            statuses.push(response.status().as_u16());
        }
        assert_eq!(statuses, [200, 200, 429]);
    }

    #[actix_web::test]
    async fn rotating_cf_connecting_ip_does_not_escape_the_cost_limit() {
        let (backend_url, _backend_calls) = start_backend();
        // two misses (about 2 x 1000 bytes) exceed the budget
        let data = web::Data::new(app_data_with(
            &backend_url,
            "{enabled: true, window_seconds: 60, response_bytes: 1500}",
            "",
        ));
        let app = actix_test::init_service(
            App::new()
                .wrap(RequestIdentifier::with_uuid())
                .app_data(data.clone())
                .route("/", web::post().to(api_call)),
        )
        .await;

        let mut statuses = Vec::new();
        for (spoofed, account) in [("1.2.3.4", "a"), ("5.6.7.8", "b"), ("9.10.11.12", "c")] {
            let request = call("203.0.113.7", get_accounts(account))
                .insert_header(("CF-Connecting-IP", spoofed))
                .to_request();
            statuses.push(
                actix_test::call_service(&app, request)
                    .await
                    .status()
                    .as_u16(),
            );
        }
        assert_eq!(statuses, [200, 200, 429]);
    }

    #[actix_web::test]
    async fn network_over_its_byte_budget_gets_429_for_misses_but_keeps_its_cache_hits() {
        let (backend_url, backend_calls) = start_backend();
        // two misses (about 2 x 1000 bytes) exceed the budget
        let data = web::Data::new(app_data(
            &backend_url,
            "{enabled: true, window_seconds: 60, response_bytes: 1500, allowlist: [192.0.2.0/24]}",
        ));
        let app = actix_test::init_service(
            App::new()
                .wrap(RequestIdentifier::with_uuid())
                .app_data(data.clone())
                .route("/", web::post().to(api_call)),
        )
        .await;

        for (client_ip, account) in [("203.0.113.7", "a"), ("203.0.113.8", "b")] {
            let response =
                actix_test::call_service(&app, call(client_ip, get_accounts(account)).to_request())
                    .await;
            assert_eq!(response.status(), 200);
        }
        assert_eq!(backend_calls.load(Ordering::SeqCst), 2);

        // another address of the same /24: refused without calling the backend
        let response =
            actix_test::call_service(&app, call("203.0.113.9", get_accounts("c")).to_request())
                .await;
        assert_eq!(response.status(), 429);
        let retry_after: u64 = response
            .headers()
            .get("Retry-After")
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!((1..=60).contains(&retry_after), "Retry-After {retry_after}");
        let body: Value = actix_test::read_body_json(response).await;
        assert_eq!(body["error"]["code"], -32029);
        assert_eq!(body["id"], 1);
        assert_eq!(backend_calls.load(Ordering::SeqCst), 2);

        // its cache hits are still served
        let response =
            actix_test::call_service(&app, call("203.0.113.9", get_accounts("a")).to_request())
                .await;
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers().get("X-Jussi-Cache-Hit").unwrap(), "true");

        // in a batch, the misses get the error and the hits their result
        let batch = json!([get_accounts("a"), get_accounts("f")]);
        let response =
            actix_test::call_service(&app, call("203.0.113.9", batch).to_request()).await;
        assert_eq!(response.status(), 200);
        assert!(response.headers().contains_key("Retry-After"));
        let body: Value = actix_test::read_body_json(response).await;
        assert_eq!(
            body[0]["result"].as_str().map(str::len),
            Some(BACKEND_RESULT_BYTES)
        );
        assert_eq!(body[1]["error"]["code"], -32029);
        assert_eq!(backend_calls.load(Ordering::SeqCst), 2);

        // other networks and allowlisted ones are unaffected
        for (client_ip, account) in [
            ("203.0.114.9", "d"),
            ("192.0.2.5", "e"),
            ("192.0.2.5", "g"),
            ("192.0.2.5", "h"),
        ] {
            let response =
                actix_test::call_service(&app, call(client_ip, get_accounts(account)).to_request())
                    .await;
            assert_eq!(response.status(), 200, "{client_ip}");
            assert!(!response.headers().contains_key("Retry-After"));
        }
        assert_eq!(backend_calls.load(Ordering::SeqCst), 6);

        let metrics = data.metrics.encode();
        assert!(
            metrics
                .contains(r#"drone_test_cost_limit_throttled_total{network="203.0.113.0/24"} 2"#),
            "{metrics}"
        );
    }

    #[actix_web::test]
    async fn a_disabled_cost_limit_throttles_nothing() {
        let (backend_url, backend_calls) = start_backend();
        let data = web::Data::new(app_data(&backend_url, "{response_bytes: 1}"));
        assert!(data.cost_limiter.is_none());
        let app = actix_test::init_service(
            App::new()
                .wrap(RequestIdentifier::with_uuid())
                .app_data(data)
                .route("/", web::post().to(api_call)),
        )
        .await;
        for account in ["a", "b", "c"] {
            let response = actix_test::call_service(
                &app,
                call("203.0.113.7", get_accounts(account)).to_request(),
            )
            .await;
            assert_eq!(response.status(), 200);
        }
        assert_eq!(backend_calls.load(Ordering::SeqCst), 3);
    }

    /// `data` logging to a fresh access log file, whose path is returned
    fn with_access_log(mut data: AppData) -> (web::Data<AppData>, std::path::PathBuf) {
        static LOG_FILES: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "drone-access-log-test-{}-{}.log",
            std::process::id(),
            LOG_FILES.fetch_add(1, Ordering::SeqCst)
        ));
        data.access_log_writer = Some(Arc::new(Mutex::new(BufWriter::new(
            File::create(&path).unwrap(),
        ))));
        data.access_log_flush_every_line = true;
        (web::Data::new(data), path)
    }

    fn read_access_log(path: &std::path::Path) -> Vec<Value> {
        let text = std::fs::read_to_string(path).unwrap();
        std::fs::remove_file(path).unwrap();
        text.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// The `client_net` label values of a metric and their values
    fn client_net_series(metrics: &str, name: &str) -> HashMap<String, f64> {
        let prefix = format!("drone_test_{name}{{client_net=\"");
        metrics
            .lines()
            .filter_map(|line| line.strip_prefix(prefix.as_str()))
            .map(|rest| {
                let (label, value) = rest.split_once("\"} ").unwrap();
                (label.to_string(), value.parse().unwrap())
            })
            .collect()
    }

    #[actix_web::test]
    async fn metrics_carry_the_top_networks_by_backend_seconds_and_the_rest_as_other() {
        let (backend_url, _) = start_slow_backend(Duration::from_millis(50));
        let (data, log_path) = with_access_log(app_data_with(
            &backend_url,
            "{}",
            "metrics_enabled: true, client_cost_top_networks: 2",
        ));
        let app = actix_test::init_service(
            App::new()
                .wrap(RequestIdentifier::with_uuid())
                .app_data(data.clone())
                .route("/", web::post().to(api_call))
                .route("/metrics", web::get().to(metrics_handler)),
        )
        .await;

        // three misses from 203.0.113.0/24, two from 2001:db8:1:2::/64, one from 198.51.100.0/24,
        // and a cache hit from 192.0.2.0/24
        let load = [
            ("203.0.113.1", "a"),
            ("203.0.113.2", "b"),
            ("203.0.113.3", "c"),
            ("2001:db8:1:2::1", "d"),
            ("2001:db8:1:2::2", "e"),
            ("198.51.100.1", "f"),
            ("192.0.2.1", "a"),
        ];
        for (client_ip, account) in load {
            let response =
                actix_test::call_service(&app, call(client_ip, get_accounts(account)).to_request())
                    .await;
            assert_eq!(response.status(), 200);
        }

        let entries = read_access_log(&log_path);
        assert_eq!(entries.len(), load.len());
        let mut backend_seconds: HashMap<String, f64> = HashMap::new();
        for entry in &entries {
            let response_bytes = entry["response_bytes"].as_u64().unwrap();
            assert_eq!(
                response_bytes,
                BACKEND_RESULT_BYTES as u64 + 2,
                "the quoted string result: {entry}"
            );
            *backend_seconds
                .entry(entry["client_net"].as_str().unwrap().to_string())
                .or_default() += entry["backend_time"].as_f64().unwrap_or(0.0);
        }
        let hit = entries.last().unwrap();
        assert_eq!(
            hit["client_net"], "192.0.2.0/24",
            "X-Forwarded-For, not the peer 10.0.0.1, is keyed"
        );
        assert_eq!(hit["cache_hit"], true);
        assert_eq!(hit["backend_time"], Value::Null);
        assert_eq!(entries[3]["client_net"], "2001:db8:1:2::/64");

        let response = actix_test::call_service(
            &app,
            actix_test::TestRequest::get().uri("/metrics").to_request(),
        )
        .await;
        let metrics = String::from_utf8(actix_test::read_body(response).await.to_vec()).unwrap();
        let seconds = client_net_series(&metrics, "client_net_backend_seconds_total");
        let requests = client_net_series(&metrics, "client_net_requests_total");
        let bytes = client_net_series(&metrics, "client_net_response_bytes_total");
        let mut labels: Vec<&str> = seconds.keys().map(String::as_str).collect();
        labels.sort();
        assert_eq!(
            labels,
            ["2001:db8:1:2::/64", "203.0.113.0/24", "other"],
            "{metrics}"
        );
        assert_eq!(requests["203.0.113.0/24"], 3.0);
        assert_eq!(requests["2001:db8:1:2::/64"], 2.0);
        assert_eq!(requests["other"], 2.0);
        assert_eq!(
            bytes["203.0.113.0/24"],
            3.0 * (BACKEND_RESULT_BYTES as f64 + 2.0)
        );
        for network in ["203.0.113.0/24", "2001:db8:1:2::/64"] {
            assert!(
                (seconds[network] - backend_seconds[network]).abs() < 1e-9,
                "{network}: {seconds:?} vs {backend_seconds:?}"
            );
        }
        assert!((seconds["other"] - backend_seconds["198.51.100.0/24"]).abs() < 1e-9);
        assert!(seconds["203.0.113.0/24"] >= 0.15);
    }

    #[actix_web::test]
    async fn client_cost_off_adds_no_log_fields_or_metrics() {
        let (backend_url, _) = start_backend();
        let (data, log_path) = with_access_log(app_data_with(
            &backend_url,
            "{}",
            "metrics_enabled: true, client_cost_metrics: false",
        ));
        assert!(data.client_costs.is_none());
        let app = actix_test::init_service(
            App::new()
                .wrap(RequestIdentifier::with_uuid())
                .app_data(data.clone())
                .route("/", web::post().to(api_call))
                .route("/metrics", web::get().to(metrics_handler)),
        )
        .await;
        let response =
            actix_test::call_service(&app, call("203.0.113.7", get_accounts("a")).to_request())
                .await;
        assert_eq!(response.status(), 200);

        let entries = read_access_log(&log_path);
        assert_eq!(entries.len(), 1);
        assert!(entries[0]["backend_time"].is_f64());
        assert!(
            entries[0].get("client_net").is_none() && entries[0].get("response_bytes").is_none(),
            "{}",
            entries[0]
        );
        let response = actix_test::call_service(
            &app,
            actix_test::TestRequest::get().uri("/metrics").to_request(),
        )
        .await;
        let metrics = String::from_utf8(actix_test::read_body(response).await.to_vec()).unwrap();
        assert!(metrics.contains("drone_test_requests_total"), "{metrics}");
        assert!(!metrics.contains("client_net"), "{metrics}");
    }

    const NO_CACHE_TTLS: &str =
        "{appbase: 60, appbase.condenser_api.get_account_history: NO_CACHE}";

    /// `app_data_with`, with `condenser_api.get_account_history` as a `NO_CACHE` method
    fn streaming_data(
        backend_url: &str,
        cost_limit_yaml: &str,
        drone_yaml: &str,
    ) -> web::Data<AppData> {
        web::Data::new(app_data_with_ttls(
            backend_url,
            cost_limit_yaml,
            drone_yaml,
            NO_CACHE_TTLS,
        ))
    }

    fn get_account_history(id: u32) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "method": "condenser_api.get_account_history", "params": ["a", -1, 1000]})
    }

    /// The body the stub backend answers with: a string result of `result_bytes` characters, in a
    /// layout (key order, spaces) that drone's own envelope never has
    fn backend_body(id: &Value, result_bytes: usize) -> String {
        format!(
            r#"{{"id": {id}, "jsonrpc": "2.0", "result": "{}"}}"#,
            "x".repeat(result_bytes)
        )
    }

    type CalledIds = Arc<Mutex<Vec<Value>>>;

    /// A backend echoing the caller's id with a result of 1000 characters, or 5000 for the
    /// account "big", and an `X-Backend` header; it records the ids it was called with
    fn start_echo_backend() -> (String, Arc<AtomicUsize>, CalledIds) {
        let ids = Arc::new(Mutex::new(Vec::new()));
        let ids_for_server = ids.clone();
        let (url, calls) = start_backend_with(move |call: Value| {
            ids_for_server.lock().unwrap().push(call["id"].clone());
            let result_bytes = if call["params"] == json!([["big"]]) {
                5000
            } else {
                BACKEND_RESULT_BYTES
            };
            HttpResponse::Ok()
                .content_type("application/json")
                .insert_header(("X-Backend", "stub"))
                .body(backend_body(&call["id"], result_bytes))
        });
        (url, calls, ids)
    }

    fn drone(
        data: &web::Data<AppData>,
    ) -> App<
        impl actix_web::dev::ServiceFactory<
            actix_web::dev::ServiceRequest,
            Config = (),
            Response = actix_web::dev::ServiceResponse,
            Error = actix_web::Error,
            InitError = (),
        >,
    > {
        App::new()
            .wrap(RequestIdentifier::with_uuid())
            .app_data(data.clone())
            .route("/", web::post().to(api_call))
            .route("/metrics", web::get().to(metrics_handler))
    }

    #[actix_web::test]
    async fn uncacheable_response_is_piped_through_verbatim_with_the_callers_id() {
        let (backend_url, backend_calls, ids) = start_echo_backend();
        let data = streaming_data(&backend_url, "{}", "");
        let app = actix_test::init_service(drone(&data)).await;

        for id in [42, 43] {
            let response = actix_test::call_service(
                &app,
                call("203.0.113.7", get_account_history(id)).to_request(),
            )
            .await;
            assert_eq!(response.status(), 200);
            assert_eq!(response.headers().get("X-Backend").unwrap(), "stub");
            assert_eq!(
                response.headers().get("X-Jussi-Cache-Hit").unwrap(),
                "false"
            );
            assert!(response.headers().contains_key("Drone-Version"));
            let body = actix_test::read_body(response).await;
            assert_eq!(
                body,
                backend_body(&json!(id), BACKEND_RESULT_BYTES).as_bytes()
            );
        }
        assert_eq!(backend_calls.load(Ordering::SeqCst), 2);
        assert_eq!(*ids.lock().unwrap(), vec![json!(42), json!(43)]);

        let metrics = data.metrics.encode();
        let labels = r#"api="condenser_api",method="get_account_history",namespace="appbase""#;
        assert!(
            metrics.contains(&format!(
                "drone_test_streamed_response_bytes_count{{{labels}}} 2"
            )),
            "{metrics}"
        );
        assert!(
            metrics.contains(&format!(
                "drone_test_streamed_response_bytes_sum{{{labels}}} {}",
                2 * backend_body(&json!(42), BACKEND_RESULT_BYTES).len()
            )),
            "{metrics}"
        );
        assert!(metrics.contains(r#"drone_test_backend_duration_seconds_count{api="condenser_api",backend="hived",method="get_account_history",namespace="appbase"} 2"#), "{metrics}");
        assert!(
            metrics.contains(r#"drone_test_active_requests 0"#),
            "{metrics}"
        );
    }

    #[actix_web::test]
    async fn streamed_backend_errors_keep_their_status_and_body() {
        let (backend_url, _) =
            start_backend_with(|_| HttpResponse::BadGateway().body("backend down"));
        let data = streaming_data(&backend_url, "{}", "");
        let app = actix_test::init_service(drone(&data)).await;

        let response = actix_test::call_service(
            &app,
            call("203.0.113.7", get_account_history(1)).to_request(),
        )
        .await;
        assert_eq!(response.status(), 502);
        assert_eq!(actix_test::read_body(response).await, "backend down");
    }

    #[actix_web::test]
    async fn streamed_responses_are_charged_to_the_cost_limit() {
        let (backend_url, backend_calls, _) = start_echo_backend();
        let data = streaming_data(
            &backend_url,
            "{enabled: true, window_seconds: 60, response_bytes: 1500}",
            "",
        );
        let app = actix_test::init_service(drone(&data)).await;

        for id in [1, 2] {
            let response = actix_test::call_service(
                &app,
                call("203.0.113.7", get_account_history(id)).to_request(),
            )
            .await;
            assert_eq!(response.status(), 200);
            actix_test::read_body(response).await;
        }
        let response = actix_test::call_service(
            &app,
            call("203.0.113.8", get_account_history(3)).to_request(),
        )
        .await;
        assert_eq!(response.status(), 429);
        assert_eq!(backend_calls.load(Ordering::SeqCst), 2);
    }

    /// A streamed response is charged, once its body is sent, to both the cost limit (#6) and the
    /// client network's cost (#9): access log fields and the client_net metrics
    #[actix_web::test]
    async fn streamed_responses_are_charged_to_their_client_network() {
        let (backend_url, backend_calls) = start_backend_after(Duration::from_millis(20), |call| {
            HttpResponse::Ok()
                .content_type("application/json")
                .body(backend_body(&call["id"], BACKEND_RESULT_BYTES))
        });
        let (data, log_path) = with_access_log(app_data_with_ttls(
            &backend_url,
            "{enabled: true, window_seconds: 60, response_bytes: 1500}",
            "metrics_enabled: true",
            NO_CACHE_TTLS,
        ));
        let app = actix_test::init_service(drone(&data)).await;

        let mut sent = 0;
        for (client_ip, id) in [("203.0.113.7", 1), ("2001:db8:1:2::1", 2)] {
            let response = actix_test::call_service(
                &app,
                call(client_ip, get_account_history(id)).to_request(),
            )
            .await;
            assert_eq!(response.status(), 200);
            sent += actix_test::read_body(response).await.len();
        }
        let body_bytes = backend_body(&json!(1), BACKEND_RESULT_BYTES).len();
        assert_eq!(sent, 2 * body_bytes);

        // the access log records each streamed call once its body has been sent
        let entries = read_access_log(&log_path);
        assert_eq!(entries.len(), 2, "{entries:?}");
        for (entry, client_net) in entries.iter().zip(["203.0.113.0/24", "2001:db8:1:2::/64"]) {
            assert_eq!(entry["client_net"], client_net, "{entry}");
            assert_eq!(entry["response_bytes"], body_bytes, "{entry}");
            assert_eq!(entry["cache_hit"], false);
            assert_eq!(entry["status"], 200);
            assert!(entry["backend_time"].as_f64().unwrap() >= 0.02, "{entry}");
        }

        let response = actix_test::call_service(
            &app,
            actix_test::TestRequest::get().uri("/metrics").to_request(),
        )
        .await;
        let metrics = String::from_utf8(actix_test::read_body(response).await.to_vec()).unwrap();
        let seconds = client_net_series(&metrics, "client_net_backend_seconds_total");
        let requests = client_net_series(&metrics, "client_net_requests_total");
        let bytes = client_net_series(&metrics, "client_net_response_bytes_total");
        for (entry, network) in entries.iter().zip(["203.0.113.0/24", "2001:db8:1:2::/64"]) {
            assert_eq!(requests[network], 1.0, "{metrics}");
            assert_eq!(bytes[network], body_bytes as f64, "{metrics}");
            assert!(
                (seconds[network] - entry["backend_time"].as_f64().unwrap()).abs() < 1e-9,
                "{metrics}"
            );
        }

        // the first network spent ~1030 of its 1500 bytes: one more streamed call is admitted
        // and charged, after which the network is over budget
        let response = actix_test::call_service(
            &app,
            call("203.0.113.9", get_account_history(3)).to_request(),
        )
        .await;
        assert_eq!(response.status(), 200);
        actix_test::read_body(response).await;
        let response = actix_test::call_service(
            &app,
            call("203.0.113.10", get_account_history(4)).to_request(),
        )
        .await;
        assert_eq!(response.status(), 429);
        assert_eq!(backend_calls.load(Ordering::SeqCst), 3);
    }

    #[actix_web::test]
    async fn cacheable_responses_over_stream_min_bytes_are_streamed_and_not_cached() {
        let (backend_url, backend_calls, ids) = start_echo_backend();
        let data = streaming_data(&backend_url, "{}", "stream_min_bytes: 2000");
        let app = actix_test::init_service(drone(&data)).await;

        for id in [7, 8] {
            let response = actix_test::call_service(&app, call("203.0.113.7", json!({"jsonrpc": "2.0", "id": id, "method": "condenser_api.get_accounts", "params": [["big"]]})).to_request()).await;
            assert_eq!(response.headers().get("X-Backend").unwrap(), "stub");
            assert_eq!(
                actix_test::read_body(response).await,
                backend_body(&json!(id), 5000).as_bytes()
            );
        }
        assert_eq!(backend_calls.load(Ordering::SeqCst), 2);

        // below the threshold: buffered into drone's envelope, and cached
        for (id, cache_hit) in [(9, "false"), (10, "true")] {
            let response = actix_test::call_service(&app, call("203.0.113.7", json!({"jsonrpc": "2.0", "id": id, "method": "condenser_api.get_accounts", "params": [["small"]]})).to_request()).await;
            assert_eq!(
                response.headers().get("X-Jussi-Cache-Hit").unwrap(),
                cache_hit
            );
            assert!(!response.headers().contains_key("X-Backend"));
            let body = actix_test::read_body(response).await;
            assert_eq!(
                body,
                format!(
                    r#"{{"jsonrpc":"2.0","result":"{}","id":{id}}}"#,
                    "x".repeat(BACKEND_RESULT_BYTES)
                )
                .as_bytes()
            );
        }
        assert_eq!(backend_calls.load(Ordering::SeqCst), 3);
        assert_eq!(*ids.lock().unwrap(), vec![json!(7), json!(8), json!(9)]);
    }

    #[actix_web::test]
    async fn batch_calls_are_not_streamed() {
        let (backend_url, _, ids) = start_echo_backend();
        let data = streaming_data(&backend_url, "{}", "");
        let app = actix_test::init_service(drone(&data)).await;

        let response = actix_test::call_service(
            &app,
            call("203.0.113.7", json!([get_account_history(5)])).to_request(),
        )
        .await;
        let body: Value = actix_test::read_body_json(response).await;
        assert_eq!(body[0]["id"], 5);
        assert_eq!(
            body[0]["result"].as_str().map(str::len),
            Some(BACKEND_RESULT_BYTES)
        );
        assert_eq!(*ids.lock().unwrap(), vec![json!(1)]);
    }

    #[actix_web::test]
    async fn with_streaming_off_nothing_is_streamed() {
        let (backend_url, backend_calls, ids) = start_echo_backend();
        let data = streaming_data(
            &backend_url,
            "{}",
            "stream_uncached_responses: false, stream_min_bytes: 2000",
        );
        let app = actix_test::init_service(drone(&data)).await;

        let calls = [
            (get_account_history(3), BACKEND_RESULT_BYTES),
            (
                json!({"jsonrpc": "2.0", "id": 4, "method": "condenser_api.get_accounts", "params": [["big"]]}),
                5000,
            ),
        ];
        for (request, result_bytes) in calls {
            let id = request["id"].clone();
            let response =
                actix_test::call_service(&app, call("203.0.113.7", request).to_request()).await;
            assert!(!response.headers().contains_key("X-Backend"));
            let body = actix_test::read_body(response).await;
            assert_eq!(
                body,
                format!(
                    r#"{{"jsonrpc":"2.0","result":"{}","id":{id}}}"#,
                    "x".repeat(result_bytes)
                )
                .as_bytes()
            );
        }
        assert_eq!(backend_calls.load(Ordering::SeqCst), 2);
        assert_eq!(*ids.lock().unwrap(), vec![json!(1), json!(1)]);
    }

    /// A backend answering with a body of `size` bytes that it sends as the test feeds it
    fn start_paced_backend(size: u64) -> (String, mpsc::Sender<std::io::Result<Bytes>>) {
        let (sender, receiver) = mpsc::channel(4);
        let receiver = Arc::new(Mutex::new(Some(receiver)));
        let (url, _) = start_backend_with(move |_| {
            let chunks = receiver
                .lock()
                .unwrap()
                .take()
                .expect("the paced backend answers once");
            HttpResponse::Ok()
                .content_type("application/json")
                .body(ChannelBody {
                    chunks,
                    size: BodySize::Sized(size),
                })
        });
        (url, sender)
    }

    async fn next_chunk<B: MessageBody + Unpin>(body: &mut B) -> Option<Bytes> {
        std::future::poll_fn(|cx| Pin::new(&mut *body).poll_next(cx))
            .await
            .map(|chunk| chunk.ok().expect("a body chunk"))
    }

    #[actix_web::test]
    async fn a_streamed_response_reaches_the_client_before_the_backend_has_sent_it_all() {
        let (backend_url, backend) = start_paced_backend(10);
        let data = streaming_data(&backend_url, "{}", "");
        let app = actix_test::init_service(drone(&data)).await;

        backend
            .send(Ok(Bytes::from_static(b"first")))
            .await
            .unwrap();
        let response = tokio::time::timeout(
            Duration::from_secs(10),
            actix_test::call_service(
                &app,
                call("203.0.113.7", get_account_history(1)).to_request(),
            ),
        )
        .await
        .expect("the response starts while the backend is still sending");
        assert_eq!(response.status(), 200);
        let mut body = response.into_body();
        assert_eq!(body.size(), BodySize::Sized(10));
        assert_eq!(next_chunk(&mut body).await.as_deref(), Some(&b"first"[..]));

        backend
            .send(Ok(Bytes::from_static(b"-last")))
            .await
            .unwrap();
        drop(backend);
        assert_eq!(next_chunk(&mut body).await.as_deref(), Some(&b"-last"[..]));
        assert_eq!(next_chunk(&mut body).await, None);
    }

    /// Resident set size of this process (each test runs in its own process under nextest)
    fn resident_bytes() -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let kib: u64 = status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .and_then(|value| value.trim().trim_end_matches("kB").trim().parse().ok())
            .unwrap();
        kib * 1024
    }

    #[actix_web::test]
    async fn streaming_a_large_response_holds_a_small_part_of_it_in_memory() {
        static CHUNK_BYTES: [u8; 65536] = [b'x'; 65536];
        const CHUNKS: u64 = 211; // 13.8 MB
        let size = CHUNKS * CHUNK_BYTES.len() as u64;
        let (backend_url, backend) = start_paced_backend(size);
        let data = streaming_data(&backend_url, "{}", "");
        let app = actix_test::init_service(drone(&data)).await;
        tokio::spawn(async move {
            for _ in 0..CHUNKS {
                if backend
                    .send(Ok(Bytes::from_static(&CHUNK_BYTES)))
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });

        let baseline = resident_bytes();
        let mut peak = baseline;
        let response = actix_test::call_service(
            &app,
            call("203.0.113.7", get_account_history(1)).to_request(),
        )
        .await;
        let mut body = response.into_body();
        let mut received = 0;
        while let Some(chunk) = next_chunk(&mut body).await {
            received += chunk.len() as u64;
            peak = peak.max(resident_bytes());
        }
        assert_eq!(received, size);
        let growth = peak.saturating_sub(baseline);
        // buffering it (stream_uncached_responses: false) grows resident memory by several times
        // the response size; streaming by a few MB of fixed buffers and allocator arenas
        assert!(
            growth < size / 2,
            "resident memory grew by {growth} bytes for a {size}-byte response"
        );
    }

    /// A backend serving a chain whose head is `chain_head` (LIB 20 blocks back):
    /// `block_api.get_block_range` answers in hafah's layout (`{"blocks": []}` past the head) and
    /// `database_api.get_dynamic_global_properties`.  Returns its URL and its call counter
    fn start_chain_backend(chain_head: Arc<AtomicU32>) -> (String, Arc<AtomicUsize>) {
        start_backend_with(move |call: Value| {
            let head = chain_head.load(Ordering::SeqCst);
            let result = match call["method"].as_str() {
                Some("block_api.get_block_range") => {
                    let start = call["params"]["starting_block_num"].as_u64().unwrap() as u32;
                    let count = call["params"]["count"].as_u64().unwrap() as u32;
                    let blocks: Vec<String> = (start..start + count)
                        .take_while(|n| *n <= head)
                        .map(|n| range_block(n).to_string())
                        .collect();
                    format!(r#"{{"blocks": [{}]}}"#, blocks.join(", "))
                }
                Some("database_api.get_dynamic_global_properties") => format!(
                    r#"{{"head_block_number": {head}, "last_irreversible_block_num": {}, "time": "2026-12-16T00:00:00"}}"#,
                    head - 20
                ),
                _ => "null".to_string(),
            };
            HttpResponse::Ok()
                .content_type("application/json")
                .body(format!(r#"{{"jsonrpc":"2.0","result":{result},"id":1}}"#))
        })
    }

    const BLOCK_RANGE_TTLS: &str =
        "{appbase: 60, appbase.block_api.get_block_range: EXPIRE_IF_REVERSIBLE}";

    fn get_block_range(start: u32, count: u32) -> Value {
        json!({"jsonrpc": "2.0", "id": 1, "method": "block_api.get_block_range", "params": range_params(start, count)})
    }

    /// The block numbers of a `get_block_range` answer drone sent
    fn block_numbers(response: &Value) -> Vec<u32> {
        response["result"]["blocks"]
            .as_array()
            .unwrap_or_else(|| panic!("no blocks in {response}"))
            .iter()
            .map(|block| super::block_range_entry_number(block).unwrap())
            .collect()
    }

    fn block_range_call(start: u32, count: u32) -> actix_test::TestRequest {
        call("203.0.113.7", get_block_range(start, count))
    }

    async fn set_drone_head(data: &AppData, head: u32, lib: u32) {
        data.blockchain_state.write().await.advance(head, lib, None);
    }

    #[actix_web::test]
    async fn polling_for_the_next_block_calls_the_backend_once_per_head_block() {
        let chain_head = Arc::new(AtomicU32::new(100));
        let (backend_url, backend_calls) = start_chain_backend(chain_head.clone());
        let data = web::Data::new(app_data_with_ttls(&backend_url, "{}", "", BLOCK_RANGE_TTLS));
        set_drone_head(&data, 100, 80).await;
        let app = actix_test::init_service(drone(&data)).await;

        for _ in 0..3 {
            assert_eq!(
                block_numbers(
                    &actix_test::call_and_read_body_json(
                        &app,
                        block_range_call(101, 1).to_request()
                    )
                    .await
                ),
                Vec::<u32>::new()
            );
        }
        assert_eq!(backend_calls.load(Ordering::SeqCst), 1);

        // block 101 is produced, but drone has not seen it: the answer for head 100 stands
        chain_head.store(101, Ordering::SeqCst);
        assert_eq!(
            block_numbers(
                &actix_test::call_and_read_body_json(&app, block_range_call(101, 1).to_request())
                    .await
            ),
            Vec::<u32>::new()
        );
        assert_eq!(backend_calls.load(Ordering::SeqCst), 1);

        set_drone_head(&data, 101, 81).await;
        assert_eq!(
            block_numbers(
                &actix_test::call_and_read_body_json(&app, block_range_call(101, 1).to_request())
                    .await
            ),
            vec![101]
        );
        assert_eq!(
            block_numbers(
                &actix_test::call_and_read_body_json(&app, block_range_call(101, 1).to_request())
                    .await
            ),
            vec![101]
        );
        assert_eq!(backend_calls.load(Ordering::SeqCst), 2);

        // an answer holding a block above drone's head raises it
        chain_head.store(103, Ordering::SeqCst);
        assert_eq!(
            block_numbers(
                &actix_test::call_and_read_body_json(&app, block_range_call(100, 5).to_request())
                    .await
            ),
            vec![100, 101, 102, 103]
        );
        assert_eq!(data.blockchain_state.read().await.head_block_number, 103);
        assert_eq!(data.metrics.blockchain_head_block.get(), 103.0);
    }

    #[actix_web::test]
    async fn a_complete_irreversible_block_range_is_cached_across_head_blocks() {
        let chain_head = Arc::new(AtomicU32::new(100));
        let (backend_url, backend_calls) = start_chain_backend(chain_head.clone());
        let data = web::Data::new(app_data_with_ttls(&backend_url, "{}", "", BLOCK_RANGE_TTLS));
        set_drone_head(&data, 100, 80).await;
        let app = actix_test::init_service(drone(&data)).await;

        assert_eq!(
            block_numbers(
                &actix_test::call_and_read_body_json(&app, block_range_call(50, 3).to_request())
                    .await
            ),
            vec![50, 51, 52]
        );
        chain_head.store(200, Ordering::SeqCst);
        set_drone_head(&data, 200, 180).await;
        assert_eq!(
            block_numbers(
                &actix_test::call_and_read_body_json(&app, block_range_call(50, 3).to_request())
                    .await
            ),
            vec![50, 51, 52]
        );
        assert_eq!(backend_calls.load(Ordering::SeqCst), 1);
    }

    #[actix_web::test]
    async fn without_a_known_head_reversible_block_ranges_are_not_cached() {
        let chain_head = Arc::new(AtomicU32::new(100));
        let (backend_url, backend_calls) = start_chain_backend(chain_head);
        let data = web::Data::new(app_data_with_ttls(&backend_url, "{}", "", BLOCK_RANGE_TTLS));
        let app = actix_test::init_service(drone(&data)).await;

        assert_eq!(
            block_numbers(
                &actix_test::call_and_read_body_json(&app, block_range_call(100, 1).to_request())
                    .await
            ),
            vec![100]
        );
        assert_eq!(
            block_numbers(
                &actix_test::call_and_read_body_json(&app, block_range_call(100, 1).to_request())
                    .await
            ),
            vec![100]
        );
        assert_eq!(backend_calls.load(Ordering::SeqCst), 2);
    }

    #[actix_web::test]
    async fn the_head_poller_follows_the_chain_without_client_traffic() {
        let chain_head = Arc::new(AtomicU32::new(100));
        let (backend_url, _backend_calls) = start_chain_backend(chain_head.clone());
        let data = web::Data::new(app_data_with_ttls(&backend_url, "{}", "", BLOCK_RANGE_TTLS));
        let poll_interval = Duration::from_millis(20);
        actix_web::rt::spawn(poll_head_block(data.clone(), poll_interval));

        for head in [100.0, 150.0] {
            chain_head.store(head as u32, Ordering::SeqCst);
            let mut waited = Duration::ZERO;
            while data.metrics.blockchain_head_block.get() != head {
                assert!(waited < Duration::from_secs(5), "head stuck below {head}");
                actix_web::rt::time::sleep(poll_interval).await;
                waited += poll_interval;
            }
            assert_eq!(data.metrics.blockchain_lib.get(), head - 20.0);
        }
    }
}
