//! A small client for BAiD's HTTP API: the calls the tools make (recall, remember, why,
//! end session), with the retry rules of the Python SDK (ADR-015).
//!
//! The stdio bridge reaches BAiD over the network ([`Client::new`]). The server's own `/mcp`
//! endpoint sends the same requests in process, through the public router ([`Client::local`]),
//! so both run the very same handlers, checks and authentication.
//!
//! Responses are read leniently: unknown fields are ignored, as API v1 requires.

use std::collections::hash_map::RandomState;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::{Method, StatusCode};

use serde::Deserialize;
use serde_json::{json, Value};

/// Seconds for a whole request (ADR-015).
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
/// Seconds to connect to BAiD (ADR-015).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// The longest session name: the id adds `-` and 12 hex digits, and ids are at most 128.
pub const MAX_SESSION_NAME: usize = 115;

/// How calls that may succeed if sent again are retried: the SDK's defaults (ADR-015).
/// Before retry `n` (from 1) the client waits a random time between 0 and
/// `min(max_delay, base_delay * 2^(n-1))`, and gives up rather than wait past `total`.
#[derive(Debug, Clone, Copy)]
pub struct Retry {
    /// Every try, the first included.
    pub attempts: u32,
    pub base_delay: Duration,
    pub max_delay: Duration,
    pub total: Duration,
}

impl Default for Retry {
    fn default() -> Self {
        Retry {
            attempts: 3,
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(2),
            total: Duration::from_secs(15),
        }
    }
}

impl Retry {
    fn delay(&self, retry: u32) -> Duration {
        let cap = self
            .base_delay
            .saturating_mul(1 << (retry.saturating_sub(1)).min(16))
            .min(self.max_delay);
        cap.mul_f64(unit_random())
    }
}

/// Where BAiD is and how to call it.
#[derive(Clone)]
pub struct Options {
    /// The base URL of BAiD's public API, such as `http://localhost:7070`.
    pub url: String,
    /// The tenant's API key. Never logged or put in a message.
    pub api_key: String,
    pub timeout: Duration,
    pub connect_timeout: Duration,
    pub retry: Retry,
}

impl std::fmt::Debug for Options {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Options")
            .field("url", &self.url)
            .field("timeout", &self.timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("retry", &self.retry)
            .finish_non_exhaustive()
    }
}

impl Options {
    /// Options with the default timeouts and retries.
    pub fn new(url: impl Into<String>, api_key: impl Into<String>) -> Self {
        Options {
            url: url.into(),
            api_key: api_key.into(),
            timeout: DEFAULT_TIMEOUT,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            retry: Retry::default(),
        }
    }
}

/// A memory item from a recall.
#[derive(Debug, Clone, Deserialize)]
pub struct Item {
    pub text: String,
    #[serde(default)]
    pub entities: Vec<String>,
    #[serde(default)]
    pub as_of: Option<String>,
}

/// The answer to a recall.
#[derive(Debug, Clone, Deserialize)]
pub struct Recalled {
    pub items: Vec<Item>,
    #[serde(default)]
    pub dropped: u64,
    #[serde(default)]
    pub cache: String,
    #[serde(default)]
    pub age_ms: Option<u64>,
}

/// One entity a write was stale against (`StaleWrite` in the API).
#[derive(Debug, Clone, Deserialize)]
pub struct Finding {
    pub entity: String,
    #[serde(default)]
    pub by: String,
    #[serde(default)]
    pub pending: bool,
}

/// The answer to a remember that was stored.
#[derive(Debug, Clone, Deserialize)]
pub struct Remembered {
    pub id: String,
    #[serde(default)]
    pub entities: Vec<String>,
    #[serde(default)]
    pub replayed: bool,
    #[serde(default)]
    pub stale_writes: Vec<Finding>,
    #[serde(default)]
    pub stale_reads: Vec<Finding>,
    #[serde(default)]
    pub unchecked: Vec<String>,
}

/// How the ledger stood for one entity just before a write (`EntityView` in the API).
#[derive(Debug, Clone, Deserialize)]
pub struct View {
    pub id: String,
    #[serde(default)]
    pub seen: Option<u64>,
    #[serde(default)]
    pub prev: Option<u64>,
    #[serde(default)]
    pub prev_by: Option<String>,
    #[serde(default)]
    pub stale: bool,
}

/// One write from BAiD's history (`WriteRecord` in the API), the parts the model reads.
#[derive(Debug, Clone, Deserialize)]
pub struct Write {
    pub seq: u64,
    #[serde(default)]
    pub at: String,
    pub session: String,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub entities: Vec<View>,
    #[serde(default)]
    pub based_on: Vec<View>,
    #[serde(default)]
    pub undone_by: Option<u64>,
}

/// An entity's recent writes (`EntityHistory` in the API).
#[derive(Debug, Clone, Deserialize)]
pub struct History {
    pub entity: String,
    #[serde(default)]
    pub since: String,
    #[serde(default = "yes")]
    pub complete: bool,
    #[serde(default)]
    pub more: bool,
    pub writes: Vec<Write>,
}

fn yes() -> bool {
    true
}

/// BAiD's error body (`Error` in the API).
#[derive(Debug, Clone, Deserialize)]
pub struct ApiError {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub retryable: bool,
    #[serde(default)]
    pub stale_writes: Vec<Finding>,
    #[serde(default)]
    pub stale_reads: Vec<Finding>,
}

#[derive(Deserialize)]
struct ErrorBody {
    error: ApiError,
}

/// Why a call failed.
#[derive(Debug, Clone)]
pub enum CallError {
    /// BAiD answered with an error.
    Api(ApiError),
    /// No answer from BAiD: nothing listening, a timeout, or an answer that is not BAiD's
    /// (such as a proxy's 502 page).
    Unreachable(String),
}

impl CallError {
    fn retryable(&self) -> bool {
        match self {
            CallError::Api(e) => e.retryable,
            CallError::Unreachable(_) => true,
        }
    }
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallError::Api(e) => write!(f, "{} ({})", e.message, e.code),
            CallError::Unreachable(m) => f.write_str(m),
        }
    }
}

/// What a remember sends besides the fact.
#[derive(Debug, Clone, Default)]
pub struct Fact {
    pub text: String,
    pub entities: Vec<String>,
    pub based_on: Vec<String>,
}

/// BAiD's public API in the same process: takes one request (a path such as `/v1/recall`,
/// with its headers and JSON body) and answers it as the HTTP listener would.
pub type LocalApi = Arc<
    dyn Fn(http::Request<Vec<u8>>) -> Pin<Box<dyn Future<Output = http::Response<Vec<u8>>> + Send>>
        + Send
        + Sync,
>;

/// How requests reach BAiD.
#[derive(Clone)]
enum Wire {
    Remote(reqwest::Client),
    Local { api: LocalApi, timeout: Duration },
}

/// A BAiD client bound to one session.
#[derive(Clone)]
pub struct Client {
    wire: Wire,
    url: String,
    auth: String,
    session: String,
    retry: Retry,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("url", &self.url)
            .field("session", &self.session)
            .finish_non_exhaustive()
    }
}

impl Client {
    /// A client for session `session` (an id, used as given).
    pub fn new(options: &Options, session: impl Into<String>) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(options.timeout)
            .connect_timeout(options.connect_timeout)
            .build()
            .map_err(|_| "could not set up the HTTP client".to_owned())?;
        Ok(Client {
            wire: Wire::Remote(http),
            url: options.url.trim_end_matches('/').to_owned(),
            auth: format!("Bearer {}", options.api_key),
            session: session.into(),
            retry: options.retry,
        })
    }

    /// A client that calls `api` in process, sending `authorization` (the caller's own
    /// `Authorization` header) as session `session`.
    pub fn local(
        api: LocalApi,
        authorization: impl Into<String>,
        session: impl Into<String>,
        timeout: Duration,
    ) -> Self {
        Client {
            wire: Wire::Local { api, timeout },
            url: "this BAiD server".to_owned(),
            auth: authorization.into(),
            session: session.into(),
            retry: Retry::default(),
        }
    }

    /// The session every call is made as.
    pub fn session(&self) -> &str {
        &self.session
    }

    /// The base URL of BAiD.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The tenant the API key belongs to: a check that BAiD is there and takes the key.
    pub async fn whoami(&self) -> Result<String, CallError> {
        #[derive(Deserialize)]
        struct WhoAmI {
            tenant: String,
        }
        let v: WhoAmI = self.call(Method::GET, "/v1/whoami", None).await?;
        Ok(v.tenant)
    }

    /// What is known about `query`, as this session sees it.
    pub async fn recall(
        &self,
        query: &str,
        entities: &[String],
        token_budget: Option<u32>,
    ) -> Result<Recalled, CallError> {
        let mut body = json!({ "session_id": self.session, "query": query });
        if !entities.is_empty() {
            body["entity_ids"] = json!(entities);
        }
        if let Some(b) = token_budget {
            body["token_budget"] = json!(b);
        }
        self.call(Method::POST, "/v1/recall", Some(body)).await
    }

    /// Stores `fact` with a new idempotency key, so a retry cannot store it twice.
    pub async fn remember(&self, fact: &Fact) -> Result<Remembered, CallError> {
        let mut body = json!({
            "session_id": self.session,
            "text": fact.text,
            "idempotency_key": random_hex(32),
        });
        if !fact.entities.is_empty() {
            body["entities"] = json!(fact.entities);
        }
        if !fact.based_on.is_empty() {
            body["based_on"] = json!(fact.based_on);
        }
        self.call(Method::POST, "/v1/remember", Some(body)).await
    }

    /// `entity`'s recent writes, newest first, from BAiD's write history (ADR-020).
    pub async fn why(&self, entity: &str, limit: Option<u32>) -> Result<History, CallError> {
        let mut path = format!("/v1/entities/{}/history", encode_path(entity));
        if let Some(l) = limit {
            path.push_str(&format!("?limit={l}"));
        }
        self.call(Method::GET, &path, None).await
    }

    /// Ends the session (idempotent). Tried once: the session expires anyway when idle.
    pub async fn end_session(&self) -> Result<(), CallError> {
        let path = format!("/v1/sessions/{}", encode_path(&self.session));
        let (status, body) = self.send(Method::DELETE, &path, None).await?;
        if status.is_success() {
            return Ok(());
        }
        Err(self.error_of(status, &body))
    }

    /// One call, retried while the error is retryable and the budget lasts.
    async fn call<T: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<T, CallError> {
        let start = Instant::now();
        let mut attempt = 1;
        loop {
            let err = match self.once(method.clone(), path, body.as_ref()).await {
                Ok(v) => return Ok(v),
                Err(e) => e,
            };
            if !err.retryable() || attempt >= self.retry.attempts {
                return Err(err);
            }
            let wait = self.retry.delay(attempt);
            if start.elapsed() + wait > self.retry.total {
                return Err(err);
            }
            tokio::time::sleep(wait).await;
            attempt += 1;
        }
    }

    async fn once<T: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<T, CallError> {
        let (status, bytes) = self.send(method, path, body).await?;
        if !status.is_success() {
            return Err(self.error_of(status, &bytes));
        }
        serde_json::from_slice(&bytes).map_err(|_| self.not_baid(status))
    }

    /// One request, over the network or in process: the status and the whole body.
    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(StatusCode, Vec<u8>), CallError> {
        match &self.wire {
            Wire::Remote(client) => {
                let mut req = client
                    .request(method, format!("{}{path}", self.url))
                    .header(http::header::AUTHORIZATION, &self.auth);
                if let Some(b) = body {
                    req = req.json(b);
                }
                let resp = req.send().await.map_err(|e| self.unreachable(&e))?;
                let status = resp.status();
                let bytes = resp.bytes().await.map_err(|e| self.unreachable(&e))?;
                Ok((status, bytes.to_vec()))
            }
            Wire::Local { api, timeout } => {
                let mut req = http::Request::builder()
                    .method(method)
                    .uri(path)
                    .header(http::header::AUTHORIZATION, &self.auth);
                if body.is_some() {
                    req = req.header(http::header::CONTENT_TYPE, "application/json");
                }
                let req = req
                    .body(body.map(Value::to_string).unwrap_or_default().into_bytes())
                    .map_err(|_| CallError::Unreachable("could not build the request".into()))?;
                let resp = tokio::time::timeout(*timeout, api(req))
                    .await
                    .map_err(|_| CallError::Unreachable("timed out waiting for BAiD".into()))?;
                let status = resp.status();
                Ok((status, resp.into_body()))
            }
        }
    }

    fn error_of(&self, status: StatusCode, body: &[u8]) -> CallError {
        match serde_json::from_slice::<ErrorBody>(body) {
            Ok(e) => CallError::Api(e.error),
            Err(_) => self.not_baid(status),
        }
    }

    fn not_baid(&self, status: StatusCode) -> CallError {
        CallError::Unreachable(format!(
            "the answer from {} (HTTP {}) is not BAiD's: is the URL right, or is a proxy in \
             the way failing?",
            self.url,
            status.as_u16()
        ))
    }

    fn unreachable(&self, e: &reqwest::Error) -> CallError {
        let url = &self.url;
        CallError::Unreachable(if e.is_connect() {
            format!(
                "could not connect to BAiD at {url}: is BAiD running there, and is BAID_URL \
                 (or --url) the right address?"
            )
        } else if e.is_timeout() {
            format!("timed out waiting for BAiD's answer at {url}")
        } else {
            format!("could not reach BAiD at {url}")
        })
    }
}

/// A new session id: `<name>-<12 hex digits>`, as the Python SDK makes them (ADR-015).
pub fn new_session_id(name: &str) -> Result<String, String> {
    if name.is_empty() || name.len() > MAX_SESSION_NAME || name.chars().any(char::is_control) {
        return Err(format!(
            "the session name must be 1 to {MAX_SESSION_NAME} bytes with no control characters"
        ));
    }
    Ok(format!("{name}-{}", random_hex(12)))
}

/// `n` random hex digits. Not for secrets: ids and keys that only need to be unique.
fn random_hex(n: usize) -> String {
    let mut s = String::with_capacity(n + 16);
    while s.len() < n {
        s.push_str(&format!("{:016x}", random_u64()));
    }
    s.truncate(n);
    s
}

/// A random u64 from the standard library's per-process random hash keys.
fn random_u64() -> u64 {
    let mut h = RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default(),
    );
    h.finish()
}

/// A random number in [0, 1).
fn unit_random() -> f64 {
    (random_u64() >> 11) as f64 / (1u64 << 53) as f64
}

/// Percent-encodes everything but unreserved characters, for one path segment.
fn encode_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_ids_are_the_name_and_twelve_hex_digits() {
        let a = new_session_id("planner").unwrap();
        let b = new_session_id("planner").unwrap();
        assert_ne!(a, b);
        let (name, hex) = a.rsplit_once('-').unwrap();
        assert_eq!(name, "planner");
        assert_eq!(hex.len(), 12);
        assert!(hex.chars().all(|c| c.is_ascii_hexdigit()));
        assert!(new_session_id("").is_err());
        assert!(new_session_id("a\nb").is_err());
        assert!(new_session_id(&"x".repeat(MAX_SESSION_NAME)).unwrap().len() == 128);
        assert!(new_session_id(&"x".repeat(MAX_SESSION_NAME + 1)).is_err());
    }

    #[test]
    fn retry_delays_grow_and_stay_under_the_cap() {
        let r = Retry::default();
        for _ in 0..200 {
            assert!(r.delay(1) <= Duration::from_millis(100));
            assert!(r.delay(2) <= Duration::from_millis(200));
            assert!(r.delay(30) <= Duration::from_secs(2));
        }
    }

    #[test]
    fn path_segments_are_encoded() {
        assert_eq!(encode_path("a-b_c.d~e"), "a-b_c.d~e");
        assert_eq!(encode_path("a/b c"), "a%2Fb%20c");
        assert_eq!(encode_path("é"), "%C3%A9");
    }

    #[test]
    fn the_api_key_is_not_in_debug_output() {
        let o = Options::new("http://x", "secret-key-123");
        assert!(!format!("{o:?}").contains("secret"));
        let c = Client::new(&o, "s").unwrap();
        assert!(!format!("{c:?}").contains("secret"));
    }
}
