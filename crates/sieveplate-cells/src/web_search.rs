//! WebSearchCell — the opt-in web search add-on for agent cells.
//!
//! **Off by default.** It is not in [`crate::register_all`]: a system gets
//! it only when its spec turns it on (`[web_search] enabled = true`), and
//! a cell can use it only with a CALL capability for its port, the same
//! capability check as any other cell-to-cell call. See
//! `docs/web-search-addon.md`.
//!
//! Verb:
//! - `search`: payload = the query (UTF-8), or JSON `{"q": "...", "n": 3}`.
//!   Reply: JSON `{"query": "...", "results": [{"title", "url", "snippet"}]}`.
//!   A failed search (provider down, timeout, rate limit, bad query) fails
//!   the turn, so the caller's promise fails with the reason.
//! - `stats`: reply = number of searches served (u64 LE).
//!
//! The search runs on a blocking thread with a timeout; give the cell its
//! own vat (the default) so a slow provider never holds up other cells.

use std::collections::VecDeque;
use std::io::Read;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use sieveplate_core::{Cell, CellError, CellFactory, Envelope, TurnCtx};

/// Template id the add-on registers under.
pub const TEMPLATE: &str = "builtin:web_search";
/// Cell name the add-on uses.
pub const CELL_NAME: &str = "web_search";
/// Default vat: its own, so a slow provider never blocks other cells.
pub const DEFAULT_VAT: &str = "addons";
/// Brave Search web endpoint.
pub const BRAVE_ENDPOINT: &str = "https://api.search.brave.com/res/v1/web/search";

/// Hard limits that no configuration can raise.
pub const MAX_RESULTS_CAP: usize = 20;
pub const MAX_QUERY_BYTES: usize = 512;
const MAX_TITLE_CHARS: usize = 300;
const MAX_SNIPPET_CHARS: usize = 1000;
const MAX_URL_CHARS: usize = 2048;
const MAX_RESPONSE_BYTES: u64 = 2 * 1024 * 1024;

/// Which search API the add-on calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Provider {
    /// A SearXNG instance (`GET {endpoint}/search?q=..&format=json`), e.g.
    /// self-hosted. No key.
    Searxng,
    /// Brave Search API (`X-Subscription-Token` key).
    Brave,
}

impl std::str::FromStr for Provider {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "searxng" => Ok(Provider::Searxng),
            "brave" => Ok(Provider::Brave),
            other => Err(format!(
                "unknown web search provider '{other}' (searxng | brave)"
            )),
        }
    }
}

/// Add-on configuration (from the system spec; the API key from the
/// environment at boot, never from the spec).
#[derive(Clone)]
pub struct WebSearchConfig {
    pub provider: Provider,
    pub endpoint: String,
    pub api_key: Option<String>,
    pub max_results: usize,
    pub timeout: Duration,
    pub max_queries_per_minute: u32,
}

impl std::fmt::Debug for WebSearchConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebSearchConfig")
            .field("provider", &self.provider)
            .field("endpoint", &self.endpoint)
            .field("api_key", &self.api_key.as_ref().map(|_| "<set>"))
            .field("max_results", &self.max_results)
            .field("timeout", &self.timeout)
            .field("max_queries_per_minute", &self.max_queries_per_minute)
            .finish()
    }
}

/// One search result, trimmed to the add-on's limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchResult {
    pub title: String,
    pub url: String,
    pub snippet: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SearchReply {
    pub query: String,
    pub results: Vec<SearchResult>,
}

#[derive(Deserialize)]
struct Request {
    q: String,
    #[serde(default)]
    n: Option<usize>,
}

/// Parse a `search` payload into (query, wanted results).
pub fn parse_request(payload: &[u8], max_results: usize) -> Result<(String, usize), CellError> {
    let bad = |m: &str| Err(CellError::Other(format!("web_search: {m}")));
    let (q, n) = if payload.first() == Some(&b'{') {
        let r: Request = serde_json::from_slice(payload)
            .map_err(|e| CellError::Other(format!("web_search: bad request JSON: {e}")))?;
        (r.q, r.n.unwrap_or(max_results))
    } else {
        let q = std::str::from_utf8(payload)
            .map_err(|_| CellError::Other("web_search: query is not UTF-8".into()))?;
        (q.to_string(), max_results)
    };
    let q = q.trim().to_string();
    if q.is_empty() {
        return bad("empty query");
    }
    if q.len() > MAX_QUERY_BYTES {
        return bad(&format!("query over {MAX_QUERY_BYTES} bytes"));
    }
    if q.chars().any(|c| c.is_control()) {
        return bad("query contains control characters");
    }
    Ok((q, n.clamp(1, max_results.min(MAX_RESULTS_CAP))))
}

fn clip(s: &str, max: usize) -> String {
    s.chars().filter(|c| !c.is_control()).take(max).collect()
}

fn result(title: &str, url: &str, snippet: &str) -> Option<SearchResult> {
    if !(url.starts_with("https://") || url.starts_with("http://")) || url.len() > MAX_URL_CHARS {
        return None;
    }
    Some(SearchResult {
        title: clip(title, MAX_TITLE_CHARS),
        url: url.to_string(),
        snippet: clip(snippet, MAX_SNIPPET_CHARS),
    })
}

/// Parse a provider's JSON response into at most `n` results.
pub fn parse_response(
    provider: Provider,
    body: &[u8],
    n: usize,
) -> Result<Vec<SearchResult>, CellError> {
    let v: serde_json::Value = serde_json::from_slice(body)
        .map_err(|e| CellError::Other(format!("web_search: provider sent invalid JSON: {e}")))?;
    let (list, snippet_key) = match provider {
        Provider::Searxng => (v.get("results"), "content"),
        Provider::Brave => (v.get("web").and_then(|w| w.get("results")), "description"),
    };
    let Some(list) = list.and_then(|l| l.as_array()) else {
        return Ok(Vec::new());
    };
    let s = |item: &serde_json::Value, k: &str| -> String {
        item.get(k)
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string()
    };
    Ok(list
        .iter()
        .filter_map(|item| result(&s(item, "title"), &s(item, "url"), &s(item, snippet_key)))
        .take(n)
        .collect())
}

fn query_url(cfg: &WebSearchConfig, q: &str, n: usize) -> String {
    let enc: String = q
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect();
    match cfg.provider {
        Provider::Searxng => format!(
            "{}/search?q={enc}&format=json",
            cfg.endpoint.trim_end_matches('/')
        ),
        Provider::Brave => format!("{}?q={enc}&count={n}", cfg.endpoint),
    }
}

/// Run one search against the provider (blocking).
pub fn search_blocking(
    cfg: &WebSearchConfig,
    q: &str,
    n: usize,
) -> Result<Vec<SearchResult>, CellError> {
    let agent = ureq::AgentBuilder::new()
        .timeout(cfg.timeout)
        .redirects(0)
        .build();
    let mut req = agent
        .get(&query_url(cfg, q, n))
        .set("Accept", "application/json")
        .set("User-Agent", "sieveplate-web-search/1");
    if cfg.provider == Provider::Brave {
        let key = cfg
            .api_key
            .as_deref()
            .ok_or_else(|| CellError::Other("web_search: no API key configured".into()))?;
        req = req.set("X-Subscription-Token", key);
    }
    let resp = req.call().map_err(|e| {
        // never echo the request (it may carry the key in a header)
        let why = match e {
            ureq::Error::Status(code, _) => format!("provider answered HTTP {code}"),
            ureq::Error::Transport(t) => format!("provider unreachable: {}", t.kind()),
        };
        CellError::Other(format!("web_search: {why}"))
    })?;
    let mut body = Vec::new();
    resp.into_reader()
        .take(MAX_RESPONSE_BYTES)
        .read_to_end(&mut body)
        .map_err(|e| CellError::Other(format!("web_search: reading the response: {e}")))?;
    parse_response(cfg.provider, &body, n)
}

/// The add-on cell.
pub struct WebSearchCell {
    /// `None`: the add-on is switched off; every search is refused.
    cfg: Option<WebSearchConfig>,
    served: u64,
    recent: VecDeque<Instant>,
}

impl WebSearchCell {
    pub fn new(cfg: WebSearchConfig) -> Self {
        WebSearchCell {
            cfg: Some(cfg),
            served: 0,
            recent: VecDeque::new(),
        }
    }

    /// A search cell of a system whose add-on is switched off (a cell kept
    /// from a run where it was on): it refuses every search.
    pub fn disabled() -> Self {
        WebSearchCell {
            cfg: None,
            served: 0,
            recent: VecDeque::new(),
        }
    }

    /// Sliding one-minute window; Err when the limit is reached.
    fn admit(&mut self, now: Instant) -> Result<(), CellError> {
        let limit = self
            .cfg
            .as_ref()
            .map(|c| c.max_queries_per_minute)
            .unwrap_or(0);
        while self
            .recent
            .front()
            .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(60))
        {
            self.recent.pop_front();
        }
        if self.recent.len() as u32 >= limit {
            return Err(CellError::Other(format!(
                "web_search: rate limit of {limit} searches per minute reached"
            )));
        }
        self.recent.push_back(now);
        Ok(())
    }
}

#[async_trait]
impl Cell for WebSearchCell {
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        match env.kind.as_str() {
            "search" => {
                let Some(cfg) = self.cfg.clone() else {
                    return Err(CellError::Other(
                        "web_search: the web search add-on is switched off".into(),
                    ));
                };
                let (q, n) = parse_request(&env.payload, cfg.max_results)?;
                self.admit(Instant::now())?;
                let q2 = q.clone();
                let results = tokio::task::spawn_blocking(move || search_blocking(&cfg, &q2, n))
                    .await
                    .map_err(|e| CellError::Other(format!("web_search: worker failed: {e}")))??;
                self.served += 1;
                let reply = serde_json::to_vec(&SearchReply { query: q, results })
                    .map_err(|e| CellError::Other(e.to_string()))?;
                ctx.set_reply(reply);
                Ok(())
            }
            "stats" => {
                ctx.set_reply(self.served.to_le_bytes().to_vec());
                Ok(())
            }
            other => Err(CellError::Other(format!(
                "web_search: unknown verb '{other}' (search | stats)"
            ))),
        }
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok(self.served.to_le_bytes().to_vec())
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        if data.len() >= 8 {
            self.served = u64::from_le_bytes(data[..8].try_into().unwrap());
        }
        Ok(())
    }
}

/// `None` builds switched-off cells (see [`register_disabled`]).
pub struct WebSearchFactory(pub Option<WebSearchConfig>);

impl CellFactory for WebSearchFactory {
    fn build(&self) -> Result<sieveplate_core::BoxedCell, CellError> {
        Ok(Box::new(match &self.0 {
            Some(c) => WebSearchCell::new(c.clone()),
            None => WebSearchCell::disabled(),
        }))
    }

    /// Provider, endpoint and limits feed the closure hash; the key does not.
    fn descriptor(&self) -> String {
        let Some(c) = &self.0 else {
            return "web_search/v1/{off}".into();
        };
        format!(
            "web_search/v1/{{provider:{:?},endpoint:{},max_results:{},timeout_ms:{},qpm:{}}}",
            c.provider,
            c.endpoint,
            c.max_results,
            c.timeout.as_millis(),
            c.max_queries_per_minute
        )
    }
}

/// Register the add-on under [`TEMPLATE`]. Only called when a system
/// turns the add-on on.
pub fn register(registry: &sieveplate_core::TemplateRegistry, cfg: WebSearchConfig) {
    registry.register(TEMPLATE, std::sync::Arc::new(WebSearchFactory(Some(cfg))));
}

/// Register a switched-off [`TEMPLATE`]: a search cell kept from a run
/// with the add-on on can still be recovered, and refuses every search.
pub fn register_disabled(registry: &sieveplate_core::TemplateRegistry) {
    registry.register(TEMPLATE, std::sync::Arc::new(WebSearchFactory(None)));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(qpm: u32) -> WebSearchConfig {
        WebSearchConfig {
            provider: Provider::Searxng,
            endpoint: "http://127.0.0.1:1".into(),
            api_key: None,
            max_results: 5,
            timeout: Duration::from_millis(200),
            max_queries_per_minute: qpm,
        }
    }

    #[test]
    fn requests_are_validated_and_clamped() {
        assert_eq!(
            parse_request(b"rust actors", 5).unwrap(),
            ("rust actors".into(), 5)
        );
        assert_eq!(
            parse_request(br#"{"q":" x ","n":99}"#, 5).unwrap(),
            ("x".into(), 5)
        );
        assert_eq!(parse_request(br#"{"q":"x","n":0}"#, 5).unwrap().1, 1);
        assert!(parse_request(b"   ", 5).is_err());
        assert!(parse_request(&vec![b'a'; MAX_QUERY_BYTES + 1], 5).is_err());
        assert!(parse_request(b"a\x00b", 5).is_err());
        assert!(parse_request(&[0xff, 0xfe], 5).is_err());
    }

    #[test]
    fn provider_responses_parse_and_are_trimmed() {
        let searx = br#"{"results":[
            {"title":"A","url":"https://a.example/","content":"first"},
            {"title":"bad","url":"javascript:alert(1)","content":"dropped"},
            {"title":"B","url":"http://b.example/x","content":"second"},
            {"title":"C","url":"https://c.example/","content":"third"}]}"#;
        let r = parse_response(Provider::Searxng, searx, 2).unwrap();
        assert_eq!(r.len(), 2);
        assert_eq!(r[0].snippet, "first");
        assert_eq!(r[1].url, "http://b.example/x");
        let brave =
            br#"{"web":{"results":[{"title":"T","url":"https://t.example/","description":"d"}]}}"#;
        let r = parse_response(Provider::Brave, brave, 5).unwrap();
        assert_eq!(r[0].snippet, "d");
        let long = format!(
            r#"{{"results":[{{"title":"{}","url":"https://x/","content":"{}"}}]}}"#,
            "t".repeat(5000),
            "s".repeat(5000)
        );
        let r = parse_response(Provider::Searxng, long.as_bytes(), 5).unwrap();
        assert_eq!(r[0].title.chars().count(), MAX_TITLE_CHARS);
        assert_eq!(r[0].snippet.chars().count(), MAX_SNIPPET_CHARS);
        assert!(parse_response(Provider::Searxng, b"not json", 5).is_err());
        assert!(parse_response(Provider::Searxng, b"{}", 5)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn rate_limit_is_a_sliding_minute() {
        let mut c = WebSearchCell::new(cfg(2));
        let t0 = Instant::now();
        c.admit(t0).unwrap();
        c.admit(t0).unwrap();
        assert!(c.admit(t0 + Duration::from_secs(30)).is_err());
        c.admit(t0 + Duration::from_secs(61)).unwrap();
    }

    #[test]
    fn query_urls_are_encoded() {
        let u = query_url(&cfg(1), "a b&c=d/é", 3);
        assert_eq!(
            u,
            "http://127.0.0.1:1/search?q=a%20b%26c%3Dd%2F%C3%A9&format=json"
        );
        let mut b = cfg(1);
        b.provider = Provider::Brave;
        b.endpoint = BRAVE_ENDPOINT.into();
        assert_eq!(
            query_url(&b, "x", 3),
            format!("{BRAVE_ENDPOINT}?q=x&count=3")
        );
    }

    #[tokio::test]
    async fn switched_off_cell_refuses_searches() {
        let mut c = WebSearchCell::disabled();
        assert!(c.admit(Instant::now()).is_err());
        assert_eq!(WebSearchFactory(None).descriptor(), "web_search/v1/{off}");
    }

    #[test]
    fn brave_without_key_fails_without_network() {
        let mut b = cfg(1);
        b.provider = Provider::Brave;
        let e = search_blocking(&b, "x", 1).unwrap_err();
        assert!(e.to_string().contains("no API key"), "{e}");
    }
}
