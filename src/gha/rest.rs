//! GitHub REST API client for Actions cache management.
//!
//! Used by `hestia gc`: unlike the Twirp API (runtime token, job-scoped),
//! the REST API is authenticated with `GITHUB_TOKEN` and can list and
//! **delete** cache entries:
//!
//! ```text
//! GET    /repos/{repo}/actions/caches?key={prefix}&ref={ref}&per_page=&page=
//! DELETE /repos/{repo}/actions/caches?key={key}&ref={ref}
//! DELETE /repos/{repo}/actions/caches/{id}
//! ```
//!
//! The workflow needs `permissions: actions: write` for deletion.

use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use tokio::time::Instant;

use crate::gha::Error;

/// Default GitHub API endpoint; `GITHUB_API_URL` overrides it (GHES).
const DEFAULT_API_URL: &str = "https://api.github.com";

pub const ENV_GITHUB_TOKEN: &str = "GITHUB_TOKEN";
pub const ENV_GITHUB_REPOSITORY: &str = "GITHUB_REPOSITORY";
pub const ENV_GITHUB_API_URL: &str = "GITHUB_API_URL";
pub const ENV_GITHUB_REF: &str = "GITHUB_REF";

const PER_PAGE: u32 = 100;

/// GitHub asks for at least one second between mutating requests:
/// <https://docs.github.com/en/rest/using-the-rest-api/best-practices-for-using-the-rest-api>
const MUTATION_INTERVAL: Duration = Duration::from_secs(1);

/// Wait before retrying a rate-limited request that carried no Retry-After
/// header (GitHub documents "at least one minute").
const RATE_LIMIT_FALLBACK_WAIT: Duration = Duration::from_secs(60);

/// Give up after this many rate-limited responses for a single request.
const RATE_LIMIT_MAX_ATTEMPTS: u32 = 5;

/// Never sleep longer than this on a server-provided Retry-After: the
/// header is server-controlled data and must not be able to stall a GC run
/// indefinitely.
const MAX_RETRY_AFTER: Duration = Duration::from_secs(300);

/// Retries for transient failures (5xx, dropped connections), mirroring the
/// data plane's policy in [`crate::gha::blob`].
const TRANSIENT_RETRIES: u32 = 3;

/// First transient-retry delay; doubles per attempt.
const TRANSIENT_RETRY_DELAY: Duration = Duration::from_millis(500);

/// Build the caches collection URL for a repository.
fn caches_url(api_url: &str, repo: &str) -> String {
    format!(
        "{}/repos/{repo}/actions/caches",
        api_url.trim_end_matches('/')
    )
}

// The REST API reports `created_at` / `last_accessed_at` as RFC 3339 UTC
// strings ("2019-01-24T22:45:36.000Z"). GC compares them against unix-second
// clocks, so both directions of the conversion live here (the fake GHA
// backend uses the formatter so tests exercise the same parser as
// production). Calendar math follows Howard Hinnant's civil-date algorithms;
// no chrono/time dependency needed for one fixed format.

/// Days since 1970-01-01 for a proleptic Gregorian calendar date.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = (year - era * 400) as u64;
    let month_shifted = (month + 9) % 12;
    let day_of_year = (153 * month_shifted + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year as u64;
    era * 146_097 + day_of_era as i64 - 719_468
}

/// Days in `month` of `year` (proleptic Gregorian).
fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
            if leap { 29 } else { 28 }
        }
    }
}

/// Inverse of [`days_from_civil`].
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let days = days + 719_468;
    let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
    let day_of_era = (days - era * 146_097) as u64;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_shifted = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_shifted + 2) / 5 + 1) as u32;
    let month = if month_shifted < 10 {
        month_shifted + 3
    } else {
        month_shifted - 9
    } as u32;
    let year = year_of_era as i64 + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// Parse an RFC 3339 UTC timestamp (the format the GitHub REST API emits)
/// into unix seconds. Fractional seconds are accepted and ignored. Returns
/// `None` for non-UTC offsets or malformed input.
pub fn parse_timestamp(s: &str) -> Option<u64> {
    let s = s.trim();
    let bytes = s.as_bytes();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || (bytes[10] != b'T' && bytes[10] != b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }
    // Integer FromStr alone is too lenient (it accepts a leading '+'), so
    // every field byte must be an ASCII digit.
    const DIGIT_POSITIONS: [usize; 14] = [0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15, 17, 18];
    if DIGIT_POSITIONS.iter().any(|&i| !bytes[i].is_ascii_digit()) {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    let month: u32 = s.get(5..7)?.parse().ok()?;
    let day: u32 = s.get(8..10)?.parse().ok()?;
    let hour: u64 = s.get(11..13)?.parse().ok()?;
    let minute: u64 = s.get(14..16)?.parse().ok()?;
    let second: u64 = s.get(17..19)?.parse().ok()?;
    // second == 60 is allowed for leap seconds and clamped below;
    // days_from_civil is pure arithmetic, so an impossible date like
    // Feb 31 would silently roll into March instead of being rejected.
    if !(1..=12).contains(&month)
        || !(1..=days_in_month(year, month)).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
    {
        return None;
    }
    // Optional fractional seconds, then a UTC marker.
    let mut rest = &s[19..];
    if let Some(stripped) = rest.strip_prefix('.') {
        rest = stripped.trim_start_matches(|c: char| c.is_ascii_digit());
        if rest.len() == stripped.len() {
            // RFC 3339 requires at least one fractional digit.
            return None;
        }
    }
    if rest != "Z" && rest != "z" && rest != "+00:00" {
        return None;
    }
    // Leap seconds (second == 60) clamp to 59.
    let second = second.min(59);
    let days = days_from_civil(year, month, day);
    let seconds = days.checked_mul(86_400)? + (hour * 3600 + minute * 60 + second) as i64;
    u64::try_from(seconds).ok()
}

/// Format unix seconds as an RFC 3339 UTC timestamp
/// (`YYYY-MM-DDTHH:MM:SSZ`), the inverse of [`parse_timestamp`].
pub fn format_timestamp(seconds: u64) -> String {
    let days = (seconds / 86_400) as i64;
    let in_day = seconds % 86_400;
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        in_day / 3600,
        (in_day % 3600) / 60,
        in_day % 60
    )
}

/// One cache entry as reported by the REST API.
///
/// `last_accessed_at` is the LRU clock: downloads through the Twirp/Azure
/// path bump it, which is what makes 1-byte Range reads work as GC touches.
#[derive(Debug, Clone, Deserialize)]
pub struct CacheEntry {
    pub id: u64,
    pub key: String,
    /// Cache `version` namespace the entry was created under (the value the
    /// Twirp client sent with CreateCacheEntry). Lets GC distinguish its own
    /// entries from same-key entries of other namespaces (salted runs,
    /// foreign workflows): the listing itself is version-blind.
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub last_accessed_at: String,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub size_in_bytes: u64,
}

impl CacheEntry {
    /// `created_at` as unix seconds (`None` if unparsable).
    pub fn created_unix(&self) -> Option<u64> {
        parse_timestamp(&self.created_at)
    }

    /// `last_accessed_at` as unix seconds (`None` if unparsable).
    pub fn last_accessed_unix(&self) -> Option<u64> {
        parse_timestamp(&self.last_accessed_at)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct CacheList {
    pub total_count: u64,
    #[serde(default)]
    pub actions_caches: Vec<CacheEntry>,
}

#[derive(Debug, Clone)]
pub struct RestClient {
    http: reqwest::Client,
    api_url: String,
    repo: String,
    token: String,
    mutation_interval: Duration,
    rate_limit_fallback_wait: Duration,
    /// When the last mutating request was sent. Shared across clones so
    /// pacing holds globally, not per handle.
    last_mutation: Arc<tokio::sync::Mutex<Option<Instant>>>,
    /// Git ref this client is scoped to, e.g. `refs/heads/main` or
    /// `refs/pull/12/merge`. `None` addresses the whole repository.
    git_ref: Option<String>,
}

impl RestClient {
    pub fn new(
        http: reqwest::Client,
        api_url: impl Into<String>,
        repo: impl Into<String>,
        token: impl Into<String>,
    ) -> Self {
        Self {
            http,
            api_url: api_url.into(),
            repo: repo.into(),
            token: token.into(),
            mutation_interval: MUTATION_INTERVAL,
            rate_limit_fallback_wait: RATE_LIMIT_FALLBACK_WAIT,
            last_mutation: Arc::new(tokio::sync::Mutex::new(None)),
            git_ref: None,
        }
    }

    /// Override the request pacing (tests use short intervals).
    pub fn with_pacing(
        mut self,
        mutation_interval: Duration,
        rate_limit_fallback_wait: Duration,
    ) -> Self {
        self.mutation_interval = mutation_interval;
        self.rate_limit_fallback_wait = rate_limit_fallback_wait;
        self
    }

    /// Narrow this client's listings and key deletes to one git ref.
    pub fn with_ref(mut self, git_ref: impl Into<String>) -> Self {
        self.git_ref = Some(git_ref.into());
        self
    }

    /// Narrow this client to `GITHUB_REF` from the environment.
    pub fn with_ref_from_env(self) -> Result<Self, Error> {
        let git_ref =
            std::env::var(ENV_GITHUB_REF).map_err(|_| Error::MissingEnv(ENV_GITHUB_REF))?;
        if git_ref.is_empty() {
            return Err(Error::MissingEnv(ENV_GITHUB_REF));
        }
        Ok(self.with_ref(git_ref))
    }

    /// Build a client from `GITHUB_TOKEN` / `GITHUB_REPOSITORY`
    /// (and `GITHUB_API_URL` if set, for GHES).
    pub fn from_env(http: reqwest::Client) -> Result<Self, Error> {
        let token =
            std::env::var(ENV_GITHUB_TOKEN).map_err(|_| Error::MissingEnv(ENV_GITHUB_TOKEN))?;
        let repo = std::env::var(ENV_GITHUB_REPOSITORY)
            .map_err(|_| Error::MissingEnv(ENV_GITHUB_REPOSITORY))?;
        let api_url =
            std::env::var(ENV_GITHUB_API_URL).unwrap_or_else(|_| DEFAULT_API_URL.to_string());
        if token.is_empty() {
            return Err(Error::MissingEnv(ENV_GITHUB_TOKEN));
        }
        if !repo.contains('/') {
            return Err(Error::InvalidEnv {
                name: ENV_GITHUB_REPOSITORY,
                reason: format!("expected owner/repo, got {repo:?}"),
            });
        }
        Ok(Self::new(http, api_url, repo, token))
    }

    fn caches_url(&self) -> String {
        caches_url(&self.api_url, &self.repo)
    }

    fn request(&self, method: reqwest::Method, url: &str) -> reqwest::RequestBuilder {
        self.http
            .request(method, url)
            .bearer_auth(&self.token)
            .header(reqwest::header::ACCEPT, "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .header(reqwest::header::USER_AGENT, "hestia")
    }

    /// Hold back a mutating request until `mutation_interval` has passed
    /// since the previous one.
    async fn pace_mutation(&self) {
        let mut last = self.last_mutation.lock().await;
        if let Some(at) = *last {
            tokio::time::sleep_until(at + self.mutation_interval).await;
        }
        *last = Some(Instant::now());
    }

    /// Send a request, waiting and retrying when GitHub rate-limits it and
    /// retrying transient failures (5xx, dropped connections) with bounded
    /// backoff. `mutating` requests are additionally paced. Every request this
    /// client sends is idempotent (listing pages, deletes), so retrying is
    /// always safe.
    ///
    /// Rate limits answer 403 or 429. A Retry-After header or a "rate limit"
    /// message distinguishes them from a real permission error.
    async fn send_raw(
        &self,
        url: &str,
        request: reqwest::RequestBuilder,
        mutating: bool,
    ) -> Result<reqwest::Response, Error> {
        let mut attempts = 0;
        let mut transient_left = TRANSIENT_RETRIES;
        let mut transient_delay = TRANSIENT_RETRY_DELAY;
        loop {
            if mutating {
                self.pace_mutation().await;
            }
            let result = request
                .try_clone()
                .expect("cache API requests have no streaming body")
                .send()
                .await;
            let response = match result {
                Ok(response) => response,
                Err(err) => {
                    let error = Error::Http(err);
                    if crate::gha::blob::is_transient(&error) && transient_left > 0 {
                        transient_left -= 1;
                        tokio::time::sleep(transient_delay).await;
                        transient_delay *= 2;
                        continue;
                    }
                    return Err(error);
                }
            };
            let status = response.status();
            if status.is_success() {
                return Ok(response);
            }

            if status.is_server_error() && transient_left > 0 {
                transient_left -= 1;
                tokio::time::sleep(transient_delay).await;
                transient_delay *= 2;
                continue;
            }

            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok())
                .map(Duration::from_secs);
            let body = response.text().await.unwrap_or_default();

            let rate_limited = (status == reqwest::StatusCode::FORBIDDEN
                || status == reqwest::StatusCode::TOO_MANY_REQUESTS)
                && (retry_after.is_some() || body.to_lowercase().contains("rate limit"));
            attempts += 1;
            if !rate_limited || attempts >= RATE_LIMIT_MAX_ATTEMPTS {
                return Err(Error::Status {
                    status: status.as_u16(),
                    url: url.to_string(),
                    body,
                });
            }
            let wait = retry_after
                .unwrap_or(self.rate_limit_fallback_wait)
                .min(MAX_RETRY_AFTER);
            eprintln!("GitHub rate limit on {url}: waiting {wait:?} before retrying");
            tokio::time::sleep(wait).await;
        }
    }

    async fn send<T: serde::de::DeserializeOwned>(
        &self,
        url: &str,
        request: reqwest::RequestBuilder,
        mutating: bool,
    ) -> Result<T, Error> {
        Ok(self.send_raw(url, request, mutating).await?.json().await?)
    }

    /// List all cache entries whose key starts with `key_prefix`
    /// (empty prefix lists everything). Follows pagination.
    ///
    /// Pages are requested sorted by `created_at` ascending: GitHub's
    /// default order (`last_accessed_at` descending) is mutable — every
    /// cache download by any concurrent CI job bumps an entry's
    /// `last_accessed_at` and reorders the listing between page fetches,
    /// which makes page-numbered pagination skip and duplicate entries.
    /// `created_at` never changes, so the page boundaries stay stable.
    pub async fn list_caches(&self, key_prefix: &str) -> Result<Vec<CacheEntry>, Error> {
        let listing = self.list_caches_bounded(key_prefix, u64::MAX).await?;
        Ok(listing.expect("an unbounded listing never bails out"))
    }

    /// Like [`Self::list_caches`], but returns `Ok(None)` when the
    /// server-reported `total_count` exceeds `max_total`. The counter is
    /// only a bail-out heuristic; termination still uses the short-page
    /// rule below.
    pub async fn list_caches_bounded(
        &self,
        key_prefix: &str,
        max_total: u64,
    ) -> Result<Option<Vec<CacheEntry>>, Error> {
        let url = self.caches_url();
        let mut entries = Vec::new();
        let mut page: u32 = 1;
        loop {
            let mut request = self.request(reqwest::Method::GET, &url).query(&[
                ("per_page", PER_PAGE.to_string()),
                ("page", page.to_string()),
                ("sort", "created_at".to_string()),
                ("direction", "asc".to_string()),
            ]);
            if !key_prefix.is_empty() {
                request = request.query(&[("key", key_prefix)]);
            }
            if let Some(git_ref) = &self.git_ref {
                request = request.query(&[("ref", git_ref)]);
            }
            let list: CacheList = self.send(&url, request, false).await?;
            if list.total_count > max_total {
                return Ok(None);
            }
            // Termination must not depend on `total_count` ever becoming
            // consistent with the returned pages: the counter can be stale
            // or shrunk by concurrent deletions while later pages still
            // hold entries. A short page (fewer than requested) is the only
            // trustworthy end marker: it means nothing exists past this
            // offset right now, whatever the server claims.
            let received = list.actions_caches.len();
            entries.extend(list.actions_caches);
            if received < PER_PAGE as usize {
                return Ok(Some(entries));
            }
            page += 1;
        }
    }

    /// Delete every cache entry whose key starts with `key` in this client's
    /// ref scope (the whole repository when unscoped). The prefix match means
    /// a short key can remove unrelated entries. Returns the deleted entries.
    /// Deleting a non-existent key is not an error and returns an empty list
    /// (GC idempotence).
    pub async fn delete_by_key(&self, key: &str) -> Result<Vec<CacheEntry>, Error> {
        let url = self.caches_url();
        let mut request = self
            .request(reqwest::Method::DELETE, &url)
            .query(&[("key", key)]);
        if let Some(git_ref) = &self.git_ref {
            request = request.query(&[("ref", git_ref)]);
        }
        match self.send(&url, request, true).await {
            Ok(CacheList { actions_caches, .. }) => Ok(actions_caches),
            // GitHub returns 404 when nothing matched the key.
            Err(Error::Status { status: 404, .. }) => Ok(Vec::new()),
            Err(err) => Err(err),
        }
    }

    /// Delete the single cache entry with this numeric id
    /// (`DELETE .../actions/caches/{id}`).
    ///
    /// Unlike [`Self::delete_by_key`], this avoids prefix matching and does not
    /// delete same-key copies in other refs or cache versions. Returns `true`
    /// if the entry was deleted, `false` if it was already gone (404, GC
    /// idempotence).
    pub async fn delete_by_id(&self, id: u64) -> Result<bool, Error> {
        let url = format!("{}/{id}", self.caches_url());
        let request = self.request(reqwest::Method::DELETE, &url);
        match self.send_raw(&url, request, true).await {
            Ok(_) => Ok(true),
            Err(Error::Status { status: 404, .. }) => Ok(false),
            Err(err) => Err(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_parses_github_rest_format() {
        // Example straight from the GitHub REST API documentation.
        assert_eq!(
            parse_timestamp("2019-01-24T22:45:36.000Z"),
            Some(1_548_369_936)
        );
        // Without fractional seconds.
        assert_eq!(parse_timestamp("2019-01-24T22:45:36Z"), Some(1_548_369_936));
        // Explicit UTC offset.
        assert_eq!(
            parse_timestamp("2019-01-24T22:45:36+00:00"),
            Some(1_548_369_936)
        );
        // Epoch and a leap-year date.
        assert_eq!(parse_timestamp("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_timestamp("2024-02-29T12:00:00Z"), Some(1_709_208_000));
        // Garbage.
        assert_eq!(parse_timestamp(""), None);
        assert_eq!(parse_timestamp("not a timestamp"), None);
        assert_eq!(parse_timestamp("2019-13-24T22:45:36Z"), None);
        assert_eq!(parse_timestamp("2019-01-24T22:45:36+02:00"), None);
        // Impossible calendar dates must not silently roll over.
        assert_eq!(parse_timestamp("2026-02-31T00:00:00Z"), None);
        assert_eq!(parse_timestamp("2023-02-29T00:00:00Z"), None);
        assert_eq!(parse_timestamp("2019-04-31T00:00:00Z"), None);
        // Seconds beyond the leap-second value must not silently clamp.
        assert_eq!(parse_timestamp("2019-01-24T22:45:99Z"), None);
        // Leap seconds themselves still clamp to :59.
        assert_eq!(
            parse_timestamp("2019-01-24T22:45:60Z"),
            Some(1_548_369_936 + 23)
        );
        // RFC 3339 requires at least one digit after the decimal point.
        assert_eq!(parse_timestamp("2019-01-24T22:45:36.Z"), None);
        // Field bytes must be digits; integer FromStr would accept "+1".
        assert_eq!(parse_timestamp("2019-+1-24T22:45:36Z"), None);
        assert_eq!(parse_timestamp("+019-01-24T22:45:36Z"), None);
    }

    #[test]
    fn timestamp_format_parse_round_trip() {
        for seconds in [
            0u64,
            1,
            86_399,
            86_400,
            1_548_369_936,
            1_709_208_000,
            4_102_444_799,
        ] {
            let formatted = format_timestamp(seconds);
            assert_eq!(
                parse_timestamp(&formatted),
                Some(seconds),
                "round trip failed for {seconds} ({formatted})"
            );
        }
        assert_eq!(format_timestamp(1_548_369_936), "2019-01-24T22:45:36Z");
    }

    #[test]
    fn caches_url_layout() {
        // No reqwest::Client here: TLS client construction requires system
        // CA certs, which do not exist in the Nix build sandbox.
        assert_eq!(
            caches_url("https://api.github.com/", "nix-community/hestia"),
            "https://api.github.com/repos/nix-community/hestia/actions/caches"
        );
    }

    #[test]
    fn cache_list_deserializes_github_response() {
        let json = r#"{
            "total_count": 1,
            "actions_caches": [{
                "id": 505,
                "ref": "refs/heads/main",
                "key": "pack-abc123",
                "version": "73885106f58cc52a7df9ec4d4a5622a5614813162cb516c759a30af6bf56e6f0",
                "last_accessed_at": "2019-01-24T22:45:36.000Z",
                "created_at": "2019-01-24T22:45:36.000Z",
                "size_in_bytes": 1024
            }]
        }"#;
        let list: CacheList = serde_json::from_str(json).unwrap();
        assert_eq!(list.total_count, 1);
        assert_eq!(list.actions_caches[0].id, 505);
        assert_eq!(list.actions_caches[0].key, "pack-abc123");
        assert_eq!(list.actions_caches[0].size_in_bytes, 1024);
    }
}
