//! Rate limiting and traffic control.
//!
//! Limits apply when a client **starts new work**: a simple query, or the first message of an
//! extended-protocol batch, while not inside a transaction block. Statements inside an open
//! transaction are never delayed or rejected, so a transaction the gateway let start can
//! always finish.
//!
//! Two kinds of limiter, both checked for every unit of new work:
//!
//! - **Per user × database** (phase 1): `query_rate_limit` / `query_rate_burst` in
//!   `pool_config`, layered like every other pool setting.
//! - **Traffic classes** (phase 2): top-level `traffic_classes`, matched per statement by a
//!   `/* pg_gateway:class=<name> */` comment, or else by the first class whose filters
//!   (databases, users, application names, read/write) all match. A class can limit rate
//!   (`query_rate_limit`, `query_rate_burst`) and concurrency (`max_active_queries`: clients
//!   of the class busy at once, from the start of their work until the server is idle again,
//!   so a transaction counts until it ends). `mode = "shadow"` only counts what would have
//!   been limited.
//!
//! Over a limit, the work waits (up to `query_wait_timeout_seconds`; a wait that can't fit is
//! not started at all), then is rejected with a non-fatal `ERROR 53400`; the connection stays
//! usable and Postgres never sees the statement. Limits are per gateway process.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::read_routing::{classify, cstring, parse_message, tokenize, Route};

/// Comment hint that puts a statement in a traffic class: `/* pg_gateway:class=reporting */`.
pub const CLASS_HINT: &str = "pg_gateway:class=";

/// Queries per second; fractions allowed (`0.5` = one every two seconds).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(transparent)]
pub struct QueryRate(pub f64);

impl PartialEq for QueryRate {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for QueryRate {}

impl std::fmt::Display for QueryRate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Which statements a traffic class covers.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StatementFilter {
    #[default]
    Any,
    /// Read-only statements (the read-routing classifier says replica-safe).
    Read,
    /// Everything else.
    Write,
}

/// `enforce` (default) or `shadow` (count, never limit).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LimitMode {
    #[default]
    Enforce,
    Shadow,
}

impl LimitMode {
    pub fn as_str(self) -> &'static str {
        match self {
            LimitMode::Enforce => "enforce",
            LimitMode::Shadow => "shadow",
        }
    }
}

/// One entry of the top-level `traffic_classes` list (first match wins).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TrafficClassConfig {
    pub name: String,
    /// Logical databases this class covers (empty = all).
    #[serde(default)]
    pub databases: Vec<String>,
    /// Users (empty = all).
    #[serde(default)]
    pub users: Vec<String>,
    /// Client `application_name` values, from startup or a tracked `SET` (empty = all).
    #[serde(default)]
    pub application_names: Vec<String>,
    #[serde(default)]
    pub statements: StatementFilter,
    #[serde(default)]
    pub query_rate_limit: Option<QueryRate>,
    #[serde(default)]
    pub query_rate_burst: Option<u32>,
    #[serde(default)]
    pub max_active_queries: Option<u32>,
    #[serde(default)]
    pub mode: LimitMode,
}

impl TrafficClassConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        let label = format!("traffic class `{}`", self.name);
        anyhow::ensure!(
            !self.name.is_empty()
                && self
                    .name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'),
            "{label}: name must be non-empty letters, digits, `_` or `-`"
        );
        anyhow::ensure!(
            self.query_rate_limit.is_some() || self.max_active_queries.is_some(),
            "{label}: set query_rate_limit and/or max_active_queries"
        );
        validate_rate(&label, self.query_rate_limit, self.query_rate_burst)?;
        anyhow::ensure!(
            self.max_active_queries != Some(0),
            "{label}: max_active_queries must be at least 1"
        );
        Ok(())
    }

    fn matches(&self, unit: &Unit<'_>) -> bool {
        let listed = |list: &[String], value: Option<&str>| {
            list.is_empty() || value.is_some_and(|v| list.iter().any(|item| item == v))
        };
        listed(&self.databases, Some(unit.database))
            && listed(&self.users, Some(unit.user))
            && listed(&self.application_names, unit.application_name)
            && match self.statements {
                StatementFilter::Any => true,
                StatementFilter::Read => unit.is_read(),
                StatementFilter::Write => !unit.is_read(),
            }
    }
}

/// Shared checks for a rate and burst pair (pool settings and classes).
pub fn validate_rate(
    label: &str,
    rate: Option<QueryRate>,
    burst: Option<u32>,
) -> anyhow::Result<()> {
    if let Some(QueryRate(rate)) = rate {
        anyhow::ensure!(
            rate.is_finite() && rate >= 0.0,
            "{label}: query_rate_limit must be a number >= 0 (0 = unlimited)"
        );
    }
    anyhow::ensure!(
        burst != Some(0),
        "{label}: query_rate_burst must be at least 1"
    );
    Ok(())
}

/// Rate and burst as used at runtime; `None` = unlimited. Burst defaults to the rate rounded up.
pub fn resolve_rate(rate: Option<QueryRate>, burst: Option<u32>) -> Option<(f64, u32)> {
    let rate = rate.map(|r| r.0).filter(|r| *r > 0.0)?;
    Some((rate, burst.unwrap_or_else(|| (rate.ceil() as u32).max(1))))
}

// ── token bucket ───────────────────────────────────────────────────────────────────────

/// Token bucket with reservations: a caller that has to wait reserves its token up front, so
/// concurrent waiters queue fairly and a wait that can't fit the caller's deadline is refused
/// without consuming anything. All methods take `now` so the math is testable.
#[derive(Debug)]
pub struct TokenBucket {
    rate: f64,
    burst: f64,
    state: Mutex<(f64, Instant)>,
}

impl TokenBucket {
    pub fn new(rate: f64, burst: u32, now: Instant) -> Self {
        Self {
            rate,
            burst: f64::from(burst),
            state: Mutex::new((f64::from(burst), now)),
        }
    }

    fn refill(&self, tokens: &mut f64, at: &mut Instant, now: Instant) {
        let elapsed = now.saturating_duration_since(*at).as_secs_f64();
        *tokens = (*tokens + elapsed * self.rate).min(self.burst);
        *at = now.max(*at);
    }

    /// Reserve one token. `Some(ZERO)`: go now; `Some(wait)`: reserved, go after `wait`;
    /// `None`: the wait would exceed `max_wait`, nothing reserved.
    pub fn reserve(&self, now: Instant, max_wait: Option<Duration>) -> Option<Duration> {
        let mut guard = self.state.lock().unwrap();
        let (tokens, at) = &mut *guard;
        self.refill(tokens, at, now);
        if *tokens >= 1.0 {
            *tokens -= 1.0;
            return Some(Duration::ZERO);
        }
        let wait = Duration::from_secs_f64((1.0 - *tokens) / self.rate);
        if max_wait.is_some_and(|max| wait > max) {
            return None;
        }
        *tokens -= 1.0;
        Some(wait)
    }

    /// Take a token only if one is available right now (shadow mode: never goes into debt).
    pub fn try_take(&self, now: Instant) -> bool {
        let mut guard = self.state.lock().unwrap();
        let (tokens, at) = &mut *guard;
        self.refill(tokens, at, now);
        if *tokens >= 1.0 {
            *tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

// ── active-query limit ─────────────────────────────────────────────────────────────────

#[derive(Debug)]
pub struct ActiveLimit {
    max: u32,
    active: Mutex<u32>,
    notify: Notify,
}

/// Held while a client of the class is busy; dropping it frees the slot.
#[derive(Debug)]
pub struct ActivePermit {
    limit: Arc<ActiveLimit>,
}

impl Drop for ActivePermit {
    fn drop(&mut self) {
        *self.limit.active.lock().unwrap() -= 1;
        self.limit.notify.notify_waiters();
    }
}

impl ActiveLimit {
    pub fn new(max: u32) -> Arc<Self> {
        Arc::new(Self {
            max,
            active: Mutex::new(0),
            notify: Notify::new(),
        })
    }

    pub fn active(&self) -> u32 {
        *self.active.lock().unwrap()
    }

    pub fn try_acquire(self: &Arc<Self>) -> Option<ActivePermit> {
        let mut active = self.active.lock().unwrap();
        (*active < self.max).then(|| {
            *active += 1;
            ActivePermit {
                limit: Arc::clone(self),
            }
        })
    }

    /// Wait for a slot until `deadline` (`None` = no deadline).
    pub async fn acquire(self: &Arc<Self>, deadline: Option<Instant>) -> Option<ActivePermit> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(permit) = self.try_acquire() {
                return Some(permit);
            }
            match deadline {
                Some(deadline) => {
                    if tokio::time::timeout_at(deadline.into(), notified)
                        .await
                        .is_err()
                    {
                        return self.try_acquire();
                    }
                }
                None => notified.await,
            }
        }
    }
}

// ── limiters ───────────────────────────────────────────────────────────────────────────

/// Who a limiter applies to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    User { user: String, database: String },
    Class { name: String },
}

#[derive(Debug, Default)]
pub struct LimiterStats {
    pub admitted: AtomicU64,
    pub waited: AtomicU64,
    pub rejected: AtomicU64,
    pub shadowed: AtomicU64,
}

#[derive(Debug)]
pub struct Limiter {
    pub scope: Scope,
    pub mode: LimitMode,
    rate: Option<(f64, u32)>,
    bucket: Option<TokenBucket>,
    active: Option<Arc<ActiveLimit>>,
    pub stats: LimiterStats,
}

impl Limiter {
    fn new(
        scope: Scope,
        mode: LimitMode,
        rate: Option<(f64, u32)>,
        max_active: Option<u32>,
    ) -> Self {
        Self {
            scope,
            mode,
            rate,
            bucket: rate.map(|(rate, burst)| TokenBucket::new(rate, burst, Instant::now())),
            active: max_active.map(ActiveLimit::new),
            stats: LimiterStats::default(),
        }
    }

    fn label(&self) -> String {
        match &self.scope {
            Scope::User { user, database } => format!("user \"{user}\" on database \"{database}\""),
            Scope::Class { name } => format!("traffic class \"{name}\""),
        }
    }
}

/// One unit of new work, as the limiters see it.
pub struct Unit<'a> {
    pub user: &'a str,
    pub database: &'a str,
    pub application_name: Option<&'a str>,
    /// The first message of the unit (simple query or extended-protocol message).
    pub frame: &'a [u8],
}

impl Unit<'_> {
    fn sql(&self) -> Option<&str> {
        match self.frame.first() {
            Some(b'Q') => cstring(self.frame, 5).map(|(sql, _)| sql),
            Some(b'P') => parse_message(self.frame).map(|(_, sql)| sql),
            _ => None,
        }
    }

    fn is_read(&self) -> bool {
        self.sql()
            .is_some_and(|sql| classify(sql) == Route::Replica)
    }

    /// `pg_gateway:class=<name>` from a comment, if any.
    fn class_hint(&self) -> Option<String> {
        let sql = self.sql()?;
        if !sql.contains(CLASS_HINT) {
            return None;
        }
        tokenize(sql)?.comments.iter().find_map(|comment| {
            let start = comment.find(CLASS_HINT)? + CLASS_HINT.len();
            let name: String = comment[start..]
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
                .collect();
            (!name.is_empty()).then_some(name)
        })
    }
}

/// Is `frame` the start of a new unit of work? `unsynced`: extended-protocol messages were
/// sent since the last `Sync`.
pub fn starts_unit(frame: &[u8], unsynced: bool) -> bool {
    match frame.first() {
        Some(b'Q') | Some(b'F') => true,
        Some(b'P' | b'B' | b'D' | b'E' | b'C' | b'H') => !unsynced,
        _ => false,
    }
}

/// All limiters of one gateway.
pub struct Traffic {
    classes: Vec<(TrafficClassConfig, Arc<Limiter>)>,
    users: Mutex<HashMap<(String, String), Arc<Limiter>>>,
}

/// Per-client admission state.
#[derive(Debug, Default)]
pub struct ClientTraffic {
    /// Some limiter can apply to this client.
    pub enabled: bool,
    /// `application_name` from the startup packet.
    pub startup_application_name: Option<String>,
    /// The client's per-user limiter (phase 1), if configured.
    pub user_limiter: Option<Arc<Limiter>>,
    /// Concurrency slot held while the client is busy (released at an idle `ReadyForQuery`).
    pub held: Option<ActivePermit>,
}

impl ClientTraffic {
    /// The client is idle again (server sent an idle `ReadyForQuery` for all its work).
    pub fn idle(&mut self) {
        self.held = None;
    }
}

impl Traffic {
    pub fn new(classes: &[TrafficClassConfig]) -> Self {
        Self {
            classes: classes
                .iter()
                .map(|class| {
                    let limiter = Limiter::new(
                        Scope::Class {
                            name: class.name.clone(),
                        },
                        class.mode,
                        resolve_rate(class.query_rate_limit, class.query_rate_burst),
                        class.max_active_queries,
                    );
                    (class.clone(), Arc::new(limiter))
                })
                .collect(),
            users: Mutex::new(HashMap::new()),
        }
    }

    /// Admission state for a new client; `rate`: its resolved per-user rate (phase 1).
    pub fn client(
        &self,
        user: &str,
        database: &str,
        rate: Option<(f64, u32)>,
        startup_application_name: Option<String>,
    ) -> ClientTraffic {
        let user_limiter = rate.map(|rate| {
            let mut users = self.users.lock().unwrap();
            Arc::clone(
                users
                    .entry((user.to_string(), database.to_string()))
                    .or_insert_with(|| {
                        Arc::new(Limiter::new(
                            Scope::User {
                                user: user.to_string(),
                                database: database.to_string(),
                            },
                            LimitMode::Enforce,
                            Some(rate),
                            None,
                        ))
                    }),
            )
        });
        ClientTraffic {
            enabled: user_limiter.is_some() || !self.classes.is_empty(),
            startup_application_name,
            user_limiter,
            held: None,
        }
    }

    /// The traffic class of one unit: an explicit hint naming an existing class, else the first
    /// class whose filters match.
    pub fn class_for(&self, unit: &Unit<'_>) -> Option<&Arc<Limiter>> {
        if self.classes.is_empty() {
            return None;
        }
        if let Some(name) = unit.class_hint() {
            if let Some((_, limiter)) = self.classes.iter().find(|(class, _)| class.name == name) {
                return Some(limiter);
            }
        }
        self.classes
            .iter()
            .find(|(class, _)| class.matches(unit))
            .map(|(_, limiter)| limiter)
    }

    /// Admit one unit of new work, waiting if needed until `deadline`. `Err` carries the message
    /// for the client's `ERROR 53400`.
    pub async fn admit(
        &self,
        client: &mut ClientTraffic,
        unit: &Unit<'_>,
        deadline: Option<Instant>,
    ) -> Result<(), String> {
        let class = self.class_for(unit).cloned();
        let limiters: Vec<Arc<Limiter>> =
            client.user_limiter.iter().cloned().chain(class).collect();
        // Counted only once the unit passes every limiter.
        let mut passed: Vec<(&Arc<Limiter>, bool)> = Vec::with_capacity(limiters.len());
        for limiter in &limiters {
            let mut waited = false;
            if let (Some(bucket), Some((rate, _))) = (&limiter.bucket, limiter.rate) {
                let now = Instant::now();
                match limiter.mode {
                    LimitMode::Shadow => {
                        if !bucket.try_take(now) {
                            limiter.stats.shadowed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    LimitMode::Enforce => {
                        let max_wait = deadline.map(|d| d.saturating_duration_since(now));
                        match bucket.reserve(now, max_wait) {
                            Some(wait) if wait.is_zero() => {}
                            Some(wait) => {
                                waited = true;
                                tokio::time::sleep(wait).await;
                            }
                            None => {
                                limiter.stats.rejected.fetch_add(1, Ordering::Relaxed);
                                return Err(format!(
                                    "rate limit exceeded for {} ({rate} queries/s)",
                                    limiter.label()
                                ));
                            }
                        }
                    }
                }
            }
            if let (Some(active), true) = (&limiter.active, client.held.is_none()) {
                match limiter.mode {
                    LimitMode::Shadow => {
                        if active.active() >= active.max {
                            limiter.stats.shadowed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    LimitMode::Enforce => {
                        let permit = match active.try_acquire() {
                            Some(permit) => Some(permit),
                            None => {
                                waited = true;
                                active.acquire(deadline).await
                            }
                        };
                        match permit {
                            Some(permit) => client.held = Some(permit),
                            None => {
                                limiter.stats.rejected.fetch_add(1, Ordering::Relaxed);
                                return Err(format!(
                                    "too many active queries for {} (max {})",
                                    limiter.label(),
                                    active.max
                                ));
                            }
                        }
                    }
                }
            }
            passed.push((limiter, waited));
        }
        for (limiter, waited) in passed {
            if waited {
                limiter.stats.waited.fetch_add(1, Ordering::Relaxed);
            }
            limiter.stats.admitted.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Every limiter, for the admin console: classes in config order, then users.
    pub fn rows(&self) -> Vec<TrafficRow> {
        let users: Vec<Arc<Limiter>> = {
            let mut users: Vec<_> = self.users.lock().unwrap().values().cloned().collect();
            users.sort_by_key(|l| match &l.scope {
                Scope::User { user, database } => (database.clone(), user.clone()),
                Scope::Class { name } => (String::new(), name.clone()),
            });
            users
        };
        self.classes
            .iter()
            .map(|(_, limiter)| limiter)
            .chain(users.iter())
            .map(|limiter| {
                let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
                let (scope, name, database) = match &limiter.scope {
                    Scope::User { user, database } => {
                        ("user", user.clone(), Some(database.clone()))
                    }
                    Scope::Class { name } => ("class", name.clone(), None),
                };
                TrafficRow {
                    scope,
                    name,
                    database,
                    mode: limiter.mode,
                    query_rate_limit: limiter.rate.map(|(rate, _)| rate),
                    query_rate_burst: limiter.rate.map(|(_, burst)| burst),
                    max_active_queries: limiter.active.as_ref().map(|a| a.max),
                    active: limiter.active.as_ref().map_or(0, |a| a.active()),
                    admitted: load(&limiter.stats.admitted),
                    waited: load(&limiter.stats.waited),
                    rejected: load(&limiter.stats.rejected),
                    shadowed: load(&limiter.stats.shadowed),
                }
            })
            .collect()
    }
}

/// One `SHOW TRAFFIC` row.
#[derive(Debug, Clone)]
pub struct TrafficRow {
    pub scope: &'static str,
    pub name: String,
    pub database: Option<String>,
    pub mode: LimitMode,
    pub query_rate_limit: Option<f64>,
    pub query_rate_burst: Option<u32>,
    pub max_active_queries: Option<u32>,
    pub active: u32,
    pub admitted: u64,
    pub waited: u64,
    pub rejected: u64,
    pub shadowed: u64,
}

/// Non-fatal `ErrorResponse` (`ERROR 53400`) + `ReadyForQuery` (idle) for a rejected unit.
pub fn rejection_reply(message: &str) -> Vec<u8> {
    let mut body = Vec::new();
    for (field, value) in [
        (b'S', "ERROR"),
        (b'V', "ERROR"),
        (b'C', "53400"),
        (b'M', message),
    ] {
        body.push(field);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut out = vec![b'E'];
    out.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
    out.extend_from_slice(&body);
    out.extend_from_slice(&[b'Z', 0, 0, 0, 5, b'I']);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(s: f64) -> Duration {
        Duration::from_secs_f64(s)
    }

    #[test]
    fn bucket_allows_a_burst_then_paces_at_the_rate() {
        let t0 = Instant::now();
        let bucket = TokenBucket::new(2.0, 3, t0);
        for _ in 0..3 {
            assert_eq!(bucket.reserve(t0, None), Some(Duration::ZERO), "burst");
        }
        // Empty: the next token comes after 1/rate, the one after that 1/rate later.
        assert_eq!(bucket.reserve(t0, None), Some(secs(0.5)));
        assert_eq!(bucket.reserve(t0, None), Some(secs(1.0)));
        // Refills at the rate, capped at the burst.
        let later = t0 + Duration::from_secs(60);
        for _ in 0..3 {
            assert_eq!(bucket.reserve(later, None), Some(Duration::ZERO));
        }
        assert_ne!(
            bucket.reserve(later, None),
            Some(Duration::ZERO),
            "never above the burst"
        );
    }

    #[test]
    fn bucket_refuses_a_wait_that_does_not_fit_and_reserves_nothing() {
        let t0 = Instant::now();
        let bucket = TokenBucket::new(0.5, 1, t0);
        assert_eq!(bucket.reserve(t0, Some(secs(1.0))), Some(Duration::ZERO));
        // Next token in 2s: doesn't fit a 1s budget.
        assert_eq!(bucket.reserve(t0, Some(secs(1.0))), None);
        assert_eq!(
            bucket.reserve(t0, Some(secs(1.0))),
            None,
            "the refusal took nothing"
        );
        // Fits a 3s budget.
        assert_eq!(bucket.reserve(t0, Some(secs(3.0))), Some(secs(2.0)));
        // After 2s that reservation is used up; the next one is 2s away again.
        assert_eq!(bucket.reserve(t0 + secs(2.0), Some(secs(1.0))), None);
        assert_eq!(
            bucket.reserve(t0 + secs(4.0), Some(secs(1.0))),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn try_take_never_goes_into_debt() {
        let t0 = Instant::now();
        let bucket = TokenBucket::new(1.0, 1, t0);
        assert!(bucket.try_take(t0));
        assert!(!bucket.try_take(t0));
        assert!(!bucket.try_take(t0 + secs(0.5)));
        assert!(bucket.try_take(t0 + secs(1.0)));
    }

    #[test]
    fn rate_resolution_and_validation() {
        assert_eq!(resolve_rate(None, Some(5)), None);
        assert_eq!(
            resolve_rate(Some(QueryRate(0.0)), None),
            None,
            "0 = unlimited"
        );
        assert_eq!(resolve_rate(Some(QueryRate(10.0)), None), Some((10.0, 10)));
        assert_eq!(resolve_rate(Some(QueryRate(0.5)), None), Some((0.5, 1)));
        assert_eq!(resolve_rate(Some(QueryRate(2.5)), Some(7)), Some((2.5, 7)));
        assert!(validate_rate("x", Some(QueryRate(-1.0)), None).is_err());
        assert!(validate_rate("x", Some(QueryRate(f64::NAN)), None).is_err());
        assert!(validate_rate("x", Some(QueryRate(1.0)), Some(0)).is_err());
        assert!(validate_rate("x", Some(QueryRate(1.0)), Some(1)).is_ok());
    }

    #[tokio::test]
    async fn active_limit_waits_for_a_free_slot_or_gives_up_at_the_deadline() {
        let limit = ActiveLimit::new(1);
        let first = limit.try_acquire().expect("free");
        assert!(limit.try_acquire().is_none());
        assert!(limit
            .acquire(Some(Instant::now() + Duration::from_millis(50)))
            .await
            .is_none());
        let waiter = {
            let limit = Arc::clone(&limit);
            tokio::spawn(async move { limit.acquire(None).await.is_some() })
        };
        drop(first);
        assert!(waiter.await.unwrap());
        assert_eq!(limit.active(), 0, "the waiter's permit was dropped too");
    }

    fn q(sql: &str) -> Vec<u8> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        frame.extend_from_slice(&body);
        frame
    }

    fn class(name: &str, hcl: &str) -> TrafficClassConfig {
        hcl::from_str(&format!("name = \"{name}\"\nmax_active_queries = 1\n{hcl}")).unwrap()
    }

    fn unit<'a>(user: &'a str, db: &'a str, app: Option<&'a str>, frame: &'a [u8]) -> Unit<'a> {
        Unit {
            user,
            database: db,
            application_name: app,
            frame,
        }
    }

    fn class_name(traffic: &Traffic, unit: &Unit<'_>) -> Option<String> {
        traffic.class_for(unit).map(|l| match &l.scope {
            Scope::Class { name } => name.clone(),
            Scope::User { .. } => unreachable!(),
        })
    }

    #[test]
    fn classes_match_by_filters_first_match_wins() {
        let traffic = Traffic::new(&[
            class("reporting", "users = [\"reporting\"]"),
            class("dashboards", "application_names = [\"metabase\"]"),
            class("writes", "statements = \"write\"\ndatabases = [\"app\"]"),
            class("everything", ""),
        ]);
        let select = q("SELECT 1");
        let insert = q("INSERT INTO t VALUES (1)");
        assert_eq!(
            class_name(
                &traffic,
                &unit("reporting", "app", Some("metabase"), &insert)
            )
            .as_deref(),
            Some("reporting")
        );
        assert_eq!(
            class_name(&traffic, &unit("web", "app", Some("metabase"), &select)).as_deref(),
            Some("dashboards")
        );
        assert_eq!(
            class_name(&traffic, &unit("web", "app", None, &insert)).as_deref(),
            Some("writes")
        );
        assert_eq!(
            class_name(&traffic, &unit("web", "other", None, &insert)).as_deref(),
            Some("everything")
        );
        assert_eq!(
            class_name(&traffic, &unit("web", "app", None, &select)).as_deref(),
            Some("everything")
        );
    }

    #[test]
    fn class_hint_in_a_comment_wins_over_filters() {
        let traffic = Traffic::new(&[
            class("reporting", "users = [\"nobody\"]"),
            class("everything", ""),
        ]);
        let hinted = q("/* pg_gateway:class=reporting */ SELECT 1");
        assert_eq!(
            class_name(&traffic, &unit("web", "app", None, &hinted)).as_deref(),
            Some("reporting")
        );
        let line = q("SELECT 1 -- pg_gateway:class=reporting");
        assert_eq!(
            class_name(&traffic, &unit("web", "app", None, &line)).as_deref(),
            Some("reporting")
        );
        // Unknown class name or the text outside a comment: filters decide.
        let unknown = q("/* pg_gateway:class=missing */ SELECT 1");
        assert_eq!(
            class_name(&traffic, &unit("web", "app", None, &unknown)).as_deref(),
            Some("everything")
        );
        let literal = q("SELECT 'pg_gateway:class=reporting'");
        assert_eq!(
            class_name(&traffic, &unit("web", "app", None, &literal)).as_deref(),
            Some("everything")
        );
        assert!(Traffic::new(&[])
            .class_for(&unit("web", "app", None, &hinted))
            .is_none());
    }

    #[test]
    fn units_start_with_a_query_or_the_first_message_of_a_batch() {
        assert!(starts_unit(b"Q", false));
        assert!(starts_unit(b"Q", true));
        assert!(starts_unit(b"F", false));
        for tag in [b'P', b'B', b'D', b'E', b'C', b'H'] {
            assert!(starts_unit(&[tag], false), "{}", tag as char);
            assert!(
                !starts_unit(&[tag], true),
                "inside a batch: {}",
                tag as char
            );
        }
        assert!(!starts_unit(b"S", false));
        assert!(!starts_unit(b"X", false));
        assert!(!starts_unit(b"d", false), "COPY data");
    }

    #[tokio::test]
    async fn admit_enforces_user_and_class_limits_and_counts() {
        let traffic =
            Traffic::new(&[hcl::from_str("name = \"one\"\nmax_active_queries = 1").unwrap()]);
        let mut a = traffic.client("u", "db", Some((1000.0, 1000)), None);
        let mut b = traffic.client("u", "db", Some((1000.0, 1000)), None);
        let frame = q("SELECT 1");
        let soon = || Some(Instant::now() + Duration::from_millis(50));
        traffic
            .admit(&mut a, &unit("u", "db", None, &frame), soon())
            .await
            .unwrap();
        // a holds the class's only slot: b waits, then is rejected.
        let error = traffic
            .admit(&mut b, &unit("u", "db", None, &frame), soon())
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "too many active queries for traffic class \"one\" (max 1)"
        );
        // A second unit of a still-busy client doesn't need another slot.
        traffic
            .admit(&mut a, &unit("u", "db", None, &frame), soon())
            .await
            .unwrap();
        a.idle();
        traffic
            .admit(&mut b, &unit("u", "db", None, &frame), soon())
            .await
            .unwrap();

        let rows = traffic.rows();
        let class = rows.iter().find(|r| r.scope == "class").unwrap();
        assert_eq!((class.admitted, class.rejected, class.active), (3, 1, 1));
        let user = rows.iter().find(|r| r.scope == "user").unwrap();
        // b's rejected attempt passed the user limiter but isn't counted as admitted.
        assert_eq!(
            (user.name.as_str(), user.database.as_deref(), user.admitted),
            ("u", Some("db"), 3)
        );
    }

    #[tokio::test]
    async fn admit_rejects_rate_beyond_the_deadline() {
        let traffic = Traffic::new(&[]);
        let mut client = traffic.client("u", "db", Some((0.5, 1)), None);
        let frame = q("SELECT 1");
        let deadline = || Some(Instant::now() + Duration::from_secs(1));
        traffic
            .admit(&mut client, &unit("u", "db", None, &frame), deadline())
            .await
            .unwrap();
        let error = traffic
            .admit(&mut client, &unit("u", "db", None, &frame), deadline())
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "rate limit exceeded for user \"u\" on database \"db\" (0.5 queries/s)"
        );
    }

    #[tokio::test]
    async fn shadow_mode_counts_but_never_limits() {
        let traffic = Traffic::new(&[hcl::from_str(
            "name = \"watch\"\nquery_rate_limit = 0.5\nmax_active_queries = 1\nmode = \"shadow\"",
        )
        .unwrap()]);
        let mut a = traffic.client("u", "db", None, None);
        let mut b = traffic.client("u", "db", None, None);
        let frame = q("SELECT 1");
        for _ in 0..3 {
            traffic
                .admit(&mut a, &unit("u", "db", None, &frame), None)
                .await
                .unwrap();
            traffic
                .admit(&mut b, &unit("u", "db", None, &frame), None)
                .await
                .unwrap();
        }
        let row = &traffic.rows()[0];
        assert_eq!(row.rejected, 0);
        assert_eq!(row.admitted, 6);
        assert_eq!(
            row.shadowed, 5,
            "every token after the first would have been limited"
        );
        assert!(
            a.held.is_none() && b.held.is_none(),
            "shadow holds no slots"
        );
    }

    #[test]
    fn class_config_validation() {
        let parse = |hcl: &str| hcl::from_str::<TrafficClassConfig>(hcl);
        assert!(parse("name = \"a\"\nmax_active_queries = 1")
            .unwrap()
            .validate()
            .is_ok());
        assert!(
            parse("name = \"a\"").unwrap().validate().is_err(),
            "no limit"
        );
        assert!(
            parse("name = \"a b\"\nmax_active_queries = 1")
                .unwrap()
                .validate()
                .is_err(),
            "bad name"
        );
        assert!(parse("name = \"a\"\nmax_active_queries = 0")
            .unwrap()
            .validate()
            .is_err());
        assert!(parse("name = \"a\"\nquery_rate_limit = -1")
            .unwrap()
            .validate()
            .is_err());
        assert!(
            parse("name = \"a\"\nquery_rate_limit = 1\nquery_rate_burst = 0")
                .unwrap()
                .validate()
                .is_err()
        );
        assert!(parse("name = \"a\"\nmax_active_queries = 1\nstatements = \"ddl\"").is_err());
        assert!(parse("name = \"a\"\nmax_active_queries = 1\nmode = \"warn\"").is_err());
        assert!(
            parse("name = \"a\"\nmax_active_queries = 1\nusers = \"x\"").is_err(),
            "list expected"
        );
        assert!(parse("name = \"a\"\nmax_active_queries = 1\ntypo = 1").is_err());
    }

    #[test]
    fn rejection_reply_is_a_non_fatal_error_then_ready() {
        let reply = rejection_reply("nope");
        assert_eq!(reply[0], b'E');
        let text = String::from_utf8_lossy(&reply);
        assert!(text.contains("SERROR") && text.contains("C53400") && text.contains("Mnope"));
        assert_eq!(&reply[reply.len() - 6..], &[b'Z', 0, 0, 0, 5, b'I']);
    }
}
