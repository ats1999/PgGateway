//! Replica health and failover. Fixed behaviour, no settings:
//!
//! - **Health checks.** One background probe connection per replica (logged in as the
//!   database's first userlist user) runs [`HEALTH_CHECK_QUERY`] every
//!   [`HEALTH_CHECK_INTERVAL`]; connect + login + query must finish within
//!   [`HEALTH_CHECK_TIMEOUT`]. One failed check marks the replica **down**: read routing skips
//!   it and its idle pooled connections are closed. The next passing check marks it **up**.
//!   Only the probe decides health: a failed connect for one client's read (which may be
//!   specific to that user) just moves that read to the next instance.
//! - **Dead pooled connections.** An idle connection the server has closed, or that received
//!   anything while idle (a terminated backend sends a FATAL first), is discarded instead of
//!   being handed out ([`is_dead`]); maintenance sweeps them too.
//! - **In-flight failover.** A routed read (single simple-protocol query) whose replica
//!   connection dies before the client got any reply is retried on another replica, then the
//!   primary ([`is_retryable_failure`]).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio::net::TcpStream;

use crate::connection::ServerConnection;

pub const HEALTH_CHECK_INTERVAL: Duration = Duration::from_secs(1);
pub const HEALTH_CHECK_TIMEOUT: Duration = Duration::from_secs(2);
pub const HEALTH_CHECK_QUERY: &str = "SELECT 1";

/// Live health of one replica, shared by the probe, the router and the admin console.
#[derive(Debug)]
pub struct ReplicaHealth {
    healthy: AtomicBool,
    checks: AtomicU64,
    failures: AtomicU64,
    read_retries: AtomicU64,
    detail: Mutex<HealthDetail>,
}

#[derive(Debug)]
struct HealthDetail {
    last_error: Option<String>,
    since: Instant,
}

/// Point-in-time view for the admin console.
#[derive(Debug, Clone, PartialEq)]
pub struct HealthSnapshot {
    pub healthy: bool,
    pub checks: u64,
    pub failures: u64,
    pub read_retries: u64,
    pub last_error: Option<String>,
    /// Seconds in the current state (up or down).
    pub state_seconds: f64,
}

impl Default for ReplicaHealth {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplicaHealth {
    /// Starts up: routable until a check or a routed read says otherwise.
    pub fn new() -> Self {
        Self {
            healthy: AtomicBool::new(true),
            checks: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            read_retries: AtomicU64::new(0),
            detail: Mutex::new(HealthDetail {
                last_error: None,
                since: Instant::now(),
            }),
        }
    }

    pub fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Acquire)
    }

    /// A health check passed. Returns `true` if the replica was down and is now up.
    pub fn check_passed(&self) -> bool {
        self.checks.fetch_add(1, Ordering::Relaxed);
        self.set(true, None)
    }

    /// A health check failed. Returns `true` if the replica was up and is now down.
    pub fn check_failed(&self, error: &str) -> bool {
        self.checks.fetch_add(1, Ordering::Relaxed);
        self.failures.fetch_add(1, Ordering::Relaxed);
        self.set(false, Some(error))
    }

    /// Mark down outside a health check (operator/tests); up again at the next passing check.
    /// Returns `true` if it was up.
    pub fn mark_down(&self, error: &str) -> bool {
        self.failures.fetch_add(1, Ordering::Relaxed);
        self.set(false, Some(error))
    }

    /// A routed read on this replica lost its connection and was retried elsewhere.
    pub fn note_read_retry(&self) {
        self.read_retries.fetch_add(1, Ordering::Relaxed);
    }

    fn set(&self, healthy: bool, error: Option<&str>) -> bool {
        let mut detail = self.detail.lock().unwrap();
        if let Some(error) = error {
            detail.last_error = Some(error.to_string());
        }
        let changed = self.healthy.swap(healthy, Ordering::AcqRel) != healthy;
        if changed {
            detail.since = Instant::now();
        }
        changed
    }

    pub fn snapshot(&self) -> HealthSnapshot {
        let detail = self.detail.lock().unwrap();
        HealthSnapshot {
            healthy: self.is_healthy(),
            checks: self.checks.load(Ordering::Relaxed),
            failures: self.failures.load(Ordering::Relaxed),
            read_retries: self.read_retries.load(Ordering::Relaxed),
            last_error: detail.last_error.clone(),
            state_seconds: detail.since.elapsed().as_secs_f64(),
        }
    }
}

/// How the probe logs in to one replica.
#[derive(Debug, Clone)]
pub struct ProbeTarget {
    pub upstream: String,
    pub user: String,
    pub database: String,
    pub password: Option<String>,
}

/// One health check, reusing `conn` when it is still open; on failure `conn` is cleared so the
/// next check reconnects.
pub async fn probe(
    target: &ProbeTarget,
    conn: &mut Option<ServerConnection>,
) -> anyhow::Result<()> {
    let result = tokio::time::timeout(HEALTH_CHECK_TIMEOUT, async {
        if conn.is_none() {
            let (server, _) = ServerConnection::connect_and_authenticate(
                &target.upstream,
                &target.user,
                &target.database,
                target.password.as_deref(),
                Some(HEALTH_CHECK_TIMEOUT),
                None,
            )
            .await?;
            *conn = Some(server);
        }
        conn.as_mut()
            .expect("connected above")
            .check(HEALTH_CHECK_QUERY, HEALTH_CHECK_TIMEOUT)
            .await
    })
    .await;
    let result = match result {
        Ok(result) => result,
        Err(_) => Err(anyhow::anyhow!(
            "health check timed out after {}s",
            HEALTH_CHECK_TIMEOUT.as_secs()
        )),
    };
    if result.is_err() {
        *conn = None;
    }
    result
}

/// An idle pooled connection is dead if the server closed it or sent anything while it was
/// idle (Postgres sends a FATAL before closing a terminated backend). Never blocks; consumes
/// at most one byte, which only matters for a connection that is discarded anyway.
pub fn is_dead(stream: &TcpStream) -> bool {
    let mut byte = [0u8; 1];
    match stream.try_read(&mut byte) {
        Err(error) => error.kind() != std::io::ErrorKind::WouldBlock,
        Ok(_) => true,
    }
}

/// The first server message of a routed read says the connection is going away for
/// operational reasons (SQLSTATE class 57P: admin shutdown, crash shutdown, cannot connect
/// now, database dropped), so the read can safely run elsewhere: nothing reached the client.
pub fn is_retryable_failure(frame: &[u8]) -> bool {
    if frame.first() != Some(&b'E') || frame.len() < 5 {
        return false;
    }
    let mut fatal = false;
    let mut class_57p = false;
    for field in frame[5..].split(|b| *b == 0) {
        match field.split_first() {
            Some((b'V', value)) | Some((b'S', value)) => {
                fatal |= value == b"FATAL" || value == b"PANIC";
            }
            Some((b'C', code)) => class_57p = code.starts_with(b"57P"),
            _ => {}
        }
    }
    fatal && class_57p
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    fn error_frame(severity: &str, code: &str) -> Vec<u8> {
        let mut body = Vec::new();
        for (tag, value) in [
            (b'S', severity),
            (b'V', severity),
            (b'C', code),
            (b'M', "x"),
        ] {
            body.push(tag);
            body.extend_from_slice(value.as_bytes());
            body.push(0);
        }
        body.push(0);
        let mut frame = vec![b'E'];
        frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        frame.extend_from_slice(&body);
        frame
    }

    #[test]
    fn health_state_transitions_and_counters() {
        let health = ReplicaHealth::new();
        assert!(health.is_healthy(), "routable until proven otherwise");
        assert!(!health.check_passed(), "already up: no change");
        assert!(health.check_failed("connection refused"), "up -> down");
        assert!(!health.check_failed("connection refused"), "still down");
        assert!(!health.is_healthy());
        assert!(health.check_passed(), "down -> up");
        assert!(health.mark_down("login failed"), "passive: up -> down");
        health.note_read_retry();
        let snapshot = health.snapshot();
        assert!(!snapshot.healthy);
        assert_eq!(snapshot.checks, 4);
        assert_eq!(snapshot.failures, 3);
        assert_eq!(snapshot.read_retries, 1);
        assert_eq!(snapshot.last_error.as_deref(), Some("login failed"));
        // The last error is kept after recovery, for diagnosis.
        health.check_passed();
        assert_eq!(
            health.snapshot().last_error.as_deref(),
            Some("login failed")
        );
    }

    #[test]
    fn only_operational_fatals_are_retryable() {
        assert!(
            is_retryable_failure(&error_frame("FATAL", "57P01")),
            "admin shutdown / terminate"
        );
        assert!(
            is_retryable_failure(&error_frame("FATAL", "57P02")),
            "crash shutdown"
        );
        assert!(
            is_retryable_failure(&error_frame("FATAL", "57P03")),
            "cannot connect now"
        );
        assert!(
            !is_retryable_failure(&error_frame("ERROR", "57P01")),
            "not fatal"
        );
        assert!(
            !is_retryable_failure(&error_frame("FATAL", "28P01")),
            "auth failure"
        );
        assert!(
            !is_retryable_failure(&error_frame("ERROR", "42P01")),
            "query error"
        );
        assert!(!is_retryable_failure(b"Z\0\0\0\x05I"));
        assert!(!is_retryable_failure(b""));
    }

    async fn pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        (client, server)
    }

    async fn eventually(condition: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !condition() {
            assert!(Instant::now() < deadline, "condition not reached in time");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn quiet_open_connection_is_alive() {
        let (client, _server) = pair().await;
        assert!(!is_dead(&client));
    }

    #[tokio::test]
    async fn closed_or_chatty_idle_connection_is_dead() {
        let (closed, server) = pair().await;
        drop(server);
        eventually(|| is_dead(&closed)).await;

        let (chatty, mut server) = pair().await;
        server
            .write_all(&error_frame("FATAL", "57P01"))
            .await
            .unwrap();
        eventually(|| is_dead(&chatty)).await;
    }

    #[tokio::test]
    async fn probe_fails_fast_on_a_closed_port_and_clears_the_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        drop(listener);
        let target = ProbeTarget {
            upstream: addr,
            user: "u".into(),
            database: "db".into(),
            password: None,
        };
        let mut conn = None;
        assert!(probe(&target, &mut conn).await.is_err());
        assert!(conn.is_none());
    }
}
