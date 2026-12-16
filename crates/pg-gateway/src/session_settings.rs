//! SET tracking for transaction and statement mode, where a client's statements run on
//! whichever server connection is free.
//!
//! The gateway remembers each client's session settings from the `SET` statements it sends,
//! and each pooled server connection remembers the settings applied on it. At checkout the
//! pool prefers an idle connection whose settings match the client's exactly; otherwise the
//! difference is applied (`RESET …; SET …`) before the client's statement runs. A client's
//! settings follow it to every server connection and never leak to another client.
//!
//! Tracked (a single statement sent with the simple protocol, outside a transaction block,
//! that succeeds): `SET [SESSION] name {= | TO} value`, `SET name TO DEFAULT`, `RESET name`,
//! `RESET ALL`, `DISCARD ALL`, and the special forms `SET TIME ZONE`, `SET NAMES`,
//! `SET SCHEMA`. `SET LOCAL` only lasts until the end of the transaction and is ignored.
//!
//! Anything else that changes session state can't be followed: `SET` inside a transaction
//! block, in a multi-statement query, or through the extended protocol, `SET ROLE` / `SET
//! SESSION AUTHORIZATION`, `set_config()`, other `RESET`/`DISCARD` forms. The connection is
//! then marked *unknown* and gets `DISCARD ALL` before anyone else uses it.

use std::collections::BTreeMap;

use crate::read_routing::{cstring, parse_message, tokenize, Token};

/// Session settings: lowercased parameter name → value as the client wrote it.
pub type Settings = BTreeMap<String, String>;

/// What one statement does to the client's tracked settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettingChange {
    Set(String, String),
    Reset(String),
    ResetAll,
}

impl SettingChange {
    pub fn apply(&self, settings: &mut Settings) {
        match self {
            SettingChange::Set(name, value) => {
                settings.insert(name.clone(), value.clone());
            }
            SettingChange::Reset(name) => {
                settings.remove(name);
            }
            SettingChange::ResetAll => settings.clear(),
        }
    }
}

/// How a client message affects session state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateEffect {
    /// No session state change the gateway cares about.
    None,
    /// A tracked change (still subject to: outside a transaction, and successful).
    Tracked(SettingChange),
    /// Changes session state in a way the gateway can't follow: the connection's settings
    /// become unknown.
    Untracked,
}

/// Effect of one complete frontend message.
pub fn classify_frame(frame: &[u8]) -> StateEffect {
    match frame.first() {
        Some(b'Q') => match cstring(frame, 5) {
            Some((sql, _)) => classify_sql(sql),
            None => StateEffect::None,
        },
        // Extended protocol: never tracked; any state change makes the connection unknown.
        Some(b'P') => match parse_message(frame) {
            Some((_, sql)) => match classify_sql(sql) {
                StateEffect::None => StateEffect::None,
                _ => StateEffect::Untracked,
            },
            None => StateEffect::None,
        },
        _ => StateEffect::None,
    }
}

/// Words that start a statement changing session state.
const STATE_STARTERS: &[&str] = &["set", "reset", "discard"];

/// Effect of one simple-protocol query string.
pub fn classify_sql(sql: &str) -> StateEffect {
    let Some(tokens) = tokenize(sql) else {
        // Can't lex it; if it might change state, assume it did.
        return if sql.to_ascii_lowercase().contains("set") {
            StateEffect::Untracked
        } else {
            StateEffect::None
        };
    };
    let words = &tokens.tokens;
    let statements: Vec<&[Token]> = words
        .split(|t| *t == Token::Semicolon)
        .filter(|s| !s.is_empty())
        .collect();
    let starts_with_state_change = |statement: &[Token]| matches!(statement.first(), Some(Token::Word(w)) if STATE_STARTERS.contains(&w.as_str()));
    let calls_set_config = words.windows(2).any(|pair| {
        matches!(pair, [name, Token::OpenParen] if name.function_name() == Some("set_config"))
    });

    let changing: Vec<&&[Token]> = statements
        .iter()
        .filter(|s| starts_with_state_change(s))
        .collect();
    if changing.is_empty() {
        return if calls_set_config {
            StateEffect::Untracked
        } else {
            StateEffect::None
        };
    }
    if statements.len() != 1 || calls_set_config {
        return StateEffect::Untracked;
    }
    match parse_change(sql) {
        Some(Some(change)) => StateEffect::Tracked(change),
        // `SET LOCAL`: ends with the transaction.
        Some(None) => StateEffect::None,
        None => StateEffect::Untracked,
    }
}

/// Parse a single SET/RESET/DISCARD statement. `Some(None)` for statements with no lasting
/// effect (`SET LOCAL`), `None` for forms that aren't tracked.
fn parse_change(sql: &str) -> Option<Option<SettingChange>> {
    let mut lexer = Lexer::new(sql);
    let verb = lexer.word()?;
    match verb.as_str() {
        "discard" => {
            let what = lexer.word()?;
            (what == "all" && lexer.at_end()).then_some(Some(SettingChange::ResetAll))
        }
        "reset" => {
            let name = lexer.name()?;
            if !lexer.at_end() {
                return None;
            }
            match name.as_str() {
                "all" => Some(Some(SettingChange::ResetAll)),
                // Not plain parameters: RESET ROLE / SESSION AUTHORIZATION change identity.
                "role" | "session" => None,
                _ => Some(Some(SettingChange::Reset(name))),
            }
        }
        "set" => {
            let mut name = lexer.name()?;
            if name == "local" {
                return Some(None);
            }
            if name == "session" {
                name = lexer.name()?;
                if name == "authorization" {
                    return None;
                }
            }
            match name.as_str() {
                "role" | "transaction" | "constraints" => return None,
                // SET TIME ZONE value
                "time" => {
                    if lexer.word()? != "zone" {
                        return None;
                    }
                    return value_change("timezone", lexer.rest()?);
                }
                "names" => return value_change("client_encoding", lexer.rest()?),
                "schema" => return value_change("search_path", lexer.rest()?),
                _ => {}
            }
            if !(lexer.symbol('=') || lexer.word().as_deref() == Some("to")) {
                return None;
            }
            value_change(&name, lexer.rest()?)
        }
        _ => None,
    }
}

fn value_change(name: &str, value: String) -> Option<Option<SettingChange>> {
    if value.eq_ignore_ascii_case("default") {
        Some(Some(SettingChange::Reset(name.to_string())))
    } else {
        Some(Some(SettingChange::Set(name.to_string(), value)))
    }
}

/// Minimal cursor over one statement: words, a dotted/quoted parameter name, and the raw rest.
struct Lexer<'a> {
    sql: &'a str,
    at: usize,
}

impl<'a> Lexer<'a> {
    fn new(sql: &'a str) -> Self {
        Self { sql, at: 0 }
    }

    fn skip_space(&mut self) {
        let bytes = self.sql.as_bytes();
        loop {
            while self.at < bytes.len() && bytes[self.at].is_ascii_whitespace() {
                self.at += 1;
            }
            if self.sql[self.at..].starts_with("--") {
                self.at = self.sql[self.at..]
                    .find('\n')
                    .map_or(bytes.len(), |n| self.at + n);
            } else if self.sql[self.at..].starts_with("/*") {
                match self.sql[self.at..].find("*/") {
                    Some(n) => self.at += n + 2,
                    None => self.at = bytes.len(),
                }
            } else {
                return;
            }
        }
    }

    fn word(&mut self) -> Option<String> {
        self.skip_space();
        let rest = &self.sql[self.at..];
        let len = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len());
        if len == 0 {
            return None;
        }
        self.at += len;
        Some(rest[..len].to_ascii_lowercase())
    }

    /// A parameter name: words joined by dots, or a double-quoted identifier.
    fn name(&mut self) -> Option<String> {
        self.skip_space();
        if self.sql[self.at..].starts_with('"') {
            let end = self.sql[self.at + 1..].find('"')?;
            let name = self.sql[self.at + 1..self.at + 1 + end].to_string();
            self.at += end + 2;
            return Some(name);
        }
        let mut name = self.word()?;
        while self.sql[self.at..].starts_with('.') {
            self.at += 1;
            name.push('.');
            name.push_str(&self.word()?);
        }
        Some(name)
    }

    fn symbol(&mut self, symbol: char) -> bool {
        self.skip_space();
        if self.sql[self.at..].starts_with(symbol) {
            self.at += symbol.len_utf8();
            true
        } else {
            false
        }
    }

    /// The rest of the statement without trailing semicolons or whitespace (non-empty).
    fn rest(&mut self) -> Option<String> {
        self.skip_space();
        let value = self.sql[self.at..]
            .trim_end()
            .trim_end_matches(';')
            .trim_end();
        self.at = self.sql.len();
        (!value.is_empty()).then(|| value.to_string())
    }

    fn at_end(&mut self) -> bool {
        self.skip_space();
        self.sql[self.at..]
            .trim_start_matches(|c: char| c == ';' || c.is_whitespace())
            .is_empty()
    }
}

/// Per-client tracking state, fed by the relay.
///
/// The connection the client holds always carries exactly the client's settings (they're
/// applied at checkout), so a successful tracked change is applied to both.
#[derive(Debug, Default)]
pub struct SettingsTracker {
    /// Tracking is on (transaction/statement mode).
    pub enabled: bool,
    /// The client's settings.
    pub client: Settings,
    /// A tracked change sent but not yet confirmed by `ReadyForQuery`.
    pending: Option<SettingChange>,
}

impl SettingsTracker {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            ..Self::default()
        }
    }

    /// A new leg on a (possibly different) server connection starts.
    pub fn begin_leg(&mut self) {
        self.pending = None;
    }

    /// The client sent `frame` to the server connection. `in_transaction`: the connection is
    /// inside a transaction block.
    pub fn on_client_message(
        &mut self,
        frame: &[u8],
        in_transaction: bool,
        conn_unknown: &mut bool,
    ) {
        if !self.enabled {
            return;
        }
        let effect = classify_frame(frame);
        if self.pending.is_some() {
            // Anything pipelined behind a pending change makes the outcome ambiguous (an
            // error could belong to either message).
            self.pending = None;
            *conn_unknown = true;
            return;
        }
        match effect {
            StateEffect::None => {}
            StateEffect::Tracked(change) if !in_transaction => self.pending = Some(change),
            // A SET inside a transaction block lasts only if the block commits: not followed.
            StateEffect::Tracked(_) | StateEffect::Untracked => *conn_unknown = true,
        }
    }

    /// The server sent an `ErrorResponse`: a pending change failed and changed nothing.
    pub fn on_server_error(&mut self) {
        self.pending = None;
    }

    /// The server sent `ReadyForQuery`; `idle`: not inside a transaction block.
    pub fn on_ready(&mut self, idle: bool, conn_settings: &mut Settings, conn_unknown: &mut bool) {
        if let Some(change) = self.pending.take() {
            if idle {
                change.apply(&mut self.client);
                change.apply(conn_settings);
            } else {
                *conn_unknown = true;
            }
        }
    }
}

/// One simple query that turns a connection carrying `from` into one carrying `to`, or `None`
/// if they already match.
pub fn transition_sql(from: &Settings, to: &Settings) -> Option<String> {
    if from == to {
        return None;
    }
    let mut statements = Vec::new();
    if to.is_empty() {
        statements.push("RESET ALL".to_string());
    } else {
        for name in from.keys().filter(|name| !to.contains_key(*name)) {
            statements.push(format!("RESET {}", quote_name(name)));
        }
        for (name, value) in to {
            if from.get(name) != Some(value) {
                statements.push(format!("SET {} = {value}", quote_name(name)));
            }
        }
    }
    Some(statements.join("; "))
}

/// Parameter names are stored lowercased; quote anything that isn't a plain (dotted) word.
fn quote_name(name: &str) -> String {
    let plain = name.split('.').all(|part| {
        !part.is_empty()
            && part
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    });
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(name: &str, value: &str) -> StateEffect {
        StateEffect::Tracked(SettingChange::Set(name.into(), value.into()))
    }

    fn reset(name: &str) -> StateEffect {
        StateEffect::Tracked(SettingChange::Reset(name.into()))
    }

    #[test]
    fn tracked_set_forms() {
        assert_eq!(
            classify_sql("SET application_name = 'web'"),
            set("application_name", "'web'")
        );
        assert_eq!(
            classify_sql("set Application_Name to 'web';"),
            set("application_name", "'web'")
        );
        assert_eq!(
            classify_sql("SET SESSION statement_timeout = 5000"),
            set("statement_timeout", "5000")
        );
        assert_eq!(
            classify_sql("SET search_path TO app, public"),
            set("search_path", "app, public")
        );
        assert_eq!(
            classify_sql("  /* c */ SET work_mem='64MB'  ;  "),
            set("work_mem", "'64MB'")
        );
        assert_eq!(classify_sql("SET myext.flag = on"), set("myext.flag", "on"));
        assert_eq!(
            classify_sql("SET \"MyExt.Flag\" = on"),
            set("MyExt.Flag", "on")
        );
        assert_eq!(
            classify_sql("SET TIME ZONE 'UTC'"),
            set("timezone", "'UTC'")
        );
        assert_eq!(
            classify_sql("SET NAMES 'UTF8'"),
            set("client_encoding", "'UTF8'")
        );
        assert_eq!(
            classify_sql("SET SCHEMA 'app'"),
            set("search_path", "'app'")
        );
    }

    #[test]
    fn tracked_resets() {
        assert_eq!(classify_sql("SET work_mem TO DEFAULT"), reset("work_mem"));
        assert_eq!(classify_sql("SET work_mem = default"), reset("work_mem"));
        assert_eq!(classify_sql("RESET work_mem"), reset("work_mem"));
        assert_eq!(classify_sql("SET TIME ZONE DEFAULT"), reset("timezone"));
        assert_eq!(
            classify_sql("RESET ALL"),
            StateEffect::Tracked(SettingChange::ResetAll)
        );
        assert_eq!(
            classify_sql("DISCARD ALL;"),
            StateEffect::Tracked(SettingChange::ResetAll)
        );
    }

    #[test]
    fn transaction_scoped_or_unrelated_statements_change_nothing() {
        for sql in [
            "SET LOCAL work_mem = '1GB'",
            "SELECT 1",
            "UPDATE t SET a = 1",
            "WITH x AS (UPDATE t SET a = 1 RETURNING a) SELECT * FROM x",
            "INSERT INTO settings (set) VALUES (1)",
            "SELECT 'SET a = 1'",
            "BEGIN",
            "",
        ] {
            assert_eq!(classify_sql(sql), StateEffect::None, "{sql}");
        }
    }

    #[test]
    fn untrackable_state_changes() {
        for sql in [
            "SET ROLE admin",
            "SET SESSION AUTHORIZATION admin",
            "RESET ROLE",
            "RESET SESSION AUTHORIZATION",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET CONSTRAINTS ALL DEFERRED",
            "DISCARD PLANS",
            "DISCARD TEMP",
            "SET a = 1; SET b = 2",
            "SELECT 1; SET a = 1",
            "SET a = 1; SELECT 1",
            "SELECT set_config('a.b', '1', false)",
            "SELECT \"set_config\"('a.b', '1', false)",
            "SELECT pg_catalog.\"set_config\"('a.b', '1', false)",
            "SET a",
            "SET 'unterminated",
        ] {
            assert_eq!(classify_sql(sql), StateEffect::Untracked, "{sql}");
        }
    }

    fn frame(tag: u8, parts: &[&[u8]]) -> Vec<u8> {
        let body: Vec<u8> = parts.concat();
        let mut out = vec![tag];
        out.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        out.extend_from_slice(&body);
        out
    }

    #[test]
    fn frames() {
        let q = frame(b'Q', &[b"SET work_mem = '8MB'\0"]);
        assert_eq!(classify_frame(&q), set("work_mem", "'8MB'"));
        // Extended protocol: never tracked.
        let p = frame(b'P', &[b"s0\0", b"SET work_mem = '8MB'\0", &[0, 0]]);
        assert_eq!(classify_frame(&p), StateEffect::Untracked);
        let p = frame(b'P', &[b"\0", b"SELECT $1\0", &[0, 0]]);
        assert_eq!(classify_frame(&p), StateEffect::None);
        assert_eq!(classify_frame(&frame(b'S', &[])), StateEffect::None);
    }

    fn settings(pairs: &[(&str, &str)]) -> Settings {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn changes_apply_to_settings() {
        let mut s = Settings::new();
        SettingChange::Set("a".into(), "1".into()).apply(&mut s);
        SettingChange::Set("b".into(), "2".into()).apply(&mut s);
        SettingChange::Set("a".into(), "3".into()).apply(&mut s);
        assert_eq!(s, settings(&[("a", "3"), ("b", "2")]));
        SettingChange::Reset("a".into()).apply(&mut s);
        assert_eq!(s, settings(&[("b", "2")]));
        SettingChange::ResetAll.apply(&mut s);
        assert!(s.is_empty());
    }

    fn q(sql: &str) -> Vec<u8> {
        frame(b'Q', &[sql.as_bytes(), b"\0"])
    }

    #[test]
    fn tracker_applies_confirmed_changes_to_client_and_connection() {
        let mut tracker = SettingsTracker::new(true);
        let (mut conn, mut unknown) = (Settings::new(), false);
        tracker.on_client_message(&q("SET work_mem = '8MB'"), false, &mut unknown);
        assert!(tracker.client.is_empty(), "not before the server confirms");
        tracker.on_ready(true, &mut conn, &mut unknown);
        assert_eq!(tracker.client, settings(&[("work_mem", "'8MB'")]));
        assert_eq!(conn, tracker.client);
        assert!(!unknown);
    }

    #[test]
    fn tracker_ignores_failed_changes() {
        let mut tracker = SettingsTracker::new(true);
        let (mut conn, mut unknown) = (Settings::new(), false);
        tracker.on_client_message(&q("SET work_mem = 'lots'"), false, &mut unknown);
        tracker.on_server_error();
        tracker.on_ready(true, &mut conn, &mut unknown);
        assert!(tracker.client.is_empty() && conn.is_empty() && !unknown);
    }

    #[test]
    fn tracker_marks_untrackable_changes_unknown() {
        for (sql, in_transaction) in [
            ("SET work_mem = '8MB'", true),
            ("SET ROLE admin", false),
            ("SELECT set_config('a.b', '1', false)", false),
        ] {
            let mut tracker = SettingsTracker::new(true);
            let (mut conn, mut unknown) = (Settings::new(), false);
            tracker.on_client_message(&q(sql), in_transaction, &mut unknown);
            tracker.on_ready(true, &mut conn, &mut unknown);
            assert!(unknown, "{sql}");
            assert!(tracker.client.is_empty(), "{sql}");
        }
        // Pipelined behind a pending change: ambiguous.
        let mut tracker = SettingsTracker::new(true);
        let (mut conn, mut unknown) = (Settings::new(), false);
        tracker.on_client_message(&q("SET work_mem = '8MB'"), false, &mut unknown);
        tracker.on_client_message(&q("SELECT 1"), false, &mut unknown);
        tracker.on_ready(true, &mut conn, &mut unknown);
        assert!(unknown && tracker.client.is_empty());
    }

    #[test]
    fn disabled_tracker_does_nothing() {
        let mut tracker = SettingsTracker::new(false);
        let (mut conn, mut unknown) = (Settings::new(), false);
        tracker.on_client_message(&q("SET ROLE admin"), false, &mut unknown);
        tracker.on_client_message(&q("SET work_mem = 1"), false, &mut unknown);
        tracker.on_ready(true, &mut conn, &mut unknown);
        assert!(!unknown && tracker.client.is_empty());
    }

    #[test]
    fn transition_sql_applies_only_the_difference() {
        let none = Settings::new();
        let a = settings(&[("application_name", "'a'"), ("work_mem", "'8MB'")]);
        let b = settings(&[("application_name", "'b'"), ("statement_timeout", "5")]);
        assert_eq!(transition_sql(&a, &a), None);
        assert_eq!(transition_sql(&none, &none), None);
        assert_eq!(transition_sql(&a, &none).as_deref(), Some("RESET ALL"));
        assert_eq!(
            transition_sql(&none, &a).as_deref(),
            Some("SET application_name = 'a'; SET work_mem = '8MB'")
        );
        assert_eq!(
            transition_sql(&a, &b).as_deref(),
            Some("RESET work_mem; SET application_name = 'b'; SET statement_timeout = 5")
        );
        let quoted = settings(&[("MyExt.Flag", "on")]);
        assert_eq!(
            transition_sql(&none, &quoted).as_deref(),
            Some("SET \"MyExt.Flag\" = on")
        );
    }
}
