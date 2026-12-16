//! Read/write split, always on for a database with replicas (which must use transaction or
//! statement mode): decide, from the first message a client sends when it holds no server
//! connection, whether that work may run on a replica.
//!
//! The rule is conservative: only a statement that is certainly read-only goes to a replica.
//! Anything unknown goes to the primary, because a misrouted write fails on a standby while a
//! misrouted read only costs some primary capacity.
//!
//! Replica-bound (all must hold):
//! - one statement, starting with `SELECT`, `WITH`, `VALUES` or `TABLE`;
//! - no `INTO` (`SELECT … INTO` creates a table), no `INSERT`/`UPDATE`/`DELETE`/`MERGE` (also
//!   catches data-modifying CTEs), no row locks (`FOR UPDATE/SHARE/NO KEY UPDATE/KEY SHARE`);
//! - no call to a function with side effects or session state ([`PRIMARY_FUNCTIONS`]), by bare,
//!   schema-qualified or quoted name;
//! - no `pg_gateway:primary` hint in a comment (escape hatch for user-defined functions that
//!   write).
//!
//! Replica choice is fixed: the replica running the fewest queries right now
//! ([`replica_order`]).
//!
//! Extended protocol: a `Parse` is classified by its SQL. A named prepared statement is
//! remembered with the instance it was prepared on, so a later `Bind`/`Describe`/`Close` that
//! starts a new leg goes back there. Anything else goes to the primary.

use std::collections::HashMap;

use crate::config::UpstreamTarget;

/// Where one leg of client work should run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    Primary,
    /// Any replica (the caller picks one, or falls back to the primary).
    Replica,
    /// The instance a named prepared statement was prepared on.
    Pinned(UpstreamTarget),
}

/// Comment hint that forces a statement to the primary.
pub const PRIMARY_HINT: &str = "pg_gateway:primary";

/// Functions that write, take locks, or depend on session state: a `SELECT` calling one
/// goes to the primary. Entries ending in `*` are prefixes.
const PRIMARY_FUNCTIONS: &[&str] = &[
    "nextval",
    "setval",
    "currval",
    "lastval",
    "set_config",
    "txid_current",
    "txid_current_if_assigned",
    "pg_current_xact_id",
    "pg_current_xact_id_if_assigned",
    "pg_notify",
    "pg_advisory_*",
    "pg_try_advisory_*",
    "pg_current_wal_*",
    "pg_switch_wal",
    "pg_create_restore_point",
    "pg_terminate_backend",
    "pg_cancel_backend",
    "pg_reload_conf",
    "pg_rotate_logfile",
    "pg_create_*_replication_slot",
    "pg_drop_replication_slot",
    "pg_logical_emit_message",
    "lo_*",
    "dblink*",
];

/// Statement starters that may run on a replica.
const READ_STARTERS: &[&str] = &["select", "with", "values", "table"];

/// Words that make a statement a write (or a table-creating `SELECT INTO`) wherever they appear.
const WRITE_WORDS: &[&str] = &["insert", "update", "delete", "merge", "into"];

/// Per-client routing state.
#[derive(Debug, Default)]
pub struct ReadRouter {
    /// Named prepared statement → instance it was prepared on.
    prepared: HashMap<String, UpstreamTarget>,
}

impl ReadRouter {
    /// Route a leg that starts with `frame` (a complete frontend message).
    pub fn route(&self, frame: &[u8]) -> Route {
        match frame.first() {
            Some(b'Q') => match cstring(frame, 5) {
                Some((sql, _)) => classify(sql),
                None => Route::Primary,
            },
            Some(b'P') => match parse_message(frame) {
                Some((_, sql)) => classify(sql),
                None => Route::Primary,
            },
            Some(b'B') => match cstring(frame, 5).and_then(|(_, next)| cstring(frame, next)) {
                // Bind: portal name, then statement name.
                Some((statement, _)) => self.pinned(statement),
                None => Route::Primary,
            },
            // Describe or Close of a statement ('S'; portals aren't tracked): where it was
            // prepared. Drivers close statements they drop, often as a leg of its own.
            Some(b'D' | b'C') if frame.get(5) == Some(&b'S') => match cstring(frame, 6) {
                Some((statement, _)) => self.pinned(statement),
                None => Route::Primary,
            },
            _ => Route::Primary,
        }
    }

    fn pinned(&self, statement: &str) -> Route {
        match self.prepared.get(statement) {
            Some(target) => Route::Pinned(*target),
            None => Route::Primary,
        }
    }

    /// Record a frame the client sent to `target` (any frame of any leg), so named prepared
    /// statements can be found again.
    pub fn observe(&mut self, frame: &[u8], target: UpstreamTarget) {
        match frame.first() {
            Some(b'P') => {
                if let Some((name, _)) = parse_message(frame) {
                    if !name.is_empty() {
                        self.prepared.insert(name.to_string(), target);
                    }
                }
            }
            // Close statement.
            Some(b'C') if frame.get(5) == Some(&b'S') => {
                if let Some((name, _)) = cstring(frame, 6) {
                    self.prepared.remove(name);
                }
            }
            _ => {}
        }
    }
}

/// Statement name and SQL of a `Parse` message.
pub(crate) fn parse_message(frame: &[u8]) -> Option<(&str, &str)> {
    let (name, next) = cstring(frame, 5)?;
    let (sql, _) = cstring(frame, next)?;
    Some((name, sql))
}

/// The NUL-terminated UTF-8 string starting at `at`, and the offset just past it.
pub(crate) fn cstring(frame: &[u8], at: usize) -> Option<(&str, usize)> {
    let rest = frame.get(at..)?;
    let end = rest.iter().position(|b| *b == 0)?;
    let text = std::str::from_utf8(&rest[..end]).ok()?;
    Some((text, at + end + 1))
}

/// Replica or primary for one SQL string.
pub fn classify(sql: &str) -> Route {
    let Some(tokens) = tokenize(sql) else {
        return Route::Primary;
    };
    if tokens.hinted_primary {
        return Route::Primary;
    }
    let words = &tokens.tokens;

    // Exactly one statement (trailing semicolons are fine).
    let statement_end = words
        .iter()
        .position(|t| *t == Token::Semicolon)
        .unwrap_or(words.len());
    if words[statement_end..]
        .iter()
        .any(|t| *t != Token::Semicolon)
    {
        return Route::Primary;
    }
    let statement = &words[..statement_end];

    match statement.first() {
        Some(Token::Word(first)) if READ_STARTERS.contains(&first.as_str()) => {}
        _ => return Route::Primary,
    }
    for (i, token) in statement.iter().enumerate() {
        let Token::Word(word) = token else { continue };
        if WRITE_WORDS.contains(&word.as_str()) {
            return Route::Primary;
        }
        // Row locks: FOR UPDATE / FOR SHARE / FOR NO KEY UPDATE / FOR KEY SHARE.
        if word == "for" {
            if let Some(Token::Word(next)) = statement.get(i + 1) {
                if matches!(next.as_str(), "update" | "share" | "no" | "key") {
                    return Route::Primary;
                }
            }
        }
    }
    // Function calls, by bare or quoted name (`"nextval"('s')` calls nextval too).
    for (i, token) in statement.iter().enumerate() {
        if statement.get(i + 1) == Some(&Token::OpenParen)
            && token.function_name().is_some_and(is_primary_function)
        {
            return Route::Primary;
        }
    }
    Route::Replica
}

fn is_primary_function(name: &str) -> bool {
    // Schema-qualified calls (`pg_catalog.nextval`) arrive as separate words; the last part is
    // the one followed by `(`.
    PRIMARY_FUNCTIONS
        .iter()
        .any(|pattern| match pattern.split_once('*') {
            Some((prefix, suffix)) => {
                name.len() >= prefix.len() + suffix.len()
                    && name.starts_with(prefix)
                    && name.ends_with(suffix)
            }
            None => name == *pattern,
        })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Token {
    /// Unquoted identifier or keyword, lowercased.
    Word(String),
    /// Quoted identifier (`"name"`), case kept, `""` unescaped. Never a keyword, but can name
    /// a function.
    QuotedIdent(String),
    OpenParen,
    Semicolon,
    /// Anything else that matters only as "not a word": literals, quoted identifiers,
    /// operators, numbers, parameters.
    Other,
}

impl Token {
    /// The name this token gives a function when followed by `(`.
    pub(crate) fn function_name(&self) -> Option<&str> {
        match self {
            Token::Word(name) | Token::QuotedIdent(name) => Some(name),
            _ => None,
        }
    }
}

pub(crate) struct Tokens {
    pub(crate) tokens: Vec<Token>,
    pub(crate) hinted_primary: bool,
    /// Text of every comment, in order (for hints such as `pg_gateway:class=…`).
    pub(crate) comments: Vec<String>,
}

/// Just enough of PostgreSQL's lexer to find words outside literals and comments. `None` for
/// anything it can't lex with confidence (unterminated quote or comment), which routes to the
/// primary.
pub(crate) fn tokenize(sql: &str) -> Option<Tokens> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut hinted_primary = false;
    let mut comments = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        match c {
            _ if c.is_ascii_whitespace() => i += 1,
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                let end = sql[i..].find('\n').map_or(bytes.len(), |n| i + n);
                hinted_primary |= sql[i..end].contains(PRIMARY_HINT);
                comments.push(sql[i..end].to_string());
                i = end;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                // Block comments nest in PostgreSQL.
                let start = i;
                let mut depth = 0;
                loop {
                    if i + 1 >= bytes.len() {
                        return None;
                    }
                    if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                        depth -= 1;
                        i += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                hinted_primary |= sql[start..i].contains(PRIMARY_HINT);
                comments.push(sql[start..i].to_string());
            }
            b'\'' => {
                // standard_conforming_strings: `''` is the only escape (E'…' is handled with
                // the E word below).
                i = skip_quoted(bytes, i, b'\'', false)?;
                tokens.push(Token::Other);
            }
            b'"' => {
                let start = i;
                i = skip_quoted(bytes, i, b'"', false)?;
                tokens.push(Token::QuotedIdent(
                    sql[start + 1..i - 1].replace("\"\"", "\""),
                ));
            }
            b'$' => {
                // Dollar quote `$tag$…$tag$`, or a parameter `$1`.
                let tag_end = bytes[i + 1..]
                    .iter()
                    .position(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
                    .map(|n| i + 1 + n);
                match tag_end {
                    Some(end)
                        if bytes[end] == b'$'
                            && !bytes[i + 1..end].first().is_some_and(u8::is_ascii_digit) =>
                    {
                        let tag = &sql[i..=end];
                        let body_start = end + 1;
                        let close = sql[body_start..].find(tag)?;
                        i = body_start + close + tag.len();
                    }
                    _ => {
                        i += 1;
                        while i < bytes.len() && bytes[i].is_ascii_digit() {
                            i += 1;
                        }
                    }
                }
                tokens.push(Token::Other);
            }
            b'(' => {
                tokens.push(Token::OpenParen);
                i += 1;
            }
            b';' => {
                tokens.push(Token::Semicolon);
                i += 1;
            }
            _ if c.is_ascii_alphabetic() || c == b'_' || c >= 0x80 => {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric()
                        || matches!(bytes[i], b'_' | b'$')
                        || bytes[i] >= 0x80)
                {
                    i += 1;
                }
                let word = sql[start..i].to_ascii_lowercase();
                // E'…' / e'…': backslash escapes inside the literal.
                if (word == "e") && bytes.get(i) == Some(&b'\'') {
                    i = skip_quoted(bytes, i, b'\'', true)?;
                    tokens.push(Token::Other);
                } else {
                    tokens.push(Token::Word(word));
                }
            }
            _ => {
                tokens.push(Token::Other);
                i += 1;
            }
        }
    }
    Some(Tokens {
        tokens,
        hinted_primary,
        comments,
    })
}

/// Index just past the literal/identifier quoted with `quote` that starts at `start`.
/// A doubled quote is an escaped quote; with `backslash`, `\x` escapes too.
fn skip_quoted(bytes: &[u8], start: usize, quote: u8, backslash: bool) -> Option<usize> {
    let mut i = start + 1;
    loop {
        let c = *bytes.get(i)?;
        if backslash && c == b'\\' {
            i += 2;
        } else if c == quote {
            if bytes.get(i + 1) == Some(&quote) {
                i += 2;
            } else {
                return Some(i + 1);
            }
        } else {
            i += 1;
        }
    }
}

/// What the router needs to know about one replica to choose between replicas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaStatus {
    pub index: usize,
    /// This client's pool on the replica is in `server_login_retry` backoff: skipped.
    pub in_backoff: bool,
    /// The replica passed its last health check (see `health.rs`): unhealthy ones are skipped.
    pub healthy: bool,
    /// Server connections in use on this replica right now, across every user's pool of the
    /// database: the queries it is running.
    pub active: u32,
    /// This client's pool on the replica has an idle connection ready to reuse.
    pub has_idle: bool,
}

/// Replicas to try, best first: fewest active queries; on a tie, one with an idle connection
/// (reuse instead of opening one), then config order. Unhealthy replicas and replicas in login
/// backoff are left out.
pub fn replica_order(replicas: &[ReplicaStatus]) -> Vec<UpstreamTarget> {
    let mut candidates: Vec<&ReplicaStatus> = replicas
        .iter()
        .filter(|r| r.healthy && !r.in_backoff)
        .collect();
    candidates.sort_by_key(|r| (r.active, !r.has_idle, r.index));
    candidates
        .into_iter()
        .map(|r| UpstreamTarget::Replica(r.index))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(sql: &str) -> Vec<u8> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        let mut frame = vec![b'Q'];
        frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        frame.extend_from_slice(&body);
        frame
    }

    fn message(tag: u8, parts: &[&[u8]]) -> Vec<u8> {
        let body: Vec<u8> = parts.concat();
        let mut frame = vec![tag];
        frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        frame.extend_from_slice(&body);
        frame
    }

    fn parse(name: &str, sql: &str) -> Vec<u8> {
        message(
            b'P',
            &[
                name.as_bytes(),
                b"\0",
                sql.as_bytes(),
                b"\0",
                &0_i16.to_be_bytes(),
            ],
        )
    }

    fn bind(portal: &str, statement: &str) -> Vec<u8> {
        message(
            b'B',
            &[
                portal.as_bytes(),
                b"\0",
                statement.as_bytes(),
                b"\0",
                &[0; 6],
            ],
        )
    }

    #[test]
    fn plain_reads_go_to_a_replica() {
        for sql in [
            "SELECT 1",
            "select * from t where id = 1;",
            "  -- leading comment\n SELECT a FROM t",
            "/* c */ SELECT a FROM t ORDER BY a LIMIT 10",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "VALUES (1), (2)",
            "TABLE accounts",
            "SELECT count(*) FROM t WHERE name = 'insert into x; delete'",
            "SELECT \"update\" FROM t",
            "SELECT $$ insert $$, $tag$ ; update $tag$",
            "SELECT E'it\\'s ; insert'",
            "SELECT a FROM t WHERE b = $1",
            "SELECT pg_sleep(1)",
            "SELECT now(), current_setting('default_transaction_read_only')",
            "SELECT 1;;",
            "SELECT /* nested /* comment */ still comment */ 1",
        ] {
            assert_eq!(classify(sql), Route::Replica, "{sql}");
        }
    }

    #[test]
    fn writes_and_unknowns_go_to_the_primary() {
        for sql in [
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "MERGE INTO t USING s ON true WHEN MATCHED THEN DO NOTHING",
            "BEGIN",
            "BEGIN READ ONLY",
            "COMMIT",
            "SET search_path = x",
            "SHOW search_path",
            "EXPLAIN SELECT 1",
            "CREATE TABLE t (a int)",
            "COPY t TO STDOUT",
            "LOCK TABLE t",
            "SELECT 1; INSERT INTO t VALUES (1)",
            "SELECT 1; SELECT 2",
            "SELECT * INTO new_table FROM t",
            "WITH moved AS (DELETE FROM t RETURNING *) SELECT * FROM moved",
            "WITH x AS (INSERT INTO t VALUES (1) RETURNING id) SELECT id FROM x",
            "SELECT * FROM t FOR UPDATE",
            "SELECT * FROM t FOR SHARE",
            "SELECT * FROM t FOR NO KEY UPDATE",
            "SELECT * FROM t FOR KEY SHARE",
            "SELECT nextval('s')",
            "SELECT pg_catalog.nextval('s')",
            "SELECT NEXTVAL ('s')",
            "SELECT setval('s', 1), currval('s'), lastval()",
            "SELECT set_config('a.b', '1', false)",
            "SELECT pg_advisory_lock(1)",
            "SELECT pg_try_advisory_xact_lock(1)",
            "SELECT pg_notify('c', 'x')",
            "SELECT txid_current()",
            "SELECT pg_current_wal_lsn()",
            "SELECT pg_create_logical_replication_slot('s', 'p')",
            "SELECT lo_import('/tmp/x')",
            "SELECT * FROM dblink('x', 'y') AS t(a int)",
            "/* pg_gateway:primary */ SELECT my_writing_function()",
            "SELECT my_writing_function() -- pg_gateway:primary",
            "SELECT 'unterminated",
            "SELECT /* unterminated",
            "",
            "   ",
            "-- only a comment",
        ] {
            assert_eq!(classify(sql), Route::Primary, "{sql}");
        }
    }

    #[test]
    fn primary_hint_rules() {
        // In a block or line comment, anywhere, with other text around it: primary.
        for sql in [
            "/* pg_gateway:primary */ SELECT 1",
            "SELECT 1 /* pg_gateway:primary */",
            "SELECT a /* pg_gateway:primary */ FROM t",
            "SELECT 1 -- pg_gateway:primary",
            "-- pg_gateway:primary\nSELECT 1",
            "/* app=billing, pg_gateway:primary, request=42 */ SELECT 1",
            "/* outer /* pg_gateway:primary */ still outer */ SELECT 1",
        ] {
            assert_eq!(classify(sql), Route::Primary, "{sql}");
        }
        // Not a hint: inside a literal or quoted identifier, other case or spacing.
        for sql in [
            "SELECT 'pg_gateway:primary'",
            "SELECT $$ /* pg_gateway:primary */ $$",
            "SELECT 1 AS \"pg_gateway:primary\"",
            "/* PG_GATEWAY:PRIMARY */ SELECT 1",
            "/* pg_gateway: primary */ SELECT 1",
            "/* pg_gateway */ SELECT 1",
        ] {
            assert_eq!(classify(sql), Route::Replica, "{sql}");
        }
        // Extended protocol: the hint travels in the Parse message's SQL.
        let router = ReadRouter::default();
        assert_eq!(
            router.route(&parse("s0", "/* pg_gateway:primary */ SELECT 1")),
            Route::Primary
        );
        assert_eq!(router.route(&parse("s0", "SELECT 1")), Route::Replica);
    }

    /// Assert every statement in `cases` routes to `want`, reporting all mismatches at once.
    fn assert_routes(want: Route, cases: &[&str]) {
        let wrong: Vec<_> = cases.iter().filter(|sql| classify(sql) != want).collect();
        assert!(wrong.is_empty(), "expected {want:?} for: {wrong:#?}");
    }

    #[test]
    fn every_kind_of_read_goes_to_a_replica() {
        assert_routes(
            Route::Replica,
            &[
                // Clauses.
                "SELECT DISTINCT a FROM t",
                "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, b DESC",
                "SELECT a, count(*) FROM t GROUP BY a HAVING count(*) > 1",
                "SELECT a, b, sum(c) FROM t GROUP BY ROLLUP (a, b)",
                "SELECT a, sum(c) FROM t GROUP BY GROUPING SETS ((a), ())",
                "SELECT a, b FROM t GROUP BY CUBE (a, b)",
                "SELECT a FROM t ORDER BY a NULLS LAST LIMIT 10 OFFSET 20",
                "SELECT a FROM t ORDER BY a FETCH FIRST 5 ROWS ONLY",
                "SELECT a FROM t ORDER BY a FETCH FIRST 5 ROWS WITH TIES",
                "SELECT * FROM t TABLESAMPLE SYSTEM (10) REPEATABLE (42)",
                "SELECT a, rank() OVER w FROM t WINDOW w AS (PARTITION BY b ORDER BY c)",
                "SELECT a, sum(b) OVER (ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t",
                "SELECT count(*) FILTER (WHERE a > 1) FROM t",
                "SELECT CASE WHEN a > 0 THEN 'pos' ELSE 'neg' END FROM t",
                "SELECT a FROM ONLY parent",
                // Joins and subqueries.
                "SELECT * FROM a JOIN b USING (id) LEFT JOIN c ON c.id = a.id",
                "SELECT * FROM a NATURAL FULL OUTER JOIN b CROSS JOIN c",
                "SELECT * FROM a, LATERAL (SELECT * FROM b WHERE b.a = a.id LIMIT 1) s",
                "SELECT * FROM t WHERE id IN (SELECT id FROM u) AND EXISTS (SELECT 1 FROM v)",
                "SELECT (SELECT max(a) FROM t) AS m",
                "SELECT * FROM (SELECT a FROM t) AS s WHERE a = ANY (ARRAY[1, 2])",
                // Set operations.
                "SELECT 1 UNION SELECT 2",
                "SELECT a FROM t UNION ALL SELECT a FROM u INTERSECT SELECT a FROM v EXCEPT SELECT a FROM w",
                // CTEs.
                "WITH RECURSIVE r(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT * FROM r",
                "WITH x AS MATERIALIZED (SELECT 1), y AS NOT MATERIALIZED (SELECT 2) SELECT * FROM x, y",
                "WITH RECURSIVE t(n) AS (SELECT 1 UNION SELECT n + 1 FROM t) SEARCH DEPTH FIRST BY n SET ord SELECT * FROM t LIMIT 3",
                // VALUES and TABLE.
                "VALUES (1, 'a'), (2, 'b') ORDER BY 1",
                "TABLE public.accounts",
                // Built-in read functions and set-returning functions.
                "SELECT * FROM generate_series(1, 10) AS g(n)",
                "SELECT * FROM unnest(ARRAY[1, 2]) WITH ORDINALITY",
                "SELECT row_to_json(t), jsonb_build_object('a', 1) -> 'a' FROM t",
                "SELECT version(), current_user, session_user, current_database()",
                "SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn()",
                "SELECT has_table_privilege('t', 'select'), pg_size_pretty(pg_relation_size('t'))",
                "SELECT pg_sleep_for('1 second')",
                "SELECT * FROM pg_stat_activity WHERE state = 'active'",
                "SELECT relname FROM pg_catalog.pg_class WHERE relkind = 'r'",
                "SELECT my_read_only_function(1)", // user functions are assumed read-only
                // Literals, casts, operators, parameters.
                "SELECT '{\"a\": 1}'::jsonb @> '{\"a\": 1}', ARRAY[1, 2] || 3, 1::numeric(10, 2)",
                "SELECT B'0101', X'1F', U&'d\\0061t', E'tab\\there', 'é', $q$ it's $q$",
                "SELECT $1::int + $2, $3::text",
                "SELECT interval '1 day' + now(), date '2026-01-01', CAST('1' AS int)",
                // Identifiers that merely contain or quote write words.
                "SELECT updated_at, inserted_by, deleted, merged_into, for_update FROM t",
                "SELECT \"update\", \"Insert\", \"into\" FROM \"Delete\"",
                "SELECT \"my\"\"nextval\"('s')",
                "SELECT \"NEXTVAL\"('s')", // quoted names keep their case: not nextval
                "SELECT key, share, no FROM t",
                // Formatting.
                "select\n\ta\nfrom\n\tt",
                "SELECT/**/1",
                "  SELECT 1  ;  ",
            ],
        );
    }

    #[test]
    fn every_kind_of_write_goes_to_the_primary() {
        assert_routes(
            Route::Primary,
            &[
                // DML, plain and with every clause that can carry a write.
                "INSERT INTO t (a) VALUES (1) ON CONFLICT (a) DO UPDATE SET a = excluded.a RETURNING *",
                "INSERT INTO t SELECT * FROM u",
                "INSERT INTO t DEFAULT VALUES",
                "UPDATE t SET a = 1 FROM u WHERE t.id = u.id RETURNING t.*",
                "DELETE FROM t USING u WHERE t.id = u.id",
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = s.a WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.a)",
                "COPY t FROM STDIN",
                "COPY t (a, b) FROM '/tmp/data.csv' WITH (FORMAT csv)",
                "TRUNCATE t RESTART IDENTITY CASCADE",
                // Writes hidden in a read-shaped statement.
                "SELECT * INTO new_table FROM t",
                "SELECT * INTO TEMP TABLE tmp FROM t",
                "WITH x AS (SELECT 1) SELECT * INTO new_table FROM x",
                "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
                "WITH x AS (SELECT id FROM t) UPDATE u SET a = 1 WHERE id IN (SELECT id FROM x)",
                "WITH x AS (SELECT id FROM t) DELETE FROM u WHERE id IN (SELECT id FROM x)",
                "WITH x AS (UPDATE t SET a = 1 RETURNING id) SELECT * FROM x",
                "WITH a AS (SELECT 1), b AS (DELETE FROM t RETURNING *) SELECT * FROM a, b",
                "WITH s AS (SELECT 1 AS id) MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE",
                "SELECT * FROM (SELECT * FROM t FOR UPDATE) s",
                "SELECT * FROM t FOR UPDATE OF t NOWAIT",
                "SELECT * FROM t FOR SHARE SKIP LOCKED",
                "SELECT * FROM t\nFOR\nUPDATE",
                "SELECT * FROM t FOR /* lock */ UPDATE",
                "SELECT * FROM t for no key update",
                "VALUES (nextval('s'))",
                // Write / lock / session-state functions, in every spelling.
                "SELECT \"nextval\"('s')",
                "SELECT pg_catalog.\"nextval\"('s')",
                "SELECT nextval /* c */ ('s')",
                "SELECT * FROM nextval('s')",
                "SELECT pg_advisory_xact_lock(1), pg_advisory_unlock_all()",
                "SELECT pg_try_advisory_lock_shared(1)",
                "SELECT txid_current_if_assigned(), pg_current_xact_id(), pg_current_xact_id_if_assigned()",
                "SELECT pg_switch_wal(), pg_create_restore_point('x'), pg_current_wal_insert_lsn()",
                "SELECT pg_terminate_backend(1), pg_cancel_backend(1)",
                "SELECT pg_reload_conf(), pg_rotate_logfile()",
                "SELECT pg_create_physical_replication_slot('s'), pg_drop_replication_slot('s')",
                "SELECT pg_logical_emit_message(true, 'p', 'm')",
                "SELECT lo_create(0), lo_unlink(1), lo_export(1, '/tmp/x')",
                "SELECT dblink_exec('conn', 'DELETE FROM t')",
            ],
        );
    }

    #[test]
    fn every_non_select_command_goes_to_the_primary() {
        // One of each command in PostgreSQL's SQL command reference that isn't a plain query.
        assert_routes(
            Route::Primary,
            &[
                // Transactions and savepoints.
                "BEGIN",
                "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE",
                "START TRANSACTION READ ONLY",
                "SAVEPOINT s1",
                "RELEASE SAVEPOINT s1",
                "ROLLBACK TO SAVEPOINT s1",
                "COMMIT",
                "END",
                "ROLLBACK",
                "ABORT",
                "PREPARE TRANSACTION 'tx1'",
                "COMMIT PREPARED 'tx1'",
                "ROLLBACK PREPARED 'tx1'",
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                "SET CONSTRAINTS ALL DEFERRED",
                // Session state.
                "SET search_path = app, public",
                "SET LOCAL statement_timeout = 0",
                "SET ROLE reporting",
                "SET SESSION AUTHORIZATION DEFAULT",
                "RESET ALL",
                "DISCARD ALL",
                "SHOW search_path",
                "SHOW ALL",
                "LOAD 'auto_explain'",
                // Prepared statements and cursors (SQL level).
                "PREPARE p (int) AS SELECT * FROM t WHERE id = $1",
                "EXECUTE p (1)",
                "DEALLOCATE p",
                "DEALLOCATE ALL",
                "DECLARE c CURSOR WITH HOLD FOR SELECT * FROM t",
                "FETCH 10 FROM c",
                "MOVE NEXT IN c",
                "CLOSE c",
                // Notifications.
                "LISTEN channel",
                "NOTIFY channel, 'payload'",
                "UNLISTEN *",
                // Procedures and anonymous blocks.
                "CALL do_work(1)",
                "DO $$ BEGIN PERFORM 1; END $$",
                "DO LANGUAGE plpgsql $body$ BEGIN INSERT INTO t VALUES (1); END $body$",
                // DDL.
                "CREATE TABLE t (id int PRIMARY KEY)",
                "CREATE TEMP TABLE tmp (id int)",
                "CREATE UNLOGGED TABLE u (id int)",
                "CREATE TABLE t2 AS SELECT * FROM t",
                "CREATE INDEX CONCURRENTLY t_a ON t (a)",
                "CREATE VIEW v AS SELECT * FROM t",
                "CREATE MATERIALIZED VIEW mv AS SELECT * FROM t",
                "REFRESH MATERIALIZED VIEW CONCURRENTLY mv",
                "CREATE SEQUENCE s",
                "CREATE SCHEMA app",
                "CREATE EXTENSION IF NOT EXISTS pgcrypto",
                "CREATE TYPE mood AS ENUM ('ok', 'sad')",
                "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
                "CREATE OR REPLACE PROCEDURE p() LANGUAGE sql AS $$ SELECT 1 $$",
                "CREATE TRIGGER trg AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION f()",
                "CREATE POLICY pol ON t USING (true)",
                "CREATE ROLE r LOGIN",
                "CREATE DATABASE d",
                "CREATE PUBLICATION pub FOR ALL TABLES",
                "CREATE SUBSCRIPTION sub CONNECTION 'host=x' PUBLICATION pub",
                "ALTER TABLE t ADD COLUMN b text",
                "ALTER SYSTEM SET work_mem = '8MB'",
                "ALTER ROLE r SET search_path = app",
                "ALTER DATABASE d SET default_transaction_read_only = on",
                "DROP TABLE IF EXISTS t CASCADE",
                "COMMENT ON TABLE t IS 'select'",
                "SECURITY LABEL ON TABLE t IS 'x'",
                "GRANT SELECT ON t TO r",
                "REVOKE ALL ON t FROM r",
                "REASSIGN OWNED BY r TO s",
                "DROP OWNED BY r",
                "IMPORT FOREIGN SCHEMA s FROM SERVER srv INTO local",
                // Maintenance.
                "VACUUM (ANALYZE) t",
                "VACUUM FULL",
                "ANALYZE t",
                "CLUSTER t USING t_pkey",
                "REINDEX TABLE t",
                "CHECKPOINT",
                "LOCK TABLE t IN ACCESS EXCLUSIVE MODE",
                // Data export: COPY TO runs on the primary too (only SELECT-family statements are
                // routed).
                "COPY t TO STDOUT",
                "COPY (SELECT * FROM t) TO STDOUT WITH (FORMAT csv)",
            ],
        );
    }

    #[test]
    fn read_only_statements_the_classifier_cannot_prove_safe_go_to_the_primary() {
        // Conservative on purpose: when in doubt, the primary. Each of these only reads, but
        // the shape is outside what the classifier accepts.
        assert_routes(
            Route::Primary,
            &[
                "(SELECT 1)",
                "(SELECT 1) UNION (SELECT 2)",
                "EXPLAIN SELECT * FROM t",
                "EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM t",
                "SELECT t.update FROM t", // a write keyword used as a column name
                "SELECT 1 AS insert",
                "SELECT currval('s')", // session state: only meaningful where nextval ran
                "SELECT 1; SELECT 2",  // several statements
                "SELECT 'a' -- fine\n; SELECT 'b'",
                "SELECT \"unterminated FROM t",
                "SELECT $tag$ unterminated",
                "SELECT E'unterminated \\'",
            ],
        );
    }

    #[test]
    fn simple_query_frames_are_classified_by_their_sql() {
        let router = ReadRouter::default();
        assert_eq!(router.route(&query("SELECT 1")), Route::Replica);
        assert_eq!(
            router.route(&query("INSERT INTO t VALUES (1)")),
            Route::Primary
        );
        // Not a query at all.
        assert_eq!(router.route(&message(b'S', &[])), Route::Primary);
        assert_eq!(router.route(&message(b'F', &[&[0; 4]])), Route::Primary);
        assert_eq!(router.route(&[]), Route::Primary);
        // Malformed: no terminating NUL.
        assert_eq!(router.route(b"Q\0\0\0\x08SELE"), Route::Primary);
    }

    #[test]
    fn named_statements_go_back_to_where_they_were_prepared() {
        let mut router = ReadRouter::default();
        let replica = UpstreamTarget::Replica(1);

        let prepare = parse("s0", "SELECT 1");
        assert_eq!(router.route(&prepare), Route::Replica);
        router.observe(&prepare, replica);
        assert_eq!(router.route(&bind("", "s0")), Route::Pinned(replica));
        let describe = message(b'D', &[b"S", b"s0\0"]);
        assert_eq!(router.route(&describe), Route::Pinned(replica));

        let write = parse("s1", "INSERT INTO t VALUES ($1)");
        assert_eq!(router.route(&write), Route::Primary);
        router.observe(&write, UpstreamTarget::Primary);
        assert_eq!(
            router.route(&bind("", "s1")),
            Route::Pinned(UpstreamTarget::Primary)
        );

        // Unknown statement, unnamed statement, portal describe: primary.
        assert_eq!(router.route(&bind("", "missing")), Route::Primary);
        assert_eq!(router.route(&bind("", "")), Route::Primary);
        assert_eq!(router.route(&message(b'D', &[b"P", b"\0"])), Route::Primary);

        // Closing it goes where it lives (a portal close isn't tracked), then forgets it.
        let close = message(b'C', &[b"S", b"s0\0"]);
        assert_eq!(router.route(&close), Route::Pinned(replica));
        assert_eq!(router.route(&message(b'C', &[b"P", b"\0"])), Route::Primary);
        router.observe(&close, replica);
        assert_eq!(router.route(&bind("", "s0")), Route::Primary);
        assert_eq!(router.route(&close), Route::Primary);
    }

    fn status(index: usize, active: u32, has_idle: bool, in_backoff: bool) -> ReplicaStatus {
        ReplicaStatus {
            index,
            in_backoff,
            healthy: true,
            active,
            has_idle,
        }
    }

    #[test]
    fn unhealthy_replicas_are_skipped_even_when_idle() {
        let mut down = status(0, 0, true, false);
        down.healthy = false;
        assert_eq!(replica_order(&[down, status(1, 7, false, false)]), [r(1)]);
        assert!(
            replica_order(&[down]).is_empty(),
            "no healthy replica: caller uses the primary"
        );
    }

    const fn r(i: usize) -> UpstreamTarget {
        UpstreamTarget::Replica(i)
    }

    #[test]
    fn fewest_active_queries_first() {
        let replicas = [
            status(0, 5, true, false),
            status(1, 0, false, false),
            status(2, 2, true, false),
        ];
        assert_eq!(replica_order(&replicas), [r(1), r(2), r(0)]);
    }

    #[test]
    fn ties_prefer_an_idle_connection_then_config_order() {
        let replicas = [
            status(0, 1, false, false),
            status(1, 1, true, false),
            status(2, 1, false, false),
        ];
        assert_eq!(replica_order(&replicas), [r(1), r(0), r(2)]);
        let cold = [status(0, 0, false, false), status(1, 0, false, false)];
        assert_eq!(replica_order(&cold), [r(0), r(1)]);
    }

    #[test]
    fn replicas_in_backoff_are_skipped() {
        let replicas = [status(0, 0, true, true), status(1, 9, false, false)];
        assert_eq!(replica_order(&replicas), [r(1)]);
        assert!(replica_order(&[status(0, 0, true, true)]).is_empty());
        assert!(replica_order(&[]).is_empty());
    }
}
