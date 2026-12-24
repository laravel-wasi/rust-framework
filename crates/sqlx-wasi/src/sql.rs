//! SQLite SQL statement splitting and batch-transaction statement classification.

/// How a SQL statement behaves inside a batch-only transaction (such as Cloudflare D1).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BatchTxStmt {
    /// A write statement without top-level `RETURNING` that can be buffered until commit.
    BufferableWrite,
    /// A write statement with top-level `RETURNING` whose rows cannot be returned before commit.
    ReturningWrite,
    /// A read or non-mutating statement.
    Read,
}

enum SqlToken {
    Word(String),
    LParen,
    RParen,
    Comma,
    Equals,
    /// `?`, or `?5` with its number.
    Parameter(Option<usize>),
    /// `:id`, `@id`, or `$id`.
    NamedParameter(String),
}

/// How many parameters a statement takes, numbered as SQLite does: `?5` is the fifth, and a `?` or a new
/// name, such as `:id`, comes after the highest one before it.
#[must_use]
pub fn parameter_count(sql: &str) -> usize {
    let mut highest = 0;
    let mut names = Vec::new();
    for token in collect_sql_tokens(sql) {
        match token {
            SqlToken::Parameter(None) => highest += 1,
            SqlToken::Parameter(Some(number)) => highest = highest.max(number),
            SqlToken::NamedParameter(name) if !names.contains(&name) => {
                names.push(name);
                highest += 1;
            }
            _ => {}
        }
    }

    highest
}

/// Whether a statement turns foreign keys on or off, as `PRAGMA foreign_keys = OFF` and
/// `PRAGMA foreign_keys(0)` do, rather than reads the setting.
#[must_use]
pub fn switches_foreign_keys(sql: &str) -> bool {
    let tokens = collect_sql_tokens(sql);
    let mut tokens = tokens.iter();

    matches!(tokens.next(), Some(SqlToken::Word(word)) if word == "PRAGMA")
        && tokens.any(|token| matches!(token, SqlToken::Word(word) if word == "FOREIGN_KEYS"))
        && matches!(tokens.next(), Some(SqlToken::Equals | SqlToken::LParen))
}

/// Classify a SQL statement for batch-only transaction handling.
#[must_use]
pub fn classify_batch_tx_statement(sql: &str) -> BatchTxStmt {
    let tokens = collect_sql_tokens(sql);
    let mut idx = 0;

    if matches!(tokens.get(idx), Some(SqlToken::Word(w)) if w == "WITH") {
        idx += 1;
        if matches!(tokens.get(idx), Some(SqlToken::Word(w)) if w == "RECURSIVE") {
            idx += 1;
        }
        loop {
            if matches!(tokens.get(idx), Some(SqlToken::Word(_))) {
                idx += 1;
            } else {
                break;
            }
            if matches!(tokens.get(idx), Some(SqlToken::LParen)) {
                idx = skip_balanced_parens(&tokens, idx);
            }
            if matches!(tokens.get(idx), Some(SqlToken::Word(w)) if w == "AS") {
                idx += 1;
            } else {
                break;
            }
            if matches!(tokens.get(idx), Some(SqlToken::Word(w)) if w == "NOT") {
                idx += 1;
            }
            if matches!(tokens.get(idx), Some(SqlToken::Word(w)) if w == "MATERIALIZED") {
                idx += 1;
            }
            if matches!(tokens.get(idx), Some(SqlToken::LParen)) {
                idx = skip_balanced_parens(&tokens, idx);
            } else {
                break;
            }
            if matches!(tokens.get(idx), Some(SqlToken::Comma)) {
                idx += 1;
                continue;
            }
            break;
        }
    }

    let Some(SqlToken::Word(verb)) = tokens.get(idx) else {
        return BatchTxStmt::Read;
    };
    let is_write = matches!(
        verb.as_str(),
        "INSERT" | "UPDATE" | "DELETE" | "REPLACE" | "CREATE" | "DROP" | "ALTER"
    );
    if !is_write {
        return BatchTxStmt::Read;
    }

    let mut depth = 0usize;
    for tok in &tokens[idx + 1..] {
        match tok {
            SqlToken::LParen => depth += 1,
            SqlToken::RParen => depth = depth.saturating_sub(1),
            SqlToken::Word(w) if depth == 0 && w == "RETURNING" => {
                return BatchTxStmt::ReturningWrite;
            }
            _ => {}
        }
    }
    BatchTxStmt::BufferableWrite
}

fn skip_balanced_parens(tokens: &[SqlToken], start: usize) -> usize {
    let mut depth = 0usize;
    let mut i = start;
    while i < tokens.len() {
        match tokens[i] {
            SqlToken::LParen => depth += 1,
            SqlToken::RParen => {
                depth = depth.saturating_sub(1);
                i += 1;
                if depth == 0 {
                    return i;
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    i
}

fn collect_sql_tokens(sql: &str) -> Vec<SqlToken> {
    let bytes = sql.as_bytes();
    let mut tokens = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'\'' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if matches!(b, b'"' | b'`') {
            let quote = b;
            let start = i + 1;
            i += 1;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    tokens.push(SqlToken::Word(sql[start..i].to_ascii_uppercase()));
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'[' {
            let start = i + 1;
            i += 1;
            while i < bytes.len() && bytes[i] != b']' {
                i += 1;
            }
            tokens.push(SqlToken::Word(sql[start..i].to_ascii_uppercase()));
            i = (i + 1).min(bytes.len());
            continue;
        }
        match b {
            b'(' => {
                tokens.push(SqlToken::LParen);
                i += 1;
                continue;
            }
            b')' => {
                tokens.push(SqlToken::RParen);
                i += 1;
                continue;
            }
            b',' => {
                tokens.push(SqlToken::Comma);
                i += 1;
                continue;
            }
            b'=' => {
                tokens.push(SqlToken::Equals);
                i += 1;
                continue;
            }
            _ => {}
        }
        if b == b'?' {
            i += 1;
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            tokens.push(SqlToken::Parameter(sql[start..i].parse().ok()));
            continue;
        }
        let start = i;
        if matches!(b, b':' | b'@' | b'$') {
            i += 1;
            while i < bytes.len() && is_name_byte(bytes[i]) {
                i += 1;
            }
            if i > start + 1 {
                tokens.push(SqlToken::NamedParameter(sql[start..i].to_owned()));
            }
            continue;
        }
        if is_name_byte(b) && !b.is_ascii_digit() {
            while i < bytes.len() && is_name_byte(bytes[i]) {
                i += 1;
            }
            tokens.push(SqlToken::Word(sql[start..i].to_ascii_uppercase()));
            continue;
        }
        i += 1;
    }
    tokens
}

/// Whether SQLite takes the byte in a name, where it doesn't come first.
const fn is_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$') || !byte.is_ascii()
}

/// Split semicolon-separated SQL statements while respecting quotes, comments, and
/// `CREATE [TEMP|TEMPORARY] TRIGGER ... BEGIN ...; END` bodies. Comments after the last semicolon are
/// left out: they aren't a statement, and D1 refuses them as one.
#[must_use]
pub fn split_sql_statements(sql: &str) -> Vec<&str> {
    let bytes = sql.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0;
    let mut i = 0;
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;
    let mut in_bracket = false;
    let mut in_line_comment = false;
    let mut in_block_comment = false;
    let mut stmt_words: Vec<String> = Vec::new();
    let mut only_comments = true;
    let mut in_trigger_body = false;
    let mut case_depth: usize = 0;

    let is_create_trigger = |words: &[String]| -> bool {
        if words.first().map(String::as_str) != Some("CREATE") {
            return false;
        }
        match words.get(1).map(String::as_str) {
            Some("TRIGGER") => true,
            Some("TEMP" | "TEMPORARY") => words.get(2).map(String::as_str) == Some("TRIGGER"),
            _ => false,
        }
    };

    while i < bytes.len() {
        let b = bytes[i];
        if in_line_comment {
            if b == b'\n' {
                in_line_comment = false;
            }
            i += 1;
            continue;
        }
        if in_block_comment {
            if b == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                in_block_comment = false;
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if in_single {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'"' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += 1;
            continue;
        }
        if in_backtick {
            if b == b'`' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                    i += 2;
                    continue;
                }
                in_backtick = false;
            }
            i += 1;
            continue;
        }
        if in_bracket {
            if b == b']' {
                in_bracket = false;
            }
            i += 1;
            continue;
        }

        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            in_line_comment = true;
            i += 2;
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            in_block_comment = true;
            i += 2;
            continue;
        }
        if b != b';' && !b.is_ascii_whitespace() {
            only_comments = false;
        }
        if b == b'\'' {
            in_single = true;
            i += 1;
            continue;
        }
        if b == b'"' {
            in_double = true;
            i += 1;
            continue;
        }
        if b == b'`' {
            in_backtick = true;
            i += 1;
            continue;
        }
        if b == b'[' {
            in_bracket = true;
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let word_start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = sql[word_start..i].to_ascii_uppercase();
            if stmt_words.len() < 4 {
                stmt_words.push(word.clone());
            }
            if is_create_trigger(&stmt_words) {
                if !in_trigger_body && word == "BEGIN" {
                    in_trigger_body = true;
                    case_depth = 0;
                } else if in_trigger_body {
                    if word == "CASE" {
                        case_depth += 1;
                    } else if word == "END" {
                        if case_depth > 0 {
                            case_depth -= 1;
                        } else {
                            in_trigger_body = false;
                        }
                    }
                }
            }
            continue;
        }
        if b == b';' && !in_trigger_body {
            let chunk = sql[start..i].trim();
            if !only_comments && !chunk.is_empty() {
                statements.push(chunk);
            }
            start = i + 1;
            stmt_words.clear();
            only_comments = true;
        }
        i += 1;
    }

    let tail = sql[start..].trim();
    if !only_comments && !tail.is_empty() {
        statements.push(tail);
    }
    statements
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parameters_are_counted_as_sqlite_numbers_them() {
        for (sql, count) in [
            ("SELECT 1", 0),
            ("SELECT ?, ? WHERE a = ?", 3),
            ("SELECT ?2, ?1, ?2", 2),
            ("SELECT ?3, ?", 4),
            ("SELECT :id, @id, $id, :id, ?", 4),
            ("SELECT ?2, :id, ?2", 3),
            ("SELECT price$1, prix_é$2, a -> '$.b', :naïve", 1),
            ("SELECT '?', \"a?\", `b?`, [c?], ':d', ? -- ?\n, ? /* :e */", 2),
        ] {
            assert_eq!(parameter_count(sql), count, "{sql}");
        }
    }

    #[test]
    fn switching_foreign_keys_is_told_from_reading_them() {
        for (sql, switches) in [
            ("PRAGMA foreign_keys = OFF", true),
            ("pragma foreign_keys=0", true),
            ("PRAGMA foreign_keys(ON)", true),
            ("PRAGMA main.\"foreign_keys\" = 1", true),
            ("-- off?\n/* yes */ PRAGMA foreign_keys = OFF", true),
            ("PRAGMA foreign_keys", false),
            ("PRAGMA foreign_key_list(notes)", false),
            ("PRAGMA defer_foreign_keys = ON", false),
            ("PRAGMA table_info(foreign_keys)", false),
            ("SELECT 'PRAGMA foreign_keys = OFF'", false),
        ] {
            assert_eq!(switches_foreign_keys(sql), switches, "{sql}");
        }
    }

    #[test]
    fn pieces_that_are_only_comments_arent_statements() {
        for (sql, statements) in [
            ("SELECT 1; -- one", &["SELECT 1"][..]),
            ("/* first */; SELECT 1;\n-- then\n/* no more; */", &["SELECT 1"]),
            (
                "-- why\nSELECT 1 /* one */; 'odd'",
                &["-- why\nSELECT 1 /* one */", "'odd'"],
            ),
            ("-- nothing", &[]),
        ] {
            assert_eq!(split_sql_statements(sql), statements, "{sql}");
        }
    }
}
