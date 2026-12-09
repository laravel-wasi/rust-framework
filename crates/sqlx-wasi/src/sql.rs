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
            _ => {}
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            tokens.push(SqlToken::Word(sql[start..i].to_ascii_uppercase()));
            continue;
        }
        i += 1;
    }
    tokens
}

/// Split semicolon-separated SQL statements while respecting quotes, comments, and
/// `CREATE [TEMP|TEMPORARY] TRIGGER ... BEGIN ...; END` bodies.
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
            if !chunk.is_empty() {
                statements.push(chunk);
            }
            start = i + 1;
            stmt_words.clear();
        }
        i += 1;
    }

    let tail = sql[start..].trim();
    if !tail.is_empty() {
        statements.push(tail);
    }
    statements
}
