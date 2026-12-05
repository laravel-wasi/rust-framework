#![allow(
    clippy::unnecessary_wraps,
    clippy::if_same_then_else,
    clippy::type_complexity,
    clippy::needless_pass_by_value
)]

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::transport::{SqlError, SqlQueryResult, SqlRow, SqlStatement, SqlValue};

#[derive(Clone, Debug, PartialEq)]
struct ColumnDef {
    name: String,
    col_type: String,
    not_null: bool,
    primary_key: bool,
    unique: bool,
    autoincrement: bool,
    default: Option<SqlValue>,
}

#[derive(Clone, Debug, PartialEq)]
struct Table {
    name: String,
    sql: String,
    columns: Vec<ColumnDef>,
    unique_constraints: Vec<Vec<usize>>,
    primary_key_cols: Vec<usize>,
    rows: Vec<(i64, Vec<SqlValue>)>,
    next_rowid: i64,
}

#[derive(Clone, Debug, PartialEq)]
struct IndexDef {
    name: String,
    table: String,
    columns: Vec<String>,
    unique: bool,
    sql: String,
}

pub(super) enum TxControl {
    Begin,
    Commit,
    Rollback,
    RollbackTo(String),
    Savepoint(String),
    Release(String),
    Other { mutates: bool },
}

pub(super) fn classify_tx_control(sql: &str) -> Result<TxControl, SqlError> {
    let tokens = tokenize(sql)?;
    if tokens.is_empty() {
        return Ok(TxControl::Other { mutates: false });
    }
    let mut p = Parser::new(&tokens, &[]);
    let kw = p.peek_keyword().unwrap_or_default();
    match kw.as_str() {
        "BEGIN" => Ok(TxControl::Begin),
        "COMMIT" | "END" => Ok(TxControl::Commit),
        "ROLLBACK" => {
            p.next();
            p.eat_keyword("TRANSACTION");
            if p.eat_keyword("TO") {
                p.eat_keyword("SAVEPOINT");
                let name = p.expect_ident()?.to_ascii_lowercase();
                return Ok(TxControl::RollbackTo(name));
            }
            Ok(TxControl::Rollback)
        }
        "SAVEPOINT" => {
            p.next();
            let name = p.expect_ident()?.to_ascii_lowercase();
            Ok(TxControl::Savepoint(name))
        }
        "RELEASE" => {
            p.next();
            p.eat_keyword("SAVEPOINT");
            let name = p.expect_ident()?.to_ascii_lowercase();
            Ok(TxControl::Release(name))
        }
        "SELECT" | "VALUES" => Ok(TxControl::Other { mutates: false }),
        "PRAGMA" => {
            let has_eq = tokens.iter().any(|t| matches!(t, Token::Punct(s) if s == "="));
            Ok(TxControl::Other { mutates: has_eq })
        }
        _ => Ok(TxControl::Other { mutates: true }),
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SessionMeta {
    pub(super) last_insert_rowid: i64,
    pub(super) last_changes: u64,
    pub(super) foreign_keys: bool,
}

impl Default for SessionMeta {
    fn default() -> Self {
        Self {
            last_insert_rowid: 0,
            last_changes: 0,
            foreign_keys: true,
        }
    }
}

struct TableRef {
    schema: Option<String>,
    name: String,
}

fn parse_table_ref(p: &mut Parser<'_>) -> Result<TableRef, SqlError> {
    let first = p.expect_ident()?;
    if p.eat_punct(".") {
        if !first.eq_ignore_ascii_case("main") {
            return Err(SqlError::Query(format!("unknown database {first}")));
        }
        let name = p.expect_ident()?;
        Ok(TableRef {
            schema: Some(first.to_ascii_lowercase()),
            name,
        })
    } else {
        Ok(TableRef {
            schema: None,
            name: first,
        })
    }
}

fn sql_value_bits_eq(a: &SqlValue, b: &SqlValue) -> bool {
    match (a, b) {
        (SqlValue::Null, SqlValue::Null) => true,
        (SqlValue::Integer(x), SqlValue::Integer(y)) => x == y,
        (SqlValue::Real(x), SqlValue::Real(y)) => x.to_bits() == y.to_bits(),
        (SqlValue::Text(x), SqlValue::Text(y)) => x == y,
        (SqlValue::Blob(x), SqlValue::Blob(y)) => x == y,
        _ => false,
    }
}

fn col_def_bits_eq(a: &ColumnDef, b: &ColumnDef) -> bool {
    a.name == b.name
        && a.col_type == b.col_type
        && a.not_null == b.not_null
        && a.primary_key == b.primary_key
        && a.unique == b.unique
        && a.autoincrement == b.autoincrement
        && match (&a.default, &b.default) {
            (Some(x), Some(y)) => sql_value_bits_eq(x, y),
            (None, None) => true,
            _ => false,
        }
}

fn table_bits_eq(a: Option<&Table>, b: Option<&Table>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => {
            x.name == y.name
                && x.sql == y.sql
                && x.unique_constraints == y.unique_constraints
                && x.primary_key_cols == y.primary_key_cols
                && x.next_rowid == y.next_rowid
                && x.columns.len() == y.columns.len()
                && x.columns.iter().zip(&y.columns).all(|(c1, c2)| col_def_bits_eq(c1, c2))
                && x.rows.len() == y.rows.len()
                && x.rows.iter().zip(&y.rows).all(|((r1, v1), (r2, v2))| {
                    r1 == r2 && v1.len() == v2.len() && v1.iter().zip(v2).all(|(a, b)| sql_value_bits_eq(a, b))
                })
        }
        _ => false,
    }
}

#[derive(Hash, PartialEq, Eq)]
enum KeyVal {
    Integer(i64),
    Real(u64),
    Text(String),
    Blob(Vec<u8>),
}

impl KeyVal {
    fn from_sql(v: &SqlValue) -> Option<Self> {
        match v {
            SqlValue::Null => None,
            SqlValue::Integer(i) => Some(Self::Integer(*i)),
            SqlValue::Real(f) => Some(Self::Real(if *f == 0.0 { 0.0f64.to_bits() } else { f.to_bits() })),
            SqlValue::Text(s) => Some(Self::Text(s.clone())),
            SqlValue::Blob(b) => Some(Self::Blob(b.clone())),
        }
    }
}

fn validate_unique_key_set(table: &Table, cols: &[usize]) -> Result<(), SqlError> {
    let mut seen: HashSet<Vec<KeyVal>> = HashSet::with_capacity(table.rows.len());
    for (_, row) in &table.rows {
        let mut tuple = Vec::with_capacity(cols.len());
        let mut has_null = false;
        for &c in cols {
            match KeyVal::from_sql(&row[c]) {
                Some(kv) => tuple.push(kv),
                None => {
                    has_null = true;
                    break;
                }
            }
        }
        if has_null {
            continue;
        }
        if !seen.insert(tuple) {
            return Err(SqlError::Query(format!("UNIQUE constraint failed: {}", table.name)));
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Default)]
struct Snapshot {
    tables: BTreeMap<String, Table>,
    indexes: BTreeMap<String, IndexDef>,
}

#[derive(Clone, Debug)]
pub(super) struct Database {
    data: Snapshot,
    cte_tables: BTreeMap<String, Table>,
    /// Populated only on the working copy of an active interactive transaction
    /// (including standalone savepoints); `None` on the shared autocommit database.
    read_tables: RefCell<Option<BTreeSet<String>>>,
    tx_snapshot: Option<Snapshot>,
    savepoints: Vec<(String, Snapshot)>,
    last_insert_rowid: i64,
    last_changes: u64,
    foreign_keys: bool,
}

impl Database {
    pub(super) fn new() -> Self {
        Self {
            data: Snapshot::default(),
            cte_tables: BTreeMap::new(),
            read_tables: RefCell::new(None),
            tx_snapshot: None,
            savepoints: Vec::new(),
            last_insert_rowid: 0,
            last_changes: 0,
            foreign_keys: true,
        }
    }

    pub(super) fn session_meta(&self) -> SessionMeta {
        SessionMeta {
            last_insert_rowid: self.last_insert_rowid,
            last_changes: self.last_changes,
            foreign_keys: self.foreign_keys,
        }
    }

    pub(super) fn apply_session_meta(&mut self, meta: SessionMeta) {
        self.last_insert_rowid = meta.last_insert_rowid;
        self.last_changes = meta.last_changes;
        self.foreign_keys = meta.foreign_keys;
    }

    pub(super) fn enable_read_tracking(&mut self) {
        *self.read_tables.get_mut() = Some(BTreeSet::new());
    }

    #[cfg(test)]
    pub(super) fn tracked_read_tables_len(&self) -> usize {
        self.read_tables.borrow().as_ref().map_or(0, BTreeSet::len)
    }

    pub(super) fn has_changes_from(&self, base: &Self) -> bool {
        if self.data.tables.len() != base.data.tables.len() || self.data.indexes.len() != base.data.indexes.len() {
            return true;
        }
        for (k, v) in &self.data.tables {
            if !table_bits_eq(Some(v), base.data.tables.get(k)) {
                return true;
            }
        }
        self.data.indexes != base.data.indexes
    }

    pub(super) fn take_snapshot_from(&mut self, working: Self) {
        self.data = working.data;
    }

    pub(super) fn execute_batch(&mut self, statements: &[SqlStatement]) -> Result<Vec<SqlQueryResult>, SqlError> {
        let backup = self.data.clone();
        let mut results = Vec::with_capacity(statements.len());
        for stmt in statements {
            match self.execute(&stmt.sql, &stmt.params) {
                Ok(res) => results.push(res),
                Err(err) => {
                    self.data = backup;
                    return Err(err);
                }
            }
        }
        Ok(results)
    }

    pub(super) fn has_savepoints(&self) -> bool {
        !self.savepoints.is_empty()
    }

    pub(super) fn merge_from_session(&mut self, base: &Self, working: Self) -> Result<bool, SqlError> {
        let mut all_tables: BTreeSet<String> = BTreeSet::new();
        all_tables.extend(base.data.tables.keys().cloned());
        all_tables.extend(working.data.tables.keys().cloned());
        all_tables.extend(self.data.tables.keys().cloned());

        let mut tx_changed_tables: BTreeSet<String> = BTreeSet::new();
        let mut outside_changed_tables: BTreeSet<String> = BTreeSet::new();
        let mut tx_table_changes: Vec<(String, Option<Table>)> = Vec::new();
        for key in all_tables {
            let base_t = base.data.tables.get(&key);
            let work_t = working.data.tables.get(&key);
            let comm_t = self.data.tables.get(&key);
            let tx_changed = !table_bits_eq(base_t, work_t);
            let outside_changed = !table_bits_eq(base_t, comm_t);
            if tx_changed && outside_changed {
                return Err(SqlError::Query(format!(
                    "database table is locked: write conflict on table `{key}` modified by concurrent outside transaction"
                )));
            }
            if tx_changed {
                tx_changed_tables.insert(key.clone());
                tx_table_changes.push((key, work_t.cloned()));
            } else if outside_changed {
                outside_changed_tables.insert(key);
            }
        }

        let mut all_indexes: BTreeSet<String> = BTreeSet::new();
        all_indexes.extend(base.data.indexes.keys().cloned());
        all_indexes.extend(working.data.indexes.keys().cloned());
        all_indexes.extend(self.data.indexes.keys().cloned());

        let mut tx_index_changes: Vec<(String, Option<IndexDef>)> = Vec::new();
        for key in all_indexes {
            let base_i = base.data.indexes.get(&key);
            let work_i = working.data.indexes.get(&key);
            let comm_i = self.data.indexes.get(&key);
            let tx_changed = base_i != work_i;
            let outside_changed = base_i != comm_i;
            if tx_changed && outside_changed {
                return Err(SqlError::Query(format!(
                    "database table is locked: write conflict on index `{key}` modified by concurrent outside transaction"
                )));
            }
            // Cross-object schema dependency: index changes touch their owning table.
            if tx_changed {
                for owner in [base_i.map(|i| &i.table), work_i.map(|i| &i.table)]
                    .into_iter()
                    .flatten()
                {
                    if outside_changed_tables.contains(owner) {
                        return Err(SqlError::Query(format!(
                            "database table is locked: write conflict between index `{key}` and concurrent modification to table `{owner}`"
                        )));
                    }
                }
                tx_index_changes.push((key, work_i.cloned()));
            } else if outside_changed {
                for owner in [base_i.map(|i| &i.table), comm_i.map(|i| &i.table)]
                    .into_iter()
                    .flatten()
                {
                    if tx_changed_tables.contains(owner) {
                        return Err(SqlError::Query(format!(
                            "database table is locked: write conflict between table `{owner}` and concurrent index `{key}`"
                        )));
                    }
                }
            }
        }

        if tx_table_changes.is_empty() && tx_index_changes.is_empty() {
            return Ok(false);
        }

        // SSI read-set check: if this writing transaction read any table that an outside
        // writer modified since the snapshot, reject the commit to prevent write skew.
        if let Some(read_tables) = working.read_tables.borrow().as_ref() {
            for read_table in read_tables {
                if outside_changed_tables.contains(read_table) {
                    return Err(SqlError::Query(format!(
                        "database table is locked: write conflict on read dependency `{read_table}` modified by concurrent outside transaction"
                    )));
                }
            }
        }

        // Validate resulting catalog integrity before mutating committed state:
        // every surviving index must reference an existing table.
        let mut next_tables = self.data.tables.clone();
        for (key, maybe_table) in tx_table_changes {
            match maybe_table {
                Some(t) => {
                    next_tables.insert(key, t);
                }
                None => {
                    next_tables.remove(&key);
                }
            }
        }
        let mut next_indexes = self.data.indexes.clone();
        for (key, maybe_index) in tx_index_changes {
            match maybe_index {
                Some(i) => {
                    next_indexes.insert(key, i);
                }
                None => {
                    next_indexes.remove(&key);
                }
            }
        }
        for (idx_key, idx) in &next_indexes {
            if !next_tables.contains_key(&idx.table) {
                return Err(SqlError::Query(format!(
                    "database table is locked: index `{idx_key}` references missing table `{}`",
                    idx.table
                )));
            }
        }

        self.data.tables = next_tables;
        self.data.indexes = next_indexes;
        Ok(true)
    }

    pub(super) fn execute(&mut self, sql: &str, params: &[SqlValue]) -> Result<SqlQueryResult, SqlError> {
        let tokens = tokenize(sql)?;
        if tokens.is_empty() {
            return Ok(SqlQueryResult::default());
        }
        let mut p = Parser::new(&tokens, params);
        let res = self.exec_stmt(&mut p, sql)?;
        Ok(res)
    }

    fn exec_stmt(&mut self, p: &mut Parser<'_>, raw_sql: &str) -> Result<SqlQueryResult, SqlError> {
        let kw = p.peek_keyword().unwrap_or_default();
        match kw.as_str() {
            "BEGIN" => self.exec_begin(p),
            "COMMIT" | "END" => self.exec_commit(p),
            "ROLLBACK" => self.exec_rollback(p),
            "SAVEPOINT" => self.exec_savepoint(p),
            "RELEASE" => self.exec_release(p),
            "PRAGMA" => self.exec_pragma(p),
            "CREATE" => self.exec_create(p, raw_sql),
            "DROP" => self.exec_drop(p),
            "ALTER" => self.exec_alter(p),
            "INSERT" | "REPLACE" => self.exec_insert(p),
            "UPDATE" => self.exec_update(p),
            "DELETE" => self.exec_delete(p),
            "SELECT" | "WITH" | "VALUES" => self.exec_select_stmt(p),
            _ => Err(SqlError::Query(format!("unsupported SQL statement: {raw_sql}"))),
        }
    }

    fn exec_begin(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.next();
        if matches!(
            p.peek_keyword().as_deref(),
            Some("DEFERRED" | "IMMEDIATE" | "EXCLUSIVE")
        ) {
            p.next();
        }
        p.eat_keyword("TRANSACTION");
        if self.tx_snapshot.is_none() {
            self.tx_snapshot = Some(self.data.clone());
        }
        Ok(SqlQueryResult::default())
    }

    fn exec_commit(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.next();
        p.eat_keyword("TRANSACTION");
        self.tx_snapshot = None;
        self.savepoints.clear();
        Ok(SqlQueryResult::default())
    }

    fn exec_rollback(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.next();
        p.eat_keyword("TRANSACTION");
        if p.eat_keyword("TO") {
            p.eat_keyword("SAVEPOINT");
            let name = p.expect_ident()?.to_ascii_lowercase();
            if let Some(pos) = self.savepoints.iter().rposition(|(n, _)| *n == name) {
                self.data = self.savepoints[pos].1.clone();
                self.savepoints.truncate(pos + 1);
                return Ok(SqlQueryResult::default());
            }
            return Err(SqlError::Query(format!("no such savepoint: {name}")));
        }
        if let Some(snap) = self.tx_snapshot.take() {
            self.data = snap;
        }
        self.savepoints.clear();
        Ok(SqlQueryResult::default())
    }

    fn exec_savepoint(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.next();
        let name = p.expect_ident()?.to_ascii_lowercase();
        self.savepoints.push((name, self.data.clone()));
        Ok(SqlQueryResult::default())
    }

    fn exec_release(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.next();
        p.eat_keyword("SAVEPOINT");
        let name = p.expect_ident()?.to_ascii_lowercase();
        if let Some(pos) = self.savepoints.iter().rposition(|(n, _)| *n == name) {
            self.savepoints.truncate(pos);
            return Ok(SqlQueryResult::default());
        }
        Err(SqlError::Query(format!("no such savepoint: {name}")))
    }

    fn exec_pragma(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.next();
        let name = p.expect_ident()?.to_ascii_lowercase();
        if p.eat_punct("(") {
            let arg = p.expect_ident_or_string()?;
            p.expect_punct(")")?;
            let key = arg.to_ascii_lowercase();
            if name == "table_info" || name == "table_xinfo" {
                let Some(table) = self.data.tables.get(&key) else {
                    return Ok(SqlQueryResult {
                        columns: vec![
                            "cid".into(),
                            "name".into(),
                            "type".into(),
                            "notnull".into(),
                            "dflt_value".into(),
                            "pk".into(),
                        ],
                        rows: Vec::new(),
                        ..Default::default()
                    });
                };
                let rows = table
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(cid, col)| SqlRow {
                        values: vec![
                            SqlValue::Integer(cid as i64),
                            SqlValue::Text(col.name.clone()),
                            SqlValue::Text(col.col_type.clone()),
                            SqlValue::Integer(i64::from(col.not_null)),
                            col.default
                                .as_ref()
                                .map_or(SqlValue::Null, |v| SqlValue::Text(value_to_string(v))),
                            SqlValue::Integer(i64::from(col.primary_key)),
                        ],
                    })
                    .collect();
                return Ok(SqlQueryResult {
                    columns: vec![
                        "cid".into(),
                        "name".into(),
                        "type".into(),
                        "notnull".into(),
                        "dflt_value".into(),
                        "pk".into(),
                    ],
                    rows,
                    ..Default::default()
                });
            }
            if name == "index_list" {
                let rows = self
                    .data
                    .indexes
                    .values()
                    .filter(|idx| idx.table == key)
                    .enumerate()
                    .map(|(seq, idx)| SqlRow {
                        values: vec![
                            SqlValue::Integer(seq as i64),
                            SqlValue::Text(idx.name.clone()),
                            SqlValue::Integer(i64::from(idx.unique)),
                            SqlValue::Text("c".into()),
                            SqlValue::Integer(0),
                        ],
                    })
                    .collect();
                return Ok(SqlQueryResult {
                    columns: vec![
                        "seq".into(),
                        "name".into(),
                        "unique".into(),
                        "origin".into(),
                        "partial".into(),
                    ],
                    rows,
                    ..Default::default()
                });
            }
            if name == "index_info" {
                let rows = self
                    .data
                    .indexes
                    .get(&key)
                    .map(|idx| {
                        idx.columns
                            .iter()
                            .enumerate()
                            .map(|(seqno, cname)| SqlRow {
                                values: vec![
                                    SqlValue::Integer(seqno as i64),
                                    SqlValue::Integer(seqno as i64),
                                    SqlValue::Text(cname.clone()),
                                ],
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                return Ok(SqlQueryResult {
                    columns: vec!["seqno".into(), "cid".into(), "name".into()],
                    rows,
                    ..Default::default()
                });
            }
            return Ok(SqlQueryResult::default());
        }
        // PRAGMA key = value or PRAGMA key
        if name == "foreign_keys" {
            if p.eat_punct("=") {
                if let Some(tok) = p.next()
                    && self.tx_snapshot.is_none()
                    && self.savepoints.is_empty()
                {
                    self.foreign_keys = match tok {
                        Token::Ident(s) | Token::StringLit(s) => {
                            matches!(s.to_ascii_lowercase().as_str(), "on" | "true" | "yes" | "1")
                        }
                        Token::IntLit(n) => *n != 0,
                        _ => self.foreign_keys,
                    };
                }
                return Ok(SqlQueryResult::default());
            }
            return Ok(SqlQueryResult {
                columns: vec!["foreign_keys".into()],
                rows: vec![SqlRow {
                    values: vec![SqlValue::Integer(i64::from(self.foreign_keys))],
                }],
                ..Default::default()
            });
        }
        Ok(SqlQueryResult::default())
    }

    fn exec_create(&mut self, p: &mut Parser<'_>, raw_sql: &str) -> Result<SqlQueryResult, SqlError> {
        p.next(); // CREATE
        let unique = p.eat_keyword("UNIQUE");
        let _temp = p.eat_keyword("TEMP") || p.eat_keyword("TEMPORARY");
        let kind = p.expect_ident()?.to_ascii_uppercase();
        if kind == "INDEX" {
            let if_not_exists = eat_if_not_exists(p);
            let idx_name = parse_table_ref(p)?.name;
            let idx_key = idx_name.to_ascii_lowercase();
            p.expect_keyword("ON")?;
            let table_name = parse_table_ref(p)?.name.to_ascii_lowercase();
            p.expect_punct("(")?;
            let mut cols = Vec::new();
            while !p.eat_punct(")") {
                let col = p.expect_ident()?;
                // Skip optional ASC/DESC/COLLATE
                while !p.peek_punct(",") && !p.peek_punct(")") && !p.is_eof() {
                    p.next();
                }
                cols.push(col);
                p.eat_punct(",");
            }
            if self.data.indexes.contains_key(&idx_key) {
                if if_not_exists {
                    return Ok(SqlQueryResult::default());
                }
                return Err(SqlError::Query(format!("index {idx_name} already exists")));
            }
            if unique && let Some(table) = self.data.tables.get_mut(&table_name) {
                let col_indices: Vec<usize> = cols
                    .iter()
                    .filter_map(|c| table.columns.iter().position(|tc| tc.name.eq_ignore_ascii_case(c)))
                    .collect();
                if !col_indices.is_empty() {
                    table.unique_constraints.push(col_indices);
                }
            }
            self.data.indexes.insert(
                idx_key,
                IndexDef {
                    name: idx_name,
                    table: table_name,
                    columns: cols,
                    unique,
                    sql: raw_sql.trim().to_owned(),
                },
            );
            return Ok(SqlQueryResult::default());
        }

        if kind != "TABLE" {
            return Err(SqlError::Query(format!("unsupported CREATE {kind}")));
        }

        let if_not_exists = eat_if_not_exists(p);
        let table_name = parse_table_ref(p)?.name;
        let table_key = table_name.to_ascii_lowercase();
        if self.data.tables.contains_key(&table_key) {
            if if_not_exists {
                return Ok(SqlQueryResult::default());
            }
            return Err(SqlError::Query(format!("table {table_name} already exists")));
        }

        p.expect_punct("(")?;
        let mut columns = Vec::new();
        let mut unique_constraints = Vec::new();
        let mut primary_key_cols = Vec::new();

        while !p.eat_punct(")") && !p.is_eof() {
            let first = p.peek_keyword().unwrap_or_default();
            if matches!(
                first.as_str(),
                "PRIMARY" | "UNIQUE" | "FOREIGN" | "CHECK" | "CONSTRAINT"
            ) {
                if first == "CONSTRAINT" {
                    p.next();
                    let _cname = p.expect_ident()?;
                }
                let ckind = p.peek_keyword().unwrap_or_default();
                if ckind == "PRIMARY" {
                    p.next();
                    p.expect_keyword("KEY")?;
                    let names = parse_paren_idents(p)?;
                    for n in names {
                        if let Some(pos) = columns.iter().position(|c: &ColumnDef| c.name.eq_ignore_ascii_case(&n)) {
                            columns[pos].primary_key = true;
                            primary_key_cols.push(pos);
                        }
                    }
                    skip_to_comma_or_rparen(p);
                } else if ckind == "UNIQUE" {
                    p.next();
                    let names = parse_paren_idents(p)?;
                    let indices: Vec<usize> = names
                        .iter()
                        .filter_map(|n| columns.iter().position(|c: &ColumnDef| c.name.eq_ignore_ascii_case(n)))
                        .collect();
                    if !indices.is_empty() {
                        unique_constraints.push(indices);
                    }
                    skip_to_comma_or_rparen(p);
                } else {
                    skip_to_comma_or_rparen(p);
                }
            } else {
                let col = parse_column_def(p)?;
                let idx = columns.len();
                if col.primary_key {
                    primary_key_cols.push(idx);
                }
                if col.unique {
                    unique_constraints.push(vec![idx]);
                }
                columns.push(col);
            }
            p.eat_punct(",");
        }

        self.data.tables.insert(
            table_key,
            Table {
                name: table_name,
                sql: raw_sql.trim().to_owned(),
                columns,
                unique_constraints,
                primary_key_cols,
                rows: Vec::new(),
                next_rowid: 1,
            },
        );
        Ok(SqlQueryResult::default())
    }

    fn exec_drop(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.next(); // DROP
        let kind = p.expect_ident()?.to_ascii_uppercase();
        let if_exists = if p.eat_keyword("IF") {
            p.expect_keyword("EXISTS")?;
            true
        } else {
            false
        };
        let name = parse_table_ref(p)?.name;
        let key = name.to_ascii_lowercase();
        if kind == "TABLE" {
            if self.data.tables.remove(&key).is_none() && !if_exists {
                return Err(SqlError::Query(format!("no such table: {name}")));
            }
            self.data.indexes.retain(|_, idx| idx.table != key);
        } else if kind == "INDEX" && self.data.indexes.remove(&key).is_none() && !if_exists {
            return Err(SqlError::Query(format!("no such index: {name}")));
        }
        Ok(SqlQueryResult::default())
    }

    fn exec_alter(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.next(); // ALTER
        p.expect_keyword("TABLE")?;
        let table_name = parse_table_ref(p)?.name;
        let key = table_name.to_ascii_lowercase();
        let action = p.expect_ident()?.to_ascii_uppercase();
        match action.as_str() {
            "ADD" => {
                p.eat_keyword("COLUMN");
                let col = parse_column_def(p)?;
                let table = self
                    .data
                    .tables
                    .get_mut(&key)
                    .ok_or_else(|| SqlError::Query(format!("no such table: {table_name}")))?;
                let default_val = col.default.clone().unwrap_or(SqlValue::Null);
                let idx = table.columns.len();
                if col.unique {
                    table.unique_constraints.push(vec![idx]);
                }
                table.columns.push(col);
                for (_, row) in &mut table.rows {
                    row.push(default_val.clone());
                }
            }
            "RENAME" => {
                if p.eat_keyword("TO") {
                    let new_name = p.expect_ident()?;
                    let new_key = new_name.to_ascii_lowercase();
                    if !self.data.tables.contains_key(&key) {
                        return Err(SqlError::Query(format!("no such table: {table_name}")));
                    }
                    if new_key != key && self.data.tables.contains_key(&new_key) {
                        return Err(SqlError::Query(format!(
                            "there is already another table or index with this name: {new_name}"
                        )));
                    }
                    let mut table = self
                        .data
                        .tables
                        .remove(&key)
                        .ok_or_else(|| SqlError::Query(format!("no such table: {table_name}")))?;
                    table.name.clone_from(&new_name);
                    self.data.tables.insert(new_key, table);
                    for idx in self.data.indexes.values_mut() {
                        if idx.table.eq_ignore_ascii_case(&table_name) {
                            idx.table.clone_from(&new_name);
                        }
                    }
                } else {
                    p.eat_keyword("COLUMN");
                    let old_col = p.expect_ident()?;
                    p.expect_keyword("TO")?;
                    let new_col = p.expect_ident()?;
                    let table = self
                        .data
                        .tables
                        .get_mut(&key)
                        .ok_or_else(|| SqlError::Query(format!("no such table: {table_name}")))?;
                    let col = table
                        .columns
                        .iter_mut()
                        .find(|c| c.name.eq_ignore_ascii_case(&old_col))
                        .ok_or_else(|| SqlError::Query(format!("no such column: {old_col}")))?;
                    col.name = new_col;
                }
            }
            "DROP" => {
                p.eat_keyword("COLUMN");
                let col_name = p.expect_ident()?;
                let table = self
                    .data
                    .tables
                    .get_mut(&key)
                    .ok_or_else(|| SqlError::Query(format!("no such table: {table_name}")))?;
                let pos = table
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(&col_name))
                    .ok_or_else(|| SqlError::Query(format!("no such column: {col_name}")))?;
                if table.primary_key_cols.contains(&pos) || table.unique_constraints.iter().any(|u| u.contains(&pos)) {
                    return Err(SqlError::Query(format!(
                        "cannot drop column `{col_name}`: referenced by a PRIMARY KEY or UNIQUE constraint"
                    )));
                }
                table.columns.remove(pos);
                for idx in &mut table.primary_key_cols {
                    if *idx > pos {
                        *idx -= 1;
                    }
                }
                for ucols in &mut table.unique_constraints {
                    for idx in ucols {
                        if *idx > pos {
                            *idx -= 1;
                        }
                    }
                }
                for (_, row) in &mut table.rows {
                    row.remove(pos);
                }
            }
            _ => return Err(SqlError::Query(format!("unsupported ALTER TABLE {action}"))),
        }
        Ok(SqlQueryResult::default())
    }

    fn exec_insert(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        let is_replace = p.eat_keyword("REPLACE");
        let mut or_ignore = false;
        let mut or_replace = is_replace;
        if !is_replace {
            p.expect_keyword("INSERT")?;
            if p.eat_keyword("OR") {
                let mode = p.expect_ident()?.to_ascii_uppercase();
                match mode.as_str() {
                    "IGNORE" => or_ignore = true,
                    "REPLACE" => or_replace = true,
                    _ => {}
                }
            }
        }
        p.expect_keyword("INTO")?;
        let table_name = parse_table_ref(p)?.name;
        let table_key = table_name.to_ascii_lowercase();

        let target_cols = if p.peek_punct("(") {
            Some(parse_paren_idents(p)?)
        } else {
            None
        };

        let mut value_rows: Vec<Vec<Expr>> = Vec::new();
        if p.eat_keyword("DEFAULT") {
            p.expect_keyword("VALUES")?;
            value_rows.push(Vec::new());
        } else if p.eat_keyword("VALUES") {
            loop {
                p.expect_punct("(")?;
                let mut exprs = Vec::new();
                while !p.eat_punct(")") {
                    exprs.push(p.parse_expr()?);
                    p.eat_punct(",");
                }
                value_rows.push(exprs);
                if !p.eat_punct(",") {
                    break;
                }
            }
        } else if p.peek_keyword().as_deref() == Some("SELECT") {
            let sub = self.exec_select_stmt(p)?;
            for r in sub.rows {
                value_rows.push(r.values.into_iter().map(Expr::Literal).collect());
            }
        } else {
            return Err(SqlError::Query("expected VALUES or SELECT in INSERT".into()));
        }

        // Optional ON CONFLICT (...) DO NOTHING | DO UPDATE SET ...
        let mut on_conflict_ignore = or_ignore;
        let mut on_conflict_updates: Option<Vec<(String, Expr)>> = None;
        if p.eat_keyword("ON") {
            p.expect_keyword("CONFLICT")?;
            if p.peek_punct("(") {
                let _ = parse_paren_idents(p)?;
            }
            p.expect_keyword("DO")?;
            if p.eat_keyword("NOTHING") {
                on_conflict_ignore = true;
            } else if p.eat_keyword("UPDATE") {
                p.expect_keyword("SET")?;
                let mut assigns = Vec::new();
                loop {
                    let col = p.expect_ident()?;
                    p.expect_punct("=")?;
                    let expr = p.parse_expr()?;
                    assigns.push((col, expr));
                    if !p.eat_punct(",") {
                        break;
                    }
                }
                on_conflict_updates = Some(assigns);
            }
        }

        let returning = if p.eat_keyword("RETURNING") {
            Some(parse_select_items(p)?)
        } else {
            None
        };

        // Resolve expressions before mutating table
        let empty_ctx = EvalCtx::empty(self);
        let mut eval_rows = Vec::with_capacity(value_rows.len());
        for expr_row in value_rows {
            let mut vals = Vec::with_capacity(expr_row.len());
            for e in expr_row {
                vals.push(eval_expr(&e, &empty_ctx)?);
            }
            eval_rows.push(vals);
        }

        enum InsertUndo {
            PopAppended,
            RestoreRemoved(usize, (i64, Vec<SqlValue>)),
            RestoreUpdated(usize, Vec<SqlValue>),
        }

        let table = self
            .data
            .tables
            .get_mut(&table_key)
            .ok_or_else(|| SqlError::Query(format!("no such table: {table_name}")))?;

        let col_indices: Vec<usize> = match &target_cols {
            Some(names) => {
                let mut idxs = Vec::with_capacity(names.len());
                for name in names {
                    let pos = table
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(name))
                        .ok_or_else(|| SqlError::Query(format!("table {table_name} has no column named {name}")))?;
                    idxs.push(pos);
                }
                idxs
            }
            None => (0..table.columns.len()).collect(),
        };

        let saved_next_rowid = table.next_rowid;
        let mut undo_ops: Vec<InsertUndo> = Vec::new();
        let mut rows_affected = 0u64;
        let mut last_rowid = self.last_insert_rowid;
        let mut inserted_rows: Vec<(i64, i64, Vec<SqlValue>)> = Vec::new();

        let rollback_insert = |table: &mut Table, saved_next_rowid: i64, undo_ops: Vec<InsertUndo>| {
            table.next_rowid = saved_next_rowid;
            for op in undo_ops.into_iter().rev() {
                match op {
                    InsertUndo::PopAppended => {
                        table.rows.pop();
                    }
                    InsertUndo::RestoreRemoved(idx, entry) => {
                        table.rows.insert(idx, entry);
                    }
                    InsertUndo::RestoreUpdated(idx, prev) => {
                        table.rows[idx].1 = prev;
                    }
                }
            }
        };

        for vals in eval_rows {
            let mut row: Vec<SqlValue> = table
                .columns
                .iter()
                .map(|c| c.default.clone().unwrap_or(SqlValue::Null))
                .collect();

            for (i, val) in vals.into_iter().enumerate() {
                if let Some(&col_idx) = col_indices.get(i) {
                    row[col_idx] = val;
                }
            }

            // Determine rowid / integer primary key
            let int_pk = if table.primary_key_cols.len() == 1 {
                let pk_idx = table.primary_key_cols[0];
                let col = &table.columns[pk_idx];
                if col.col_type.to_ascii_uppercase().contains("INT") || col.autoincrement {
                    Some(pk_idx)
                } else {
                    None
                }
            } else {
                None
            };

            let rowid = if let Some(pk_idx) = int_pk {
                match row[pk_idx] {
                    SqlValue::Null => {
                        let id = table.next_rowid;
                        table.next_rowid += 1;
                        row[pk_idx] = SqlValue::Integer(id);
                        id
                    }
                    SqlValue::Integer(id) => {
                        if id >= table.next_rowid {
                            table.next_rowid = id + 1;
                        }
                        id
                    }
                    _ => {
                        let id = table.next_rowid;
                        table.next_rowid += 1;
                        id
                    }
                }
            } else {
                let id = table.next_rowid;
                table.next_rowid += 1;
                id
            };

            // Check NOT NULL constraints
            for (idx, col) in table.columns.iter().enumerate() {
                if col.not_null && !col.primary_key && matches!(row[idx], SqlValue::Null) {
                    let err = SqlError::Query(format!("NOT NULL constraint failed: {}.{}", table.name, col.name));
                    rollback_insert(table, saved_next_rowid, undo_ops);
                    return Err(err);
                }
            }

            // Check PRIMARY KEY and UNIQUE constraints
            let conflict_pos = find_conflict(table, &row);
            if let Some(existing_idx) = conflict_pos {
                if on_conflict_ignore {
                    continue;
                }
                if or_replace {
                    let removed = table.rows.remove(existing_idx);
                    undo_ops.push(InsertUndo::RestoreRemoved(existing_idx, removed));
                } else if let Some(ref assigns) = on_conflict_updates {
                    let excluded_cols: Vec<String> = table.columns.iter().map(|c| c.name.clone()).collect();
                    let existing_row = table.rows[existing_idx].1.clone();
                    let mut updated = existing_row.clone();
                    for (cname, expr) in assigns {
                        let Some(cpos) = table.columns.iter().position(|c| c.name.eq_ignore_ascii_case(cname)) else {
                            rollback_insert(table, saved_next_rowid, undo_ops);
                            return Err(SqlError::Query(format!("no such column: {cname}")));
                        };
                        let val = match eval_upsert_expr(expr, &excluded_cols, &existing_row, &row) {
                            Ok(v) => v,
                            Err(err) => {
                                rollback_insert(table, saved_next_rowid, undo_ops);
                                return Err(err);
                            }
                        };
                        updated[cpos] = val;
                    }
                    let rid = table.rows[existing_idx].0;
                    let prev = std::mem::replace(&mut table.rows[existing_idx].1, updated.clone());
                    undo_ops.push(InsertUndo::RestoreUpdated(existing_idx, prev));
                    inserted_rows.push((rid, last_rowid, updated));
                    rows_affected += 1;
                    continue;
                } else {
                    let err = SqlError::Query(format!("UNIQUE constraint failed: {}", table.name));
                    rollback_insert(table, saved_next_rowid, undo_ops);
                    return Err(err);
                }
            }

            table.rows.push((rowid, row.clone()));
            undo_ops.push(InsertUndo::PopAppended);
            last_rowid = rowid;
            inserted_rows.push((rowid, last_rowid, row));
            rows_affected += 1;
        }

        let col_names: Vec<String> = table.columns.iter().map(|c| c.name.clone()).collect();

        let (columns, rows) = if let Some(items) = returning {
            match project_insert_returning(self, &table_name, &col_names, &inserted_rows, &items) {
                Ok(res) => res,
                Err(err) => {
                    if let Some(table) = self.data.tables.get_mut(&table_key) {
                        rollback_insert(table, saved_next_rowid, undo_ops);
                    }
                    return Err(err);
                }
            }
        } else {
            (Vec::new(), Vec::new())
        };

        self.last_insert_rowid = last_rowid;
        self.last_changes = rows_affected;

        Ok(SqlQueryResult {
            columns,
            rows,
            rows_affected,
            last_insert_rowid: Some(last_rowid),
        })
    }

    fn exec_update(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.expect_keyword("UPDATE")?;
        let table_name = parse_table_ref(p)?.name;
        let table_key = table_name.to_ascii_lowercase();
        let alias = if p.eat_keyword("AS") {
            Some(p.expect_ident()?)
        } else if p.peek_keyword().as_deref() != Some("SET") {
            Some(p.expect_ident()?)
        } else {
            None
        };
        p.expect_keyword("SET")?;
        let mut assigns = Vec::new();
        loop {
            let col = p.expect_ident()?;
            p.expect_punct("=")?;
            let expr = p.parse_expr()?;
            assigns.push((col, expr));
            if !p.eat_punct(",") {
                break;
            }
        }
        let where_expr = if p.eat_keyword("WHERE") {
            Some(p.parse_expr()?)
        } else {
            None
        };
        let returning = if p.eat_keyword("RETURNING") {
            Some(parse_select_items(p)?)
        } else {
            None
        };

        let table_clone = self
            .data
            .tables
            .get(&table_key)
            .ok_or_else(|| SqlError::Query(format!("no such table: {table_name}")))?
            .clone();

        let col_names: Vec<String> = table_clone.columns.iter().map(|c| c.name.clone()).collect();
        let mut updates = Vec::new();
        for (row_idx, (rowid, row_vals)) in table_clone.rows.iter().enumerate() {
            let ctx = EvalCtx::single(
                self,
                alias.as_deref().unwrap_or(&table_clone.name),
                &col_names,
                *rowid,
                row_vals,
            );
            let matched = match &where_expr {
                Some(expr) => is_truthy(&eval_expr(expr, &ctx)?),
                None => true,
            };
            if matched {
                let mut new_row = row_vals.clone();
                for (cname, expr) in &assigns {
                    let pos = table_clone
                        .columns
                        .iter()
                        .position(|c| c.name.eq_ignore_ascii_case(cname))
                        .ok_or_else(|| SqlError::Query(format!("no such column: {cname}")))?;
                    new_row[pos] = eval_expr(expr, &ctx)?;
                }
                updates.push((row_idx, *rowid, new_row));
            }
        }

        let mut assigned_cols: HashSet<usize> = HashSet::with_capacity(assigns.len());
        for (cname, _) in &assigns {
            let pos = table_clone
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(cname))
                .ok_or_else(|| SqlError::Query(format!("no such column: {cname}")))?;
            assigned_cols.insert(pos);
        }

        let int_pk_col = if table_clone.primary_key_cols.len() == 1 {
            let pk_idx = table_clone.primary_key_cols[0];
            let col = &table_clone.columns[pk_idx];
            if col.col_type.to_ascii_uppercase().contains("INT") || col.autoincrement {
                Some(pk_idx)
            } else {
                None
            }
        } else {
            None
        };

        let mut working = table_clone;
        let rows_affected = updates.len() as u64;
        let mut returned_rows = Vec::with_capacity(updates.len());
        for (row_idx, rowid, new_row) in updates {
            for &idx in &assigned_cols {
                let col = &working.columns[idx];
                if (col.not_null || int_pk_col == Some(idx)) && matches!(new_row[idx], SqlValue::Null) {
                    return Err(SqlError::Query(format!(
                        "NOT NULL constraint failed: {}.{}",
                        working.name, col.name
                    )));
                }
            }
            working.rows[row_idx].1 = new_row.clone();
            returned_rows.push((rowid, new_row));
        }

        // Validate only PRIMARY KEY / UNIQUE constraints whose columns were modified (O(N) per constraint).
        if !working.primary_key_cols.is_empty() && working.primary_key_cols.iter().any(|c| assigned_cols.contains(c)) {
            validate_unique_key_set(&working, &working.primary_key_cols)?;
        }
        for ucols in &working.unique_constraints {
            if ucols.iter().any(|c| assigned_cols.contains(c)) {
                validate_unique_key_set(&working, ucols)?;
            }
        }

        let (columns, rows) = if let Some(items) = returning {
            project_returning(self, &table_name, &col_names, &returned_rows, &items)?
        } else {
            (Vec::new(), Vec::new())
        };

        self.data.tables.insert(table_key, working);
        self.last_changes = rows_affected;

        Ok(SqlQueryResult {
            columns,
            rows,
            rows_affected,
            last_insert_rowid: None,
        })
    }

    fn exec_delete(&mut self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.expect_keyword("DELETE")?;
        p.expect_keyword("FROM")?;
        let table_name = parse_table_ref(p)?.name;
        let table_key = table_name.to_ascii_lowercase();
        let alias = if p.eat_keyword("AS") {
            Some(p.expect_ident()?)
        } else if !p.is_eof()
            && !matches!(
                p.peek_keyword().as_deref(),
                Some("WHERE" | "RETURNING" | "ORDER" | "LIMIT")
            )
            && !p.peek_punct(";")
        {
            Some(p.expect_ident()?)
        } else {
            None
        };
        let where_expr = if p.eat_keyword("WHERE") {
            Some(p.parse_expr()?)
        } else {
            None
        };
        let returning = if p.eat_keyword("RETURNING") {
            Some(parse_select_items(p)?)
        } else {
            None
        };

        let table_clone = self
            .data
            .tables
            .get(&table_key)
            .ok_or_else(|| SqlError::Query(format!("no such table: {table_name}")))?
            .clone();

        let col_names: Vec<String> = table_clone.columns.iter().map(|c| c.name.clone()).collect();
        let mut keep = Vec::new();
        let mut deleted = Vec::new();

        for (rowid, row_vals) in &table_clone.rows {
            let ctx = EvalCtx::single(
                self,
                alias.as_deref().unwrap_or(&table_clone.name),
                &col_names,
                *rowid,
                row_vals,
            );
            let matched = match &where_expr {
                Some(expr) => is_truthy(&eval_expr(expr, &ctx)?),
                None => true,
            };
            if matched {
                deleted.push((*rowid, row_vals.clone()));
            } else {
                keep.push((*rowid, row_vals.clone()));
            }
        }

        let rows_affected = deleted.len() as u64;
        let (columns, rows) = if let Some(items) = returning {
            project_returning(self, &table_name, &col_names, &deleted, &items)?
        } else {
            (Vec::new(), Vec::new())
        };

        self.data.tables.get_mut(&table_key).expect("table verified above").rows = keep;
        self.last_changes = rows_affected;

        Ok(SqlQueryResult {
            columns,
            rows,
            rows_affected,
            last_insert_rowid: None,
        })
    }

    fn exec_select_stmt(&self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        if p.eat_keyword("WITH") {
            p.eat_keyword("RECURSIVE");
            let mut temp_db = self.clone();
            loop {
                let cte_name = p.expect_ident()?;
                let alias_cols = if p.peek_punct("(") {
                    Some(parse_paren_idents(p)?)
                } else {
                    None
                };
                p.expect_keyword("AS")?;
                p.eat_keyword("NOT");
                p.eat_keyword("MATERIALIZED");
                p.expect_punct("(")?;
                let cte_res = temp_db.exec_select_stmt(p)?;
                p.expect_punct(")")?;
                let col_names = match alias_cols {
                    Some(cols) => {
                        if cols.len() != cte_res.columns.len() {
                            return Err(SqlError::Query(format!(
                                "table {cte_name} has {} values for {} columns",
                                cte_res.columns.len(),
                                cols.len()
                            )));
                        }
                        cols
                    }
                    None => cte_res.columns,
                };
                let columns = col_names
                    .into_iter()
                    .map(|name| ColumnDef {
                        name,
                        col_type: "TEXT".to_owned(),
                        not_null: false,
                        primary_key: false,
                        unique: false,
                        autoincrement: false,
                        default: None,
                    })
                    .collect();
                let rows = cte_res
                    .rows
                    .into_iter()
                    .enumerate()
                    .map(|(i, r)| ((i + 1) as i64, r.values))
                    .collect();
                let next_rowid = 1;
                temp_db.cte_tables.insert(
                    cte_name.to_ascii_lowercase(),
                    Table {
                        name: cte_name,
                        sql: String::new(),
                        columns,
                        unique_constraints: Vec::new(),
                        primary_key_cols: Vec::new(),
                        rows,
                        next_rowid,
                    },
                );
                if !p.eat_punct(",") {
                    break;
                }
            }
            let res = temp_db.exec_select_stmt(p);
            if let (Some(dst), Some(src)) = (self.read_tables.borrow_mut().as_mut(), temp_db.read_tables.into_inner()) {
                dst.extend(src);
            }
            return res;
        }

        let mut left = self.exec_select_core(p)?;
        while p.eat_keyword("UNION") {
            let all = p.eat_keyword("ALL");
            let right = self.exec_select_core(p)?;
            for row in right.rows {
                if all || !left.rows.contains(&row) {
                    left.rows.push(row);
                }
            }
        }
        Ok(left)
    }

    fn exec_select_core(&self, p: &mut Parser<'_>) -> Result<SqlQueryResult, SqlError> {
        p.expect_keyword("SELECT")?;
        let distinct = p.eat_keyword("DISTINCT");
        p.eat_keyword("ALL");

        let select_items = parse_select_items(p)?;

        // FROM + JOINs
        let mut combined_cols: Vec<(String, String)> = Vec::new(); // (table_alias, col_name)
        let mut combined_rows: Vec<(Option<i64>, Vec<SqlValue>)> = Vec::new();

        if p.eat_keyword("FROM") {
            let (base_alias, base_cols, base_rows) = self.read_table_source(p)?;
            for col in &base_cols {
                combined_cols.push((base_alias.clone(), col.clone()));
            }
            combined_rows = base_rows;

            loop {
                let join_kind = if p.eat_keyword("INNER") {
                    p.expect_keyword("JOIN")?;
                    Some(JoinKind::Inner)
                } else if p.eat_keyword("LEFT") {
                    p.eat_keyword("OUTER");
                    p.expect_keyword("JOIN")?;
                    Some(JoinKind::Left)
                } else if p.eat_keyword("CROSS") {
                    p.expect_keyword("JOIN")?;
                    Some(JoinKind::Cross)
                } else if p.eat_keyword("JOIN") {
                    Some(JoinKind::Inner)
                } else if p.eat_punct(",") {
                    Some(JoinKind::Cross)
                } else {
                    None
                };

                let Some(kind) = join_kind else {
                    break;
                };

                let (r_alias, r_cols, r_rows) = self.read_table_source(p)?;
                let on_expr = if p.eat_keyword("ON") {
                    Some(p.parse_expr()?)
                } else {
                    None
                };

                let left_width = combined_cols.len();
                for col in &r_cols {
                    combined_cols.push((r_alias.clone(), col.clone()));
                }

                let mut next_rows = Vec::new();
                for (l_rowid, l_vals) in &combined_rows {
                    let mut matched_any = false;
                    for (_, r_vals) in &r_rows {
                        let mut merged = Vec::with_capacity(left_width + r_cols.len());
                        merged.extend_from_slice(l_vals);
                        merged.extend_from_slice(r_vals);
                        let matched = match &on_expr {
                            Some(expr) => {
                                let ctx = EvalCtx::multi(self, &combined_cols, *l_rowid, &merged);
                                is_truthy(&eval_expr(expr, &ctx)?)
                            }
                            None => true,
                        };
                        if matched {
                            matched_any = true;
                            next_rows.push((*l_rowid, merged));
                        }
                    }
                    if !matched_any && matches!(kind, JoinKind::Left) {
                        let mut merged = Vec::with_capacity(left_width + r_cols.len());
                        merged.extend_from_slice(l_vals);
                        merged.extend(std::iter::repeat_n(SqlValue::Null, r_cols.len()));
                        next_rows.push((*l_rowid, merged));
                    }
                }
                combined_rows = next_rows;
            }
        } else {
            // SELECT without FROM produces 1 synthetic row
            combined_rows.push((None, Vec::new()));
        }

        // WHERE
        if p.eat_keyword("WHERE") {
            let where_expr = p.parse_expr()?;
            let mut filtered = Vec::new();
            for (rowid, vals) in combined_rows {
                let ctx = EvalCtx::multi(self, &combined_cols, rowid, &vals);
                if is_truthy(&eval_expr(&where_expr, &ctx)?) {
                    filtered.push((rowid, vals));
                }
            }
            combined_rows = filtered;
        }

        // GROUP BY
        let group_by = if p.eat_keyword("GROUP") {
            p.expect_keyword("BY")?;
            let mut exprs = Vec::new();
            loop {
                exprs.push(p.parse_expr()?);
                if !p.eat_punct(",") {
                    break;
                }
            }
            Some(exprs)
        } else {
            None
        };

        let having = if p.eat_keyword("HAVING") {
            Some(p.parse_expr()?)
        } else {
            None
        };

        // ORDER BY
        let order_by = if p.eat_keyword("ORDER") {
            p.expect_keyword("BY")?;
            let mut orders = Vec::new();
            loop {
                let expr = p.parse_expr()?;
                let desc = if p.eat_keyword("DESC") {
                    true
                } else {
                    p.eat_keyword("ASC");
                    false
                };
                if p.eat_keyword("NULLS") {
                    let _ = p.eat_keyword("FIRST") || p.eat_keyword("LAST");
                }
                orders.push((expr, desc));
                if !p.eat_punct(",") {
                    break;
                }
            }
            orders
        } else {
            Vec::new()
        };

        // LIMIT / OFFSET
        let limit = if p.eat_keyword("LIMIT") {
            let e = p.parse_expr()?;
            let ctx = EvalCtx::empty(self);
            Some(value_to_i64(&eval_expr(&e, &ctx)?)?)
        } else {
            None
        };
        let offset = if p.eat_keyword("OFFSET") {
            let e = p.parse_expr()?;
            let ctx = EvalCtx::empty(self);
            Some(value_to_i64(&eval_expr(&e, &ctx)?)?)
        } else {
            None
        };

        // Determine if this is an aggregate query
        let has_agg = group_by.is_some()
            || select_items.iter().any(|item| match item {
                SelectItem::Expr { expr, .. } => expr_contains_aggregate(expr),
                _ => false,
            });

        let (out_columns, mut out_rows_with_keys): (Vec<String>, Vec<(Vec<SqlValue>, Vec<SqlValue>)>) = if has_agg {
            self.eval_grouped(
                &select_items,
                &combined_cols,
                &combined_rows,
                group_by.as_deref(),
                having.as_ref(),
                &order_by,
            )?
        } else {
            let mut cols_resolved = None;
            let mut rows_out = Vec::new();
            for (rowid, vals) in &combined_rows {
                let ctx = EvalCtx::multi(self, &combined_cols, *rowid, vals);
                let (names, row_vals) = project_select_items(&select_items, &combined_cols, &ctx)?;
                if cols_resolved.is_none() {
                    cols_resolved = Some(names);
                }
                let mut sort_keys = Vec::with_capacity(order_by.len());
                for (ord_expr, _) in &order_by {
                    let key = eval_order_expr(ord_expr, &ctx, cols_resolved.as_deref().unwrap_or(&[]), &row_vals)?;
                    sort_keys.push(key);
                }
                rows_out.push((row_vals, sort_keys));
            }
            let cols = cols_resolved.unwrap_or_else(|| infer_select_column_names(&select_items, &combined_cols));
            (cols, rows_out)
        };

        if !order_by.is_empty() {
            out_rows_with_keys.sort_by(|(_, a), (_, b)| {
                for (i, (_, desc)) in order_by.iter().enumerate() {
                    let ord = compare_sql_values(&a[i], &b[i]);
                    let ord = if *desc { ord.reverse() } else { ord };
                    if ord != Ordering::Equal {
                        return ord;
                    }
                }
                Ordering::Equal
            });
        }

        let mut rows: Vec<SqlRow> = Vec::with_capacity(out_rows_with_keys.len());
        for (vals, _) in out_rows_with_keys {
            let row = SqlRow { values: vals };
            if !distinct || !rows.contains(&row) {
                rows.push(row);
            }
        }

        if let Some(off) = offset {
            let off = off.max(0) as usize;
            if off >= rows.len() {
                rows.clear();
            } else {
                rows.drain(0..off);
            }
        }
        if let Some(lim) = limit
            && lim >= 0
        {
            rows.truncate(lim as usize);
        }

        Ok(SqlQueryResult {
            columns: out_columns,
            rows,
            rows_affected: 0,
            last_insert_rowid: None,
        })
    }

    fn eval_grouped(
        &self,
        select_items: &[SelectItem],
        combined_cols: &[(String, String)],
        combined_rows: &[(Option<i64>, Vec<SqlValue>)],
        group_by: Option<&[Expr]>,
        having: Option<&Expr>,
        order_by: &[(Expr, bool)],
    ) -> Result<(Vec<String>, Vec<(Vec<SqlValue>, Vec<SqlValue>)>), SqlError> {
        let mut groups: Vec<(Vec<String>, Vec<(Option<i64>, Vec<SqlValue>)>)> = Vec::new();
        let mut group_map: HashMap<Vec<String>, usize> = HashMap::new();

        if let Some(gb_exprs) = group_by {
            for (rowid, vals) in combined_rows {
                let ctx = EvalCtx::multi(self, combined_cols, *rowid, vals);
                let mut key = Vec::with_capacity(gb_exprs.len());
                for e in gb_exprs {
                    key.push(value_key(&eval_expr(e, &ctx)?));
                }
                if let Some(&idx) = group_map.get(&key) {
                    groups[idx].1.push((*rowid, vals.clone()));
                } else {
                    let idx = groups.len();
                    group_map.insert(key.clone(), idx);
                    groups.push((key, vec![(*rowid, vals.clone())]));
                }
            }
        } else {
            // Single implicit group for aggregate queries without GROUP BY
            groups.push((Vec::new(), combined_rows.to_vec()));
        }

        let cols = infer_select_column_names(select_items, combined_cols);
        let mut out = Vec::new();

        for (_, group_rows) in groups {
            if let Some(having_expr) = having {
                let hval = eval_group_expr(having_expr, self, combined_cols, &group_rows)?;
                if !is_truthy(&hval) {
                    continue;
                }
            }
            let mut row_vals = Vec::new();
            for item in select_items {
                match item {
                    SelectItem::Expr { expr, .. } => {
                        row_vals.push(eval_group_expr(expr, self, combined_cols, &group_rows)?);
                    }
                    SelectItem::Wildcard | SelectItem::TableWildcard(_) => {
                        if let Some((_, first)) = group_rows.first() {
                            row_vals.extend(first.clone());
                        }
                    }
                }
            }
            let mut sort_keys = Vec::with_capacity(order_by.len());
            for (ord_expr, _) in order_by {
                if let Expr::Ident(name) = ord_expr
                    && let Some(pos) = cols.iter().position(|c| c.eq_ignore_ascii_case(name))
                {
                    sort_keys.push(row_vals[pos].clone());
                    continue;
                }
                sort_keys.push(eval_group_expr(ord_expr, self, combined_cols, &group_rows)?);
            }
            out.push((row_vals, sort_keys));
        }

        Ok((cols, out))
    }

    fn read_table_source(
        &self,
        p: &mut Parser<'_>,
    ) -> Result<(String, Vec<String>, Vec<(Option<i64>, Vec<SqlValue>)>), SqlError> {
        if p.eat_punct("(") {
            let sub = self.exec_select_stmt(p)?;
            p.expect_punct(")")?;
            let alias = if p.eat_keyword("AS") {
                p.expect_ident()?
            } else if !p.is_eof() && is_alias_start(p) {
                p.expect_ident()?
            } else {
                String::new()
            };
            let rows = sub.rows.into_iter().map(|r| (None, r.values)).collect();
            return Ok((alias, sub.columns, rows));
        }

        let table_ref = parse_table_ref(p)?;
        let table_name = table_ref.name;
        let table_key = table_name.to_ascii_lowercase();
        let alias = if p.eat_keyword("AS") {
            p.expect_ident()?
        } else if !p.is_eof() && is_alias_start(p) {
            p.expect_ident()?
        } else {
            table_name.clone()
        };

        // Unqualified names resolve CTEs first; schema-qualified names (`main.t`) never match CTEs.
        if table_ref.schema.is_none()
            && let Some(cte) = self.cte_tables.get(&table_key)
        {
            let cols: Vec<String> = cte.columns.iter().map(|c| c.name.clone()).collect();
            let rows = cte.rows.iter().map(|(rid, vals)| (Some(*rid), vals.clone())).collect();
            return Ok((alias, cols, rows));
        }

        if table_key == "sqlite_master" || table_key == "sqlite_schema" {
            let cols = vec![
                "type".into(),
                "name".into(),
                "tbl_name".into(),
                "rootpage".into(),
                "sql".into(),
            ];
            let mut rows = Vec::new();
            for table in self.data.tables.values() {
                rows.push((
                    None,
                    vec![
                        SqlValue::Text("table".into()),
                        SqlValue::Text(table.name.clone()),
                        SqlValue::Text(table.name.clone()),
                        SqlValue::Integer(2),
                        SqlValue::Text(table.sql.clone()),
                    ],
                ));
            }
            for idx in self.data.indexes.values() {
                rows.push((
                    None,
                    vec![
                        SqlValue::Text("index".into()),
                        SqlValue::Text(idx.name.clone()),
                        SqlValue::Text(idx.table.clone()),
                        SqlValue::Integer(3),
                        SqlValue::Text(idx.sql.clone()),
                    ],
                ));
            }
            return Ok((alias, cols, rows));
        }

        let table = self
            .data
            .tables
            .get(&table_key)
            .ok_or_else(|| SqlError::Query(format!("no such table: {table_name}")))?;
        if let Some(tracked) = self.read_tables.borrow_mut().as_mut() {
            tracked.insert(table_key);
        }
        let cols: Vec<String> = table.columns.iter().map(|c| c.name.clone()).collect();
        let rows: Vec<(Option<i64>, Vec<SqlValue>)> = table
            .rows
            .iter()
            .map(|(rid, vals)| (Some(*rid), vals.clone()))
            .collect();
        Ok((alias, cols, rows))
    }
}

#[derive(Clone, Copy)]
enum JoinKind {
    Inner,
    Left,
    Cross,
}

fn is_alias_start(p: &Parser<'_>) -> bool {
    let Some(kw) = p.peek_keyword() else {
        return matches!(p.peek(), Some(Token::QuotedIdent(_)));
    };
    !matches!(
        kw.as_str(),
        "WHERE"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "ON"
            | "GROUP"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "UNION"
            | "SET"
            | "RETURNING"
    )
}

fn find_conflict(table: &Table, new_row: &[SqlValue]) -> Option<usize> {
    if !table.primary_key_cols.is_empty() {
        for (idx, (_, existing)) in table.rows.iter().enumerate() {
            let all_match = table
                .primary_key_cols
                .iter()
                .all(|&c| !matches!(new_row[c], SqlValue::Null) && existing[c] == new_row[c]);
            if all_match {
                return Some(idx);
            }
        }
    }
    for ucols in &table.unique_constraints {
        for (idx, (_, existing)) in table.rows.iter().enumerate() {
            let all_match = ucols
                .iter()
                .all(|&c| !matches!(new_row[c], SqlValue::Null) && existing[c] == new_row[c]);
            if all_match {
                return Some(idx);
            }
        }
    }
    None
}

fn eval_upsert_expr(
    expr: &Expr,
    cols: &[String],
    existing: &[SqlValue],
    excluded: &[SqlValue],
) -> Result<SqlValue, SqlError> {
    match expr {
        Expr::Qualified(tbl, col) if tbl.eq_ignore_ascii_case("excluded") => {
            let pos = cols
                .iter()
                .position(|c| c.eq_ignore_ascii_case(col))
                .ok_or_else(|| SqlError::Query(format!("no such column: excluded.{col}")))?;
            Ok(excluded[pos].clone())
        }
        Expr::Ident(col) => {
            let pos = cols
                .iter()
                .position(|c| c.eq_ignore_ascii_case(col))
                .ok_or_else(|| SqlError::Query(format!("no such column: {col}")))?;
            Ok(existing[pos].clone())
        }
        Expr::Literal(v) => Ok(v.clone()),
        _ => Ok(SqlValue::Null),
    }
}

fn project_insert_returning(
    db: &mut Database,
    table_name: &str,
    col_names: &[String],
    rows: &[(i64, i64, Vec<SqlValue>)],
    items: &[SelectItem],
) -> Result<(Vec<String>, Vec<SqlRow>), SqlError> {
    let prev_rowid = db.last_insert_rowid;
    let combined_cols: Vec<(String, String)> = col_names.iter().map(|c| (table_name.to_owned(), c.clone())).collect();
    let mut out_cols = None;
    let mut out_rows = Vec::with_capacity(rows.len());
    for (rowid, visible_last_insert_rowid, vals) in rows {
        db.last_insert_rowid = *visible_last_insert_rowid;
        let ctx = EvalCtx::multi(db, &combined_cols, Some(*rowid), vals);
        let (names, projected) = match project_select_items(items, &combined_cols, &ctx) {
            Ok(res) => res,
            Err(err) => {
                db.last_insert_rowid = prev_rowid;
                return Err(err);
            }
        };
        if out_cols.is_none() {
            out_cols = Some(names);
        }
        out_rows.push(SqlRow { values: projected });
    }
    db.last_insert_rowid = prev_rowid;
    let cols = out_cols.unwrap_or_else(|| infer_select_column_names(items, &combined_cols));
    Ok((cols, out_rows))
}

fn project_returning(
    db: &Database,
    table_name: &str,
    col_names: &[String],
    rows: &[(i64, Vec<SqlValue>)],
    items: &[SelectItem],
) -> Result<(Vec<String>, Vec<SqlRow>), SqlError> {
    let combined_cols: Vec<(String, String)> = col_names.iter().map(|c| (table_name.to_owned(), c.clone())).collect();
    let mut out_cols = None;
    let mut out_rows = Vec::with_capacity(rows.len());
    for (rowid, vals) in rows {
        let ctx = EvalCtx::multi(db, &combined_cols, Some(*rowid), vals);
        let (names, projected) = project_select_items(items, &combined_cols, &ctx)?;
        if out_cols.is_none() {
            out_cols = Some(names);
        }
        out_rows.push(SqlRow { values: projected });
    }
    let cols = out_cols.unwrap_or_else(|| infer_select_column_names(items, &combined_cols));
    Ok((cols, out_rows))
}

fn project_select_items(
    items: &[SelectItem],
    combined_cols: &[(String, String)],
    ctx: &EvalCtx<'_>,
) -> Result<(Vec<String>, Vec<SqlValue>), SqlError> {
    let mut names = Vec::new();
    let mut values = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard => {
                for (i, (_, cname)) in combined_cols.iter().enumerate() {
                    names.push(cname.clone());
                    values.push(ctx.row.get(i).cloned().unwrap_or(SqlValue::Null));
                }
            }
            SelectItem::TableWildcard(tbl) => {
                for (i, (tname, cname)) in combined_cols.iter().enumerate() {
                    if tname.eq_ignore_ascii_case(tbl) {
                        names.push(cname.clone());
                        values.push(ctx.row.get(i).cloned().unwrap_or(SqlValue::Null));
                    }
                }
            }
            SelectItem::Expr { expr, alias } => {
                let name = alias.clone().unwrap_or_else(|| default_expr_name(expr));
                names.push(name);
                values.push(eval_expr(expr, ctx)?);
            }
        }
    }
    Ok((names, values))
}

fn infer_select_column_names(items: &[SelectItem], combined_cols: &[(String, String)]) -> Vec<String> {
    let mut names = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard => {
                for (_, cname) in combined_cols {
                    names.push(cname.clone());
                }
            }
            SelectItem::TableWildcard(tbl) => {
                for (tname, cname) in combined_cols {
                    if tname.eq_ignore_ascii_case(tbl) {
                        names.push(cname.clone());
                    }
                }
            }
            SelectItem::Expr { expr, alias } => {
                names.push(alias.clone().unwrap_or_else(|| default_expr_name(expr)));
            }
        }
    }
    names
}

fn default_expr_name(expr: &Expr) -> String {
    match expr {
        Expr::Ident(name) | Expr::Qualified(_, name) => name.clone(),
        Expr::Func { name, .. } => name.to_ascii_lowercase(),
        _ => "column".to_owned(),
    }
}

fn eval_order_expr(
    expr: &Expr,
    ctx: &EvalCtx<'_>,
    select_cols: &[String],
    select_vals: &[SqlValue],
) -> Result<SqlValue, SqlError> {
    if let Expr::Ident(name) = expr {
        if let Ok(val) = eval_expr(expr, ctx) {
            return Ok(val);
        }
        if let Some(pos) = select_cols.iter().position(|c| c.eq_ignore_ascii_case(name)) {
            return Ok(select_vals[pos].clone());
        }
    }
    eval_expr(expr, ctx)
}

// --- Lexer ---

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Ident(String),
    QuotedIdent(String),
    StringLit(String),
    IntLit(i64),
    FloatLit(f64),
    Placeholder,
    Punct(String),
}

fn tokenize(sql: &str) -> Result<Vec<Token>, SqlError> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Line comment
        if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        // Single-quoted string literal
        if b == b'\'' {
            i += 1;
            let mut s = String::new();
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        s.push('\'');
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                let ch = sql[i..].chars().next().expect("valid utf8");
                s.push(ch);
                i += ch.len_utf8();
            }
            out.push(Token::StringLit(s));
            continue;
        }
        // Double-quoted or backtick-quoted identifier
        if b == b'"' || b == b'`' {
            let quote = b;
            i += 1;
            let mut s = String::new();
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        s.push(quote as char);
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                let ch = sql[i..].chars().next().expect("valid utf8");
                s.push(ch);
                i += ch.len_utf8();
            }
            out.push(Token::QuotedIdent(s));
            continue;
        }
        // Placeholder
        if b == b'?' {
            out.push(Token::Placeholder);
            i += 1;
            continue;
        }
        // Number
        if b.is_ascii_digit() {
            let start = i;
            let mut is_float = false;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b'.' && i + 1 < bytes.len() && bytes[i + 1].is_ascii_digit() {
                is_float = true;
                i += 1;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
            }
            let text = &sql[start..i];
            if is_float {
                let v: f64 = text
                    .parse()
                    .map_err(|_| SqlError::Query(format!("invalid float literal: {text}")))?;
                out.push(Token::FloatLit(v));
            } else {
                let v: i64 = text
                    .parse()
                    .map_err(|_| SqlError::Query(format!("invalid int literal: {text}")))?;
                out.push(Token::IntLit(v));
            }
            continue;
        }
        // Identifier / keyword
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            out.push(Token::Ident(sql[start..i].to_owned()));
            continue;
        }
        // Two-char punctuation
        if i + 1 < bytes.len() {
            let two = &sql[i..i + 2];
            if matches!(two, "!=" | "<>" | "<=" | ">=" | "||" | "->") {
                out.push(Token::Punct(two.to_owned()));
                i += 2;
                continue;
            }
        }
        // Single-char punctuation
        let ch = sql[i..].chars().next().expect("valid utf8");
        out.push(Token::Punct(ch.to_string()));
        i += ch.len_utf8();
    }

    Ok(out)
}

// --- Parser & AST ---

#[derive(Clone, Debug)]
enum SelectItem {
    Wildcard,
    TableWildcard(String),
    Expr { expr: Expr, alias: Option<String> },
}

#[derive(Clone, Debug)]
enum Expr {
    Literal(SqlValue),
    Ident(String),
    Qualified(String, String),
    Unary {
        op: UnaryOp,
        expr: Box<Expr>,
    },
    Binary {
        left: Box<Expr>,
        op: BinOp,
        right: Box<Expr>,
    },
    IsNull {
        expr: Box<Expr>,
        negated: bool,
    },
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
    },
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
    },
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        negated: bool,
    },
    Func {
        name: String,
        distinct: bool,
        args: Vec<Expr>,
        star: bool,
    },
    Case {
        operand: Option<Box<Expr>>,
        whens: Vec<(Expr, Expr)>,
        else_expr: Option<Box<Expr>>,
    },
    Cast {
        expr: Box<Expr>,
        target: String,
    },
    Subquery(Vec<Token>),
    Exists(Vec<Token>),
}

#[derive(Clone, Copy, Debug)]
enum UnaryOp {
    Not,
    Neg,
}

#[derive(Clone, Copy, Debug)]
enum BinOp {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
}

struct Parser<'a> {
    tokens: &'a [Token],
    pos: usize,
    params: &'a [SqlValue],
    param_idx: usize,
}

impl<'a> Parser<'a> {
    fn new(tokens: &'a [Token], params: &'a [SqlValue]) -> Self {
        Self {
            tokens,
            pos: 0,
            params,
            param_idx: 0,
        }
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.tokens.len()
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<&Token> {
        let tok = self.tokens.get(self.pos);
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn peek_keyword(&self) -> Option<String> {
        match self.peek() {
            Some(Token::Ident(s)) => Some(s.to_ascii_uppercase()),
            _ => None,
        }
    }

    fn eat_keyword(&mut self, kw: &str) -> bool {
        if self.peek_keyword().as_deref() == Some(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_keyword(&mut self, kw: &str) -> Result<(), SqlError> {
        if self.eat_keyword(kw) {
            Ok(())
        } else {
            Err(SqlError::Query(format!(
                "expected keyword `{kw}`, got {:?}",
                self.peek()
            )))
        }
    }

    fn peek_punct(&self, p: &str) -> bool {
        matches!(self.peek(), Some(Token::Punct(s)) if s == p)
    }

    fn eat_punct(&mut self, p: &str) -> bool {
        if self.peek_punct(p) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_punct(&mut self, p: &str) -> Result<(), SqlError> {
        if self.eat_punct(p) {
            Ok(())
        } else {
            Err(SqlError::Query(format!("expected `{p}`, got {:?}", self.peek())))
        }
    }

    fn expect_ident(&mut self) -> Result<String, SqlError> {
        match self.next() {
            Some(Token::Ident(s) | Token::QuotedIdent(s)) => Ok(s.clone()),
            other => Err(SqlError::Query(format!("expected identifier, got {other:?}"))),
        }
    }

    fn expect_ident_or_string(&mut self) -> Result<String, SqlError> {
        match self.next() {
            Some(Token::Ident(s) | Token::QuotedIdent(s) | Token::StringLit(s)) => Ok(s.clone()),
            other => Err(SqlError::Query(format!("expected identifier or string, got {other:?}"))),
        }
    }

    fn take_param(&mut self) -> Result<SqlValue, SqlError> {
        let val = self
            .params
            .get(self.param_idx)
            .cloned()
            .ok_or_else(|| SqlError::Query("not enough bound parameters".into()))?;
        self.param_idx += 1;
        Ok(val)
    }

    fn parse_expr(&mut self) -> Result<Expr, SqlError> {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Result<Expr, SqlError> {
        let mut left = self.parse_and()?;
        while self.eat_keyword("OR") {
            let right = self.parse_and()?;
            left = Expr::Binary {
                left: Box::new(left),
                op: BinOp::Or,
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr, SqlError> {
        let mut left = self.parse_not()?;
        while self.eat_keyword("AND") {
            let right = self.parse_not()?;
            left = Expr::Binary {
                left: Box::new(left),
                op: BinOp::And,
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_not(&mut self) -> Result<Expr, SqlError> {
        if self.eat_keyword("NOT") {
            let expr = self.parse_not()?;
            return Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(expr),
            });
        }
        self.parse_comparison()
    }

    fn parse_comparison(&mut self) -> Result<Expr, SqlError> {
        let mut left = self.parse_additive()?;

        loop {
            if self.eat_keyword("IS") {
                let negated = self.eat_keyword("NOT");
                if self.eat_keyword("NULL") {
                    left = Expr::IsNull {
                        expr: Box::new(left),
                        negated,
                    };
                    continue;
                }
                let right = self.parse_additive()?;
                left = Expr::Binary {
                    left: Box::new(left),
                    op: if negated { BinOp::Ne } else { BinOp::Eq },
                    right: Box::new(right),
                };
                continue;
            }

            let negated = self.eat_keyword("NOT");
            if self.eat_keyword("IN") {
                self.expect_punct("(")?;
                if self.peek_keyword().as_deref() == Some("SELECT") {
                    let sub_tokens = self.capture_balanced_until_rparen()?;
                    left = Expr::InList {
                        expr: Box::new(left),
                        list: vec![Expr::Subquery(sub_tokens)],
                        negated,
                    };
                } else {
                    let mut list = Vec::new();
                    while !self.eat_punct(")") {
                        list.push(self.parse_expr()?);
                        self.eat_punct(",");
                    }
                    left = Expr::InList {
                        expr: Box::new(left),
                        list,
                        negated,
                    };
                }
                continue;
            }
            if self.eat_keyword("BETWEEN") {
                let low = self.parse_additive()?;
                self.expect_keyword("AND")?;
                let high = self.parse_additive()?;
                left = Expr::Between {
                    expr: Box::new(left),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated,
                };
                continue;
            }
            if self.eat_keyword("LIKE") {
                let pattern = self.parse_additive()?;
                left = Expr::Like {
                    expr: Box::new(left),
                    pattern: Box::new(pattern),
                    negated,
                };
                continue;
            }
            if negated {
                return Err(SqlError::Query("unexpected NOT in expression".into()));
            }

            let op = if self.eat_punct("=") {
                Some(BinOp::Eq)
            } else if self.eat_punct("!=") || self.eat_punct("<>") {
                Some(BinOp::Ne)
            } else if self.eat_punct("<=") {
                Some(BinOp::Le)
            } else if self.eat_punct(">=") {
                Some(BinOp::Ge)
            } else if self.eat_punct("<") {
                Some(BinOp::Lt)
            } else if self.eat_punct(">") {
                Some(BinOp::Gt)
            } else {
                None
            };

            if let Some(op) = op {
                let right = self.parse_additive()?;
                left = Expr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_additive(&mut self) -> Result<Expr, SqlError> {
        let mut left = self.parse_multiplicative()?;
        loop {
            let op = if self.eat_punct("+") {
                Some(BinOp::Add)
            } else if self.eat_punct("-") {
                Some(BinOp::Sub)
            } else if self.eat_punct("||") {
                Some(BinOp::Concat)
            } else {
                None
            };
            if let Some(op) = op {
                let right = self.parse_multiplicative()?;
                left = Expr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_multiplicative(&mut self) -> Result<Expr, SqlError> {
        let mut left = self.parse_unary()?;
        loop {
            let op = if self.eat_punct("*") {
                Some(BinOp::Mul)
            } else if self.eat_punct("/") {
                Some(BinOp::Div)
            } else if self.eat_punct("%") {
                Some(BinOp::Mod)
            } else {
                None
            };
            if let Some(op) = op {
                let right = self.parse_unary()?;
                left = Expr::Binary {
                    left: Box::new(left),
                    op,
                    right: Box::new(right),
                };
            } else {
                break;
            }
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr, SqlError> {
        if self.eat_punct("-") {
            let expr = self.parse_unary()?;
            return Ok(Expr::Unary {
                op: UnaryOp::Neg,
                expr: Box::new(expr),
            });
        }
        if self.eat_punct("+") {
            return self.parse_unary();
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<Expr, SqlError> {
        if self.eat_punct("(") {
            if self.peek_keyword().as_deref() == Some("SELECT") {
                let sub = self.capture_balanced_until_rparen()?;
                return Ok(Expr::Subquery(sub));
            }
            let expr = self.parse_expr()?;
            self.expect_punct(")")?;
            return Ok(expr);
        }

        if self.eat_keyword("EXISTS") {
            self.expect_punct("(")?;
            let sub = self.capture_balanced_until_rparen()?;
            return Ok(Expr::Exists(sub));
        }

        if self.eat_keyword("NULL") {
            return Ok(Expr::Literal(SqlValue::Null));
        }
        if self.eat_keyword("TRUE") {
            return Ok(Expr::Literal(SqlValue::Integer(1)));
        }
        if self.eat_keyword("FALSE") {
            return Ok(Expr::Literal(SqlValue::Integer(0)));
        }
        if self.eat_keyword("CURRENT_TIMESTAMP") {
            return Ok(Expr::Literal(SqlValue::Text("2026-01-01 00:00:00".into())));
        }
        if self.eat_keyword("CASE") {
            let operand = if self.peek_keyword().as_deref() != Some("WHEN") {
                Some(Box::new(self.parse_expr()?))
            } else {
                None
            };
            let mut whens = Vec::new();
            while self.eat_keyword("WHEN") {
                let cond = self.parse_expr()?;
                self.expect_keyword("THEN")?;
                let then_val = self.parse_expr()?;
                whens.push((cond, then_val));
            }
            let else_expr = if self.eat_keyword("ELSE") {
                Some(Box::new(self.parse_expr()?))
            } else {
                None
            };
            self.expect_keyword("END")?;
            return Ok(Expr::Case {
                operand,
                whens,
                else_expr,
            });
        }
        if self.eat_keyword("CAST") {
            self.expect_punct("(")?;
            let expr = self.parse_expr()?;
            self.expect_keyword("AS")?;
            let target = self.expect_ident()?;
            if self.eat_punct("(") {
                let _ = self.capture_balanced_until_rparen()?;
            }
            self.expect_punct(")")?;
            return Ok(Expr::Cast {
                expr: Box::new(expr),
                target,
            });
        }

        match self.next().cloned() {
            Some(Token::IntLit(v)) => Ok(Expr::Literal(SqlValue::Integer(v))),
            Some(Token::FloatLit(v)) => Ok(Expr::Literal(SqlValue::Real(v))),
            Some(Token::StringLit(s)) => Ok(Expr::Literal(SqlValue::Text(s))),
            Some(Token::Placeholder) => Ok(Expr::Literal(self.take_param()?)),
            Some(Token::Ident(name)) => {
                if self.eat_punct("(") {
                    let distinct = self.eat_keyword("DISTINCT");
                    let mut star = false;
                    let mut args = Vec::new();
                    if self.eat_punct("*") {
                        star = true;
                        self.expect_punct(")")?;
                    } else {
                        while !self.eat_punct(")") {
                            args.push(self.parse_expr()?);
                            self.eat_punct(",");
                        }
                    }
                    Ok(Expr::Func {
                        name: name.to_ascii_uppercase(),
                        distinct,
                        args,
                        star,
                    })
                } else if self.eat_punct(".") {
                    let col = self.expect_ident()?;
                    Ok(Expr::Qualified(name, col))
                } else {
                    Ok(Expr::Ident(name))
                }
            }
            Some(Token::QuotedIdent(name)) => {
                if self.eat_punct(".") {
                    let col = self.expect_ident()?;
                    Ok(Expr::Qualified(name, col))
                } else {
                    Ok(Expr::Ident(name))
                }
            }
            other => Err(SqlError::Query(format!("unexpected token in expression: {other:?}"))),
        }
    }

    fn capture_balanced_until_rparen(&mut self) -> Result<Vec<Token>, SqlError> {
        let mut depth = 1usize;
        let mut captured = Vec::new();
        while let Some(tok) = self.next().cloned() {
            match &tok {
                Token::Punct(s) if s == "(" => depth += 1,
                Token::Punct(s) if s == ")" => {
                    depth -= 1;
                    if depth == 0 {
                        return Ok(captured);
                    }
                }
                Token::Placeholder => {
                    let val = self.take_param()?;
                    captured.push(sql_value_to_token(val));
                    continue;
                }
                _ => {}
            }
            captured.push(tok);
        }
        Err(SqlError::Query("unclosed parenthesis in subquery".into()))
    }
}

fn sql_value_to_token(val: SqlValue) -> Token {
    match val {
        SqlValue::Null => Token::Ident("NULL".into()),
        SqlValue::Integer(i) => Token::IntLit(i),
        SqlValue::Real(f) => Token::FloatLit(f),
        SqlValue::Text(s) => Token::StringLit(s),
        SqlValue::Blob(b) => Token::StringLit(String::from_utf8_lossy(&b).into_owned()),
    }
}

fn eat_if_not_exists(p: &mut Parser<'_>) -> bool {
    if p.eat_keyword("IF") {
        let _ = p.eat_keyword("NOT");
        let _ = p.eat_keyword("EXISTS");
        true
    } else {
        false
    }
}

fn parse_paren_idents(p: &mut Parser<'_>) -> Result<Vec<String>, SqlError> {
    p.expect_punct("(")?;
    let mut names = Vec::new();
    while !p.eat_punct(")") && !p.is_eof() {
        names.push(p.expect_ident()?);
        while !p.peek_punct(",") && !p.peek_punct(")") && !p.is_eof() {
            p.next();
        }
        p.eat_punct(",");
    }
    Ok(names)
}

fn skip_to_comma_or_rparen(p: &mut Parser<'_>) {
    let mut depth = 0usize;
    while !p.is_eof() {
        if p.peek_punct("(") {
            depth += 1;
        } else if p.peek_punct(")") {
            if depth == 0 {
                break;
            }
            depth -= 1;
        } else if p.peek_punct(",") && depth == 0 {
            break;
        }
        p.next();
    }
}

fn parse_column_def(p: &mut Parser<'_>) -> Result<ColumnDef, SqlError> {
    let name = p.expect_ident()?;
    let mut col_type = String::new();
    let mut not_null = false;
    let mut primary_key = false;
    let mut unique = false;
    let mut autoincrement = false;
    let mut default = None;

    // Optional column type name (e.g. INTEGER, VARCHAR(255), TEXT)
    if let Some(kw) = p.peek_keyword()
        && !matches!(
            kw.as_str(),
            "PRIMARY" | "NOT" | "NULL" | "UNIQUE" | "DEFAULT" | "CHECK" | "REFERENCES" | "CONSTRAINT"
        )
    {
        col_type = p.expect_ident()?;
        if p.eat_punct("(") {
            let _ = p.capture_balanced_until_rparen()?;
        }
    }

    while !p.is_eof() && !p.peek_punct(",") && !p.peek_punct(")") {
        if p.eat_keyword("PRIMARY") {
            p.expect_keyword("KEY")?;
            primary_key = true;
        } else if p.eat_keyword("AUTOINCREMENT") {
            autoincrement = true;
        } else if p.eat_keyword("NOT") {
            p.expect_keyword("NULL")?;
            not_null = true;
        } else if p.eat_keyword("NULL") {
            not_null = false;
        } else if p.eat_keyword("UNIQUE") {
            unique = true;
        } else if p.eat_keyword("DEFAULT") {
            if p.eat_punct("(") {
                let expr = p.parse_expr()?;
                p.expect_punct(")")?;
                default = eval_const_default(&expr);
            } else {
                let expr = p.parse_unary()?;
                default = eval_const_default(&expr);
            }
        } else if p.eat_keyword("CHECK")
            || p.eat_keyword("REFERENCES")
            || p.eat_keyword("COLLATE")
            || p.eat_keyword("GENERATED")
        {
            if p.eat_punct("(") {
                let _ = p.capture_balanced_until_rparen()?;
            } else {
                p.next();
                if p.eat_punct("(") {
                    let _ = p.capture_balanced_until_rparen()?;
                }
            }
        } else {
            p.next();
        }
    }

    Ok(ColumnDef {
        name,
        col_type,
        not_null,
        primary_key,
        unique,
        autoincrement,
        default,
    })
}

fn eval_const_default(expr: &Expr) -> Option<SqlValue> {
    match expr {
        Expr::Literal(v) => Some(v.clone()),
        Expr::Unary { op: UnaryOp::Neg, expr } => match eval_const_default(expr) {
            Some(SqlValue::Integer(i)) => Some(SqlValue::Integer(-i)),
            Some(SqlValue::Real(f)) => Some(SqlValue::Real(-f)),
            _ => None,
        },
        _ => None,
    }
}

fn parse_select_items(p: &mut Parser<'_>) -> Result<Vec<SelectItem>, SqlError> {
    let mut items = Vec::new();
    loop {
        if p.eat_punct("*") {
            items.push(SelectItem::Wildcard);
        } else {
            // Check for `table.*`
            if matches!(p.peek(), Some(Token::Ident(_) | Token::QuotedIdent(_)))
                && matches!(p.tokens.get(p.pos + 1), Some(Token::Punct(s)) if s == ".")
                && matches!(p.tokens.get(p.pos + 2), Some(Token::Punct(s)) if s == "*")
            {
                let tbl = p.expect_ident()?;
                p.expect_punct(".")?;
                p.expect_punct("*")?;
                items.push(SelectItem::TableWildcard(tbl));
            } else {
                let expr = p.parse_expr()?;
                let alias = if p.eat_keyword("AS") {
                    Some(p.expect_ident_or_string()?)
                } else if !p.is_eof()
                    && !p.peek_punct(",")
                    && !p.peek_punct(")")
                    && !p.peek_punct(";")
                    && !matches!(
                        p.peek_keyword().as_deref(),
                        Some("FROM" | "WHERE" | "GROUP" | "ORDER" | "LIMIT" | "OFFSET" | "UNION" | "HAVING")
                    )
                {
                    Some(p.expect_ident()?)
                } else {
                    None
                };
                items.push(SelectItem::Expr { expr, alias });
            }
        }
        if !p.eat_punct(",") {
            break;
        }
    }
    Ok(items)
}

// --- Evaluator ---

struct EvalCtx<'a> {
    db: &'a Database,
    cols: &'a [(String, String)],
    rowid: Option<i64>,
    row: &'a [SqlValue],
    single_table: Option<(&'a str, &'a [String])>,
}

impl<'a> EvalCtx<'a> {
    fn empty(db: &'a Database) -> Self {
        Self {
            db,
            cols: &[],
            rowid: None,
            row: &[],
            single_table: None,
        }
    }

    fn single(db: &'a Database, table: &'a str, col_names: &'a [String], rowid: i64, row: &'a [SqlValue]) -> Self {
        Self {
            db,
            cols: &[],
            rowid: Some(rowid),
            row,
            single_table: Some((table, col_names)),
        }
    }

    fn multi(db: &'a Database, cols: &'a [(String, String)], rowid: Option<i64>, row: &'a [SqlValue]) -> Self {
        Self {
            db,
            cols,
            rowid,
            row,
            single_table: None,
        }
    }

    fn lookup(&self, table: Option<&str>, col: &str) -> Result<SqlValue, SqlError> {
        if table.is_none()
            && (col.eq_ignore_ascii_case("rowid") || col.eq_ignore_ascii_case("_rowid_"))
            && let Some(rid) = self.rowid
        {
            return Ok(SqlValue::Integer(rid));
        }

        if let Some((tname, names)) = self.single_table {
            if table.is_none_or(|t| t.eq_ignore_ascii_case(tname))
                && let Some(pos) = names.iter().position(|c| c.eq_ignore_ascii_case(col))
            {
                return Ok(self.row[pos].clone());
            }
            return Err(SqlError::Query(format!("no such column: {col}")));
        }

        if let Some(t) = table {
            if let Some(pos) = self
                .cols
                .iter()
                .position(|(tn, cn)| tn.eq_ignore_ascii_case(t) && cn.eq_ignore_ascii_case(col))
            {
                return Ok(self.row[pos].clone());
            }
            return Err(SqlError::Query(format!("no such column: {t}.{col}")));
        }

        if let Some(pos) = self.cols.iter().position(|(_, cn)| cn.eq_ignore_ascii_case(col)) {
            return Ok(self.row[pos].clone());
        }

        Err(SqlError::Query(format!("no such column: {col}")))
    }
}

fn eval_expr(expr: &Expr, ctx: &EvalCtx<'_>) -> Result<SqlValue, SqlError> {
    match expr {
        Expr::Literal(v) => Ok(v.clone()),
        Expr::Ident(name) => ctx.lookup(None, name),
        Expr::Qualified(tbl, col) => ctx.lookup(Some(tbl), col),
        Expr::Unary { op, expr } => {
            let val = eval_expr(expr, ctx)?;
            match op {
                UnaryOp::Not => match val {
                    SqlValue::Null => Ok(SqlValue::Null),
                    other => Ok(SqlValue::Integer(i64::from(!is_truthy(&other)))),
                },
                UnaryOp::Neg => match val {
                    SqlValue::Integer(i) => Ok(SqlValue::Integer(-i)),
                    SqlValue::Real(f) => Ok(SqlValue::Real(-f)),
                    SqlValue::Null => Ok(SqlValue::Null),
                    _ => Err(SqlError::Query("cannot negate non-numeric value".into())),
                },
            }
        }
        Expr::Binary { left, op, right } => {
            let l = eval_expr(left, ctx)?;
            let r = eval_expr(right, ctx)?;
            eval_binary(l, *op, r)
        }
        Expr::IsNull { expr, negated } => {
            let val = eval_expr(expr, ctx)?;
            let is_null = matches!(val, SqlValue::Null);
            Ok(SqlValue::Integer(i64::from(if *negated { !is_null } else { is_null })))
        }
        Expr::InList { expr, list, negated } => {
            let target = eval_expr(expr, ctx)?;
            if matches!(target, SqlValue::Null) {
                return Ok(SqlValue::Null);
            }
            let mut found = false;
            if list.len() == 1
                && let Expr::Subquery(tokens) = &list[0]
            {
                let mut sub_p = Parser::new(tokens, &[]);
                let res = ctx.db.exec_select_stmt(&mut sub_p)?;
                for row in res.rows {
                    if let Some(v) = row.values.first()
                        && values_equal(&target, v)
                    {
                        found = true;
                        break;
                    }
                }
            } else {
                for item in list {
                    let v = eval_expr(item, ctx)?;
                    if values_equal(&target, &v) {
                        found = true;
                        break;
                    }
                }
            }
            Ok(SqlValue::Integer(i64::from(if *negated { !found } else { found })))
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let v = eval_expr(expr, ctx)?;
            let lo = eval_expr(low, ctx)?;
            let hi = eval_expr(high, ctx)?;
            if matches!(v, SqlValue::Null) || matches!(lo, SqlValue::Null) || matches!(hi, SqlValue::Null) {
                return Ok(SqlValue::Null);
            }
            let inside =
                compare_sql_values(&v, &lo) != Ordering::Less && compare_sql_values(&v, &hi) != Ordering::Greater;
            Ok(SqlValue::Integer(i64::from(if *negated { !inside } else { inside })))
        }
        Expr::Like { expr, pattern, negated } => {
            let v = eval_expr(expr, ctx)?;
            let pat = eval_expr(pattern, ctx)?;
            if matches!(v, SqlValue::Null) || matches!(pat, SqlValue::Null) {
                return Ok(SqlValue::Null);
            }
            let matched = sqlite_like(&value_to_string(&v), &value_to_string(&pat));
            Ok(SqlValue::Integer(i64::from(if *negated { !matched } else { matched })))
        }
        Expr::Func { name, args, .. } => {
            let mut vals = Vec::with_capacity(args.len());
            for a in args {
                vals.push(eval_expr(a, ctx)?);
            }
            eval_scalar_func(name, &vals, ctx.db)
        }
        Expr::Case {
            operand,
            whens,
            else_expr,
        } => {
            let op_val = match operand {
                Some(e) => Some(eval_expr(e, ctx)?),
                None => None,
            };
            for (cond, then_expr) in whens {
                let cond_val = eval_expr(cond, ctx)?;
                let matched = match &op_val {
                    Some(ov) => values_equal(ov, &cond_val),
                    None => is_truthy(&cond_val),
                };
                if matched {
                    return eval_expr(then_expr, ctx);
                }
            }
            match else_expr {
                Some(e) => eval_expr(e, ctx),
                None => Ok(SqlValue::Null),
            }
        }
        Expr::Cast { expr, target } => {
            let val = eval_expr(expr, ctx)?;
            if matches!(val, SqlValue::Null) {
                return Ok(SqlValue::Null);
            }
            let upper = target.to_ascii_uppercase();
            if upper.contains("INT") {
                Ok(SqlValue::Integer(value_to_i64(&val)?))
            } else if upper.contains("REAL") || upper.contains("FLOAT") || upper.contains("DOUBLE") {
                Ok(SqlValue::Real(value_to_f64(&val)?))
            } else if upper.contains("BLOB") {
                Ok(SqlValue::Blob(value_to_string(&val).into_bytes()))
            } else {
                Ok(SqlValue::Text(value_to_string(&val)))
            }
        }
        Expr::Subquery(tokens) => {
            let mut sub_p = Parser::new(tokens, &[]);
            let res = ctx.db.exec_select_stmt(&mut sub_p)?;
            Ok(res
                .rows
                .first()
                .and_then(|r| r.values.first())
                .cloned()
                .unwrap_or(SqlValue::Null))
        }
        Expr::Exists(tokens) => {
            let mut sub_p = Parser::new(tokens, &[]);
            let res = ctx.db.exec_select_stmt(&mut sub_p)?;
            Ok(SqlValue::Integer(i64::from(!res.rows.is_empty())))
        }
    }
}

fn expr_contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Func { name, args, .. } => {
            matches!(name.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX") || args.iter().any(expr_contains_aggregate)
        }
        Expr::Binary { left, right, .. } => expr_contains_aggregate(left) || expr_contains_aggregate(right),
        Expr::Unary { expr, .. } | Expr::IsNull { expr, .. } | Expr::Cast { expr, .. } => expr_contains_aggregate(expr),
        _ => false,
    }
}

fn eval_group_expr(
    expr: &Expr,
    db: &Database,
    cols: &[(String, String)],
    rows: &[(Option<i64>, Vec<SqlValue>)],
) -> Result<SqlValue, SqlError> {
    match expr {
        Expr::Func {
            name,
            distinct,
            args,
            star,
        } if matches!(name.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX") => {
            if name == "COUNT" && *star {
                return Ok(SqlValue::Integer(rows.len() as i64));
            }
            let arg = args
                .first()
                .ok_or_else(|| SqlError::Query(format!("{name} requires an argument")))?;
            let mut vals = Vec::new();
            for (rowid, rvals) in rows {
                let ctx = EvalCtx::multi(db, cols, *rowid, rvals);
                let v = eval_expr(arg, &ctx)?;
                if !matches!(v, SqlValue::Null) && (!*distinct || !vals.contains(&v)) {
                    vals.push(v);
                }
            }
            match name.as_str() {
                "COUNT" => Ok(SqlValue::Integer(vals.len() as i64)),
                "SUM" => {
                    if vals.is_empty() {
                        return Ok(SqlValue::Null);
                    }
                    let mut all_int = true;
                    let mut isum = 0i64;
                    let mut fsum = 0.0f64;
                    for v in &vals {
                        match v {
                            SqlValue::Integer(i) => {
                                isum += *i;
                                fsum += *i as f64;
                            }
                            SqlValue::Real(f) => {
                                all_int = false;
                                fsum += *f;
                            }
                            _ => {
                                all_int = false;
                                fsum += value_to_f64(v).unwrap_or(0.0);
                            }
                        }
                    }
                    Ok(if all_int {
                        SqlValue::Integer(isum)
                    } else {
                        SqlValue::Real(fsum)
                    })
                }
                "AVG" => {
                    if vals.is_empty() {
                        return Ok(SqlValue::Null);
                    }
                    let sum: f64 = vals.iter().map(|v| value_to_f64(v).unwrap_or(0.0)).sum();
                    Ok(SqlValue::Real(sum / vals.len() as f64))
                }
                "MIN" => Ok(vals.into_iter().min_by(compare_sql_values).unwrap_or(SqlValue::Null)),
                "MAX" => Ok(vals.into_iter().max_by(compare_sql_values).unwrap_or(SqlValue::Null)),
                _ => unreachable!(),
            }
        }
        Expr::Binary { left, op, right } => {
            let l = eval_group_expr(left, db, cols, rows)?;
            let r = eval_group_expr(right, db, cols, rows)?;
            eval_binary(l, *op, r)
        }
        Expr::Unary { op, expr } => {
            let v = eval_group_expr(expr, db, cols, rows)?;
            match op {
                UnaryOp::Not => Ok(SqlValue::Integer(i64::from(!is_truthy(&v)))),
                UnaryOp::Neg => match v {
                    SqlValue::Integer(i) => Ok(SqlValue::Integer(-i)),
                    SqlValue::Real(f) => Ok(SqlValue::Real(-f)),
                    _ => Ok(SqlValue::Null),
                },
            }
        }
        other => {
            if let Some((rowid, first)) = rows.first() {
                let ctx = EvalCtx::multi(db, cols, *rowid, first);
                eval_expr(other, &ctx)
            } else {
                let ctx = EvalCtx::empty(db);
                eval_expr(other, &ctx)
            }
        }
    }
}

fn eval_scalar_func(name: &str, args: &[SqlValue], db: &Database) -> Result<SqlValue, SqlError> {
    match name {
        "COALESCE" | "IFNULL" => Ok(args
            .iter()
            .find(|v| !matches!(v, SqlValue::Null))
            .cloned()
            .unwrap_or(SqlValue::Null)),
        "NULLIF" => {
            if args.len() == 2 && values_equal(&args[0], &args[1]) {
                Ok(SqlValue::Null)
            } else {
                Ok(args.first().cloned().unwrap_or(SqlValue::Null))
            }
        }
        "LOWER" => match args.first() {
            Some(SqlValue::Null) | None => Ok(SqlValue::Null),
            Some(v) => Ok(SqlValue::Text(value_to_string(v).to_lowercase())),
        },
        "REPLACE" => {
            if args.len() < 3 || args.iter().take(3).any(|a| matches!(a, SqlValue::Null)) {
                Ok(SqlValue::Null)
            } else {
                let s = value_to_string(&args[0]);
                let from = value_to_string(&args[1]);
                let to = value_to_string(&args[2]);
                Ok(SqlValue::Text(s.replace(&from, &to)))
            }
        }
        "UPPER" => match args.first() {
            Some(SqlValue::Null) | None => Ok(SqlValue::Null),
            Some(v) => Ok(SqlValue::Text(value_to_string(v).to_uppercase())),
        },
        "LENGTH" => match args.first() {
            Some(SqlValue::Null) | None => Ok(SqlValue::Null),
            Some(SqlValue::Blob(b)) => Ok(SqlValue::Integer(b.len() as i64)),
            Some(v) => Ok(SqlValue::Integer(value_to_string(v).chars().count() as i64)),
        },
        "TRIM" => match args.first() {
            Some(SqlValue::Null) | None => Ok(SqlValue::Null),
            Some(v) => Ok(SqlValue::Text(value_to_string(v).trim().to_owned())),
        },
        "ABS" => match args.first() {
            Some(SqlValue::Integer(i)) => Ok(SqlValue::Integer(i.abs())),
            Some(SqlValue::Real(f)) => Ok(SqlValue::Real(f.abs())),
            _ => Ok(SqlValue::Null),
        },
        "ROUND" => match args.first() {
            Some(SqlValue::Integer(i)) => Ok(SqlValue::Real(*i as f64)),
            Some(SqlValue::Real(f)) => {
                let digits = args.get(1).and_then(|v| value_to_i64(v).ok()).unwrap_or(0);
                let factor = 10f64.powi(digits as i32);
                Ok(SqlValue::Real((f * factor).round() / factor))
            }
            _ => Ok(SqlValue::Null),
        },
        "TYPEOF" => Ok(SqlValue::Text(
            match args.first().unwrap_or(&SqlValue::Null) {
                SqlValue::Null => "null",
                SqlValue::Integer(_) => "integer",
                SqlValue::Real(_) => "real",
                SqlValue::Text(_) => "text",
                SqlValue::Blob(_) => "blob",
            }
            .to_owned(),
        )),
        "LAST_INSERT_ROWID" => Ok(SqlValue::Integer(db.last_insert_rowid)),
        "CHANGES" => Ok(SqlValue::Integer(db.last_changes as i64)),
        "JSON_EXTRACT" => {
            if args.len() < 2 {
                return Ok(SqlValue::Null);
            }
            let raw = value_to_string(&args[0]);
            let path = value_to_string(&args[1]);
            let Ok(json) = serde_json::from_str::<serde_json::Value>(&raw) else {
                return Ok(SqlValue::Null);
            };
            let mut cur = &json;
            for seg in path.trim_start_matches('$').split('.').filter(|s| !s.is_empty()) {
                match cur.get(seg) {
                    Some(next) => cur = next,
                    None => return Ok(SqlValue::Null),
                }
            }
            Ok(match cur {
                serde_json::Value::Null => SqlValue::Null,
                serde_json::Value::Bool(b) => SqlValue::Integer(i64::from(*b)),
                serde_json::Value::Number(n) => n
                    .as_i64()
                    .map(SqlValue::Integer)
                    .or_else(|| n.as_f64().map(SqlValue::Real))
                    .unwrap_or(SqlValue::Null),
                serde_json::Value::String(s) => SqlValue::Text(s.clone()),
                other => SqlValue::Text(other.to_string()),
            })
        }
        _ => Err(SqlError::Query(format!("no such function: {name}"))),
    }
}

fn eval_binary(l: SqlValue, op: BinOp, r: SqlValue) -> Result<SqlValue, SqlError> {
    match op {
        BinOp::And => {
            let lt = is_truthy(&l);
            let rt = is_truthy(&r);
            if (!matches!(l, SqlValue::Null) && !lt) || (!matches!(r, SqlValue::Null) && !rt) {
                return Ok(SqlValue::Integer(0));
            }
            if matches!(l, SqlValue::Null) || matches!(r, SqlValue::Null) {
                return Ok(SqlValue::Null);
            }
            Ok(SqlValue::Integer(1))
        }
        BinOp::Or => {
            let lt = is_truthy(&l);
            let rt = is_truthy(&r);
            if lt || rt {
                return Ok(SqlValue::Integer(1));
            }
            if matches!(l, SqlValue::Null) || matches!(r, SqlValue::Null) {
                return Ok(SqlValue::Null);
            }
            Ok(SqlValue::Integer(0))
        }
        BinOp::Concat => {
            if matches!(l, SqlValue::Null) || matches!(r, SqlValue::Null) {
                return Ok(SqlValue::Null);
            }
            Ok(SqlValue::Text(format!(
                "{}{}",
                value_to_string(&l),
                value_to_string(&r)
            )))
        }
        BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
            if matches!(l, SqlValue::Null) || matches!(r, SqlValue::Null) {
                return Ok(SqlValue::Null);
            }
            let ord = compare_sql_values(&l, &r);
            let res = match op {
                BinOp::Eq => ord == Ordering::Equal,
                BinOp::Ne => ord != Ordering::Equal,
                BinOp::Lt => ord == Ordering::Less,
                BinOp::Le => ord != Ordering::Greater,
                BinOp::Gt => ord == Ordering::Greater,
                BinOp::Ge => ord != Ordering::Less,
                _ => unreachable!(),
            };
            Ok(SqlValue::Integer(i64::from(res)))
        }
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            if matches!(l, SqlValue::Null) || matches!(r, SqlValue::Null) {
                return Ok(SqlValue::Null);
            }
            match (&l, &r) {
                (SqlValue::Integer(a), SqlValue::Integer(b)) => {
                    let res = match op {
                        BinOp::Add => a.wrapping_add(*b),
                        BinOp::Sub => a.wrapping_sub(*b),
                        BinOp::Mul => a.wrapping_mul(*b),
                        BinOp::Div => {
                            if *b == 0 {
                                return Ok(SqlValue::Null);
                            }
                            a / b
                        }
                        BinOp::Mod => {
                            if *b == 0 {
                                return Ok(SqlValue::Null);
                            }
                            a % b
                        }
                        _ => unreachable!(),
                    };
                    Ok(SqlValue::Integer(res))
                }
                _ => {
                    let a = value_to_f64(&l)?;
                    let b = value_to_f64(&r)?;
                    let res = match op {
                        BinOp::Add => a + b,
                        BinOp::Sub => a - b,
                        BinOp::Mul => a * b,
                        BinOp::Div => {
                            if b == 0.0 {
                                return Ok(SqlValue::Null);
                            }
                            a / b
                        }
                        BinOp::Mod => a % b,
                        _ => unreachable!(),
                    };
                    Ok(SqlValue::Real(res))
                }
            }
        }
    }
}

fn is_truthy(v: &SqlValue) -> bool {
    match v {
        SqlValue::Null => false,
        SqlValue::Integer(i) => *i != 0,
        SqlValue::Real(f) => *f != 0.0,
        SqlValue::Text(s) => !s.is_empty() && s != "0",
        SqlValue::Blob(b) => !b.is_empty(),
    }
}

fn values_equal(a: &SqlValue, b: &SqlValue) -> bool {
    if matches!(a, SqlValue::Null) || matches!(b, SqlValue::Null) {
        return false;
    }
    compare_sql_values(a, b) == Ordering::Equal
}

fn compare_sql_values(a: &SqlValue, b: &SqlValue) -> Ordering {
    match (a, b) {
        (SqlValue::Null, SqlValue::Null) => Ordering::Equal,
        (SqlValue::Null, _) => Ordering::Less,
        (_, SqlValue::Null) => Ordering::Greater,
        (SqlValue::Integer(x), SqlValue::Integer(y)) => x.cmp(y),
        (SqlValue::Real(x), SqlValue::Real(y)) => x.total_cmp(y),
        (SqlValue::Integer(x), SqlValue::Real(y)) => (*x as f64).total_cmp(y),
        (SqlValue::Real(x), SqlValue::Integer(y)) => x.total_cmp(&(*y as f64)),
        (SqlValue::Text(x), SqlValue::Text(y)) => x.cmp(y),
        (SqlValue::Blob(x), SqlValue::Blob(y)) => x.cmp(y),
        _ => value_to_string(a).cmp(&value_to_string(b)),
    }
}

fn value_to_string(v: &SqlValue) -> String {
    match v {
        SqlValue::Null => String::new(),
        SqlValue::Integer(i) => i.to_string(),
        SqlValue::Real(f) => f.to_string(),
        SqlValue::Text(s) => s.clone(),
        SqlValue::Blob(b) => String::from_utf8_lossy(b).into_owned(),
    }
}

fn value_key(v: &SqlValue) -> String {
    match v {
        SqlValue::Null => "N:".into(),
        SqlValue::Integer(i) => format!("I:{i}"),
        SqlValue::Real(f) => format!("R:{f}"),
        SqlValue::Text(s) => format!("T:{s}"),
        SqlValue::Blob(b) => format!("B:{b:?}"),
    }
}

fn value_to_i64(v: &SqlValue) -> Result<i64, SqlError> {
    match v {
        SqlValue::Integer(i) => Ok(*i),
        SqlValue::Real(f) => Ok(*f as i64),
        SqlValue::Text(s) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| SqlError::Query(format!("cannot convert `{s}` to integer"))),
        other => Err(SqlError::Query(format!("expected integer, got {other:?}"))),
    }
}

fn value_to_f64(v: &SqlValue) -> Result<f64, SqlError> {
    match v {
        SqlValue::Integer(i) => Ok(*i as f64),
        SqlValue::Real(f) => Ok(*f),
        SqlValue::Text(s) => s
            .trim()
            .parse::<f64>()
            .map_err(|_| SqlError::Query(format!("cannot convert `{s}` to real"))),
        other => Err(SqlError::Query(format!("expected number, got {other:?}"))),
    }
}

fn sqlite_like(text: &str, pattern: &str) -> bool {
    let t: Vec<char> = text.to_lowercase().chars().collect();
    let p: Vec<char> = pattern.to_lowercase().chars().collect();
    let (mut ti, mut pi) = (0, 0);
    let (mut star_p, mut star_t) = (None, 0);

    while ti < t.len() {
        if pi < p.len() && p[pi] == '%' {
            star_p = Some(pi);
            star_t = ti;
            pi += 1;
        } else if pi < p.len() && (p[pi] == '_' || p[pi] == t[ti]) {
            ti += 1;
            pi += 1;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_t += 1;
            ti = star_t;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '%' {
        pi += 1;
    }
    pi == p.len()
}
