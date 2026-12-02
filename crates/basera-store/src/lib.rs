//! Resources and the journal in one SQLite database (RFC-0001, "Journal").
//!
//! Every write to a resource and its journal event commit in one transaction, and the
//! journal's triggers refuse UPDATE and DELETE. The API is synchronous; async callers run it
//! on a blocking thread.

mod migrate;

use basera_api::{Object, ObjectMeta};
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::broadcast;

pub use migrate::LATEST_SCHEMA;

pub const EVENT_APPLIED: &str = "applied";
pub const EVENT_STATUS: &str = "status";
pub const EVENT_DELETED: &str = "deleted";

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("{0} not found")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("rejected: {0}")]
    Rejected(String),
    #[error("database schema version {found} is newer than this build supports ({supported})")]
    SchemaTooNew { found: i64, supported: i64 },
    #[error("store lock poisoned by a panic in another thread")]
    Poisoned,
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("syncing the write-ahead log: {0}")]
    Sync(#[from] std::io::Error),
    #[error("corrupt timestamp {0:?}")]
    Timestamp(String),
}

pub type Result<T> = std::result::Result<T, StoreError>;

/// Identifies one object. Platform-scoped kinds use an empty tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Key<'a> {
    pub tenant: &'a str,
    pub group: &'a str,
    pub kind: &'a str,
    pub name: &'a str,
}

impl std::fmt::Display for Key<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{} {:?}", self.kind, self.group, self.name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Created,
    Updated,
    Unchanged,
}

#[derive(Debug)]
pub struct Apply<'a> {
    pub key: Key<'a>,
    pub api_version: &'a str,
    pub spec: &'a Value,
    pub labels: &'a BTreeMap<String, String>,
    /// Status for a new object; existing objects keep theirs.
    pub initial_status: Value,
    /// When set, the write succeeds only if the object exists at exactly this version.
    pub expected_rv: Option<i64>,
    pub principal: &'a str,
    /// The uid a new object gets instead of a fresh one; an existing object keeps its own.
    pub uid: Option<&'a str>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StoredEvent {
    pub seq: i64,
    pub object_seq: i64,
    pub tenant: String,
    pub group: String,
    pub kind: String,
    pub name: String,
    pub uid: String,
    pub event_type: String,
    pub principal: String,
    pub at: DateTime<Utc>,
    pub payload: Value,
}

/// A journal entry that is not a resource write: tool calls, file writes, denials.
#[derive(Debug)]
pub struct NewEvent<'a> {
    pub key: Key<'a>,
    pub uid: &'a str,
    pub event_type: &'a str,
    pub principal: &'a str,
    pub payload: &'a Value,
}

/// An API token's record. The secret itself is never stored.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TokenRecord {
    pub id: String,
    pub name: String,
    pub tenant: String,
    pub platform_admin: bool,
    #[serde(skip)]
    pub secret_sha256: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    /// Details its callers' audit events carry.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub labels: std::collections::BTreeMap<String, String>,
}

fn row_to_token(r: &rusqlite::Row<'_>) -> rusqlite::Result<TokenRecord> {
    let ts = |s: Option<String>| {
        s.and_then(|s| DateTime::parse_from_rfc3339(&s).ok())
            .map(|d| d.with_timezone(&Utc))
    };
    Ok(TokenRecord {
        id: r.get(0)?,
        name: r.get(1)?,
        tenant: r.get(2)?,
        platform_admin: r.get::<_, i64>(3)? != 0,
        secret_sha256: r.get(4)?,
        created_at: ts(r.get(5)?).unwrap_or_default(),
        expires_at: ts(r.get(6)?),
        revoked_at: ts(r.get(7)?),
        labels: serde_json::from_str(&r.get::<_, String>(8)?).unwrap_or_default(),
    })
}

/// Where a slug leads: one exposed port of one agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortRoute {
    pub tenant: String,
    pub name: String,
    pub port: u16,
    pub public: bool,
}

const TOKEN_COLUMNS: &str =
    "id, name, tenant, platform_admin, secret_sha256, created_at, expires_at, revoked_at, labels";

/// One write in a [`Store::commit_batch`].
#[derive(Debug)]
pub enum BatchItem<'a> {
    Event(NewEvent<'a>),
    Status {
        key: Key<'a>,
        status: Value,
        principal: &'a str,
        check: fn(&Value, &Value) -> std::result::Result<(), String>,
    },
}

#[derive(Debug)]
pub struct Store {
    conn: Mutex<Connection>,
    /// Read-only connections for queries, so reads never wait behind a writer's fsync (WAL
    /// lets readers proceed during a write). Empty for in-memory stores, which read through
    /// the writer.
    readers: Vec<Mutex<Connection>>,
    next_reader: std::sync::atomic::AtomicUsize,
    events: broadcast::Sender<StoredEvent>,
    sync: GroupSync,
}

/// Group commit: commits don't fsync one by one; a writer waits, after releasing the
/// connection, for one fsync of the write-ahead log that covers its commit. Writers that commit
/// while an fsync runs share the next one, so a burst of writes costs a few fsyncs, and a write
/// is still on disk before it is acknowledged (RFC-0001 N7).
#[derive(Debug, Default)]
struct GroupSync {
    /// The write-ahead log to fsync; `None` where each commit syncs itself (synchronous=FULL).
    wal: Option<PathBuf>,
    /// Commits so far, numbered in commit order under the writer lock.
    committed: AtomicU64,
    /// The last commit an fsync covered; held while an fsync runs.
    synced: Mutex<u64>,
    fsyncs: AtomicU64,
}

const READERS: usize = 4;

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        // Linux fsync reaches the media; on macOS only F_FULLFSYNC does, so each commit keeps
        // syncing itself there.
        let wal = cfg!(target_os = "linux").then(|| {
            let mut w = path.as_os_str().to_owned();
            w.push("-wal");
            PathBuf::from(w)
        });
        let mut store = Self::init(Connection::open(path)?, wal)?;
        for _ in 0..READERS {
            let r = Connection::open_with_flags(
                path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?;
            r.busy_timeout(std::time::Duration::from_secs(5))?;
            store.readers.push(Mutex::new(r));
        }
        Ok(store)
    }

    pub fn open_in_memory() -> Result<Self> {
        Self::init(Connection::open_in_memory()?, None)
    }

    fn init(mut conn: Connection, wal: Option<PathBuf>) -> Result<Self> {
        // An acknowledged write must survive power loss (RFC-0001 N7): FULL syncs every commit;
        // NORMAL leaves it to the group sync below (SQLite still syncs around checkpoints).
        conn.pragma_update(None, "journal_mode", "WAL")?;
        let level = if wal.is_some() { "NORMAL" } else { "FULL" };
        conn.pragma_update(None, "synchronous", level)?;
        // macOS fsync() leaves data in the drive cache; only F_FULLFSYNC reaches the media.
        #[cfg(target_os = "macos")]
        {
            conn.pragma_update(None, "fullfsync", "ON")?;
            conn.pragma_update(None, "checkpoint_fullfsync", "ON")?;
        }
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        migrate::run(&mut conn)?;
        let (events, _) = broadcast::channel(1024);
        let store = Self {
            conn: Mutex::new(conn),
            readers: vec![],
            next_reader: Default::default(),
            events,
            sync: GroupSync {
                wal,
                ..Default::default()
            },
        };
        // The migrations committed without a sync of their own.
        store.sync_wal()?;
        Ok(store)
    }

    /// Numbers a commit just made; called while holding the writer connection.
    fn committed(&self) -> u64 {
        self.sync.committed.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Returns once commit `seq` is on disk, sharing one fsync with every writer it covers.
    fn durable(&self, seq: u64) -> Result<()> {
        if self.sync.wal.is_none() {
            return Ok(());
        }
        let mut synced = self.sync.synced.lock().map_err(|_| StoreError::Poisoned)?;
        if *synced >= seq {
            return Ok(());
        }
        let upto = self.sync.committed.load(Ordering::SeqCst);
        self.sync_wal()?;
        *synced = upto;
        Ok(())
    }

    fn sync_wal(&self) -> Result<()> {
        let Some(wal) = &self.sync.wal else {
            return Ok(());
        };
        match std::fs::File::open(wal) {
            Ok(f) => f.sync_data()?,
            // No log: everything was checkpointed, and SQLite synced the database then.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        self.sync.fsyncs.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// WAL fsyncs made so far by group commit.
    #[cfg(all(test, target_os = "linux"))]
    fn fsyncs(&self) -> u64 {
        self.sync.fsyncs.load(Ordering::Relaxed)
    }

    /// Live journal events committed after this call. A lagging receiver gets
    /// `RecvError::Lagged` and should re-read from the database.
    pub fn subscribe(&self) -> broadcast::Receiver<StoredEvent> {
        self.events.subscribe()
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        self.conn.lock().map_err(|_| StoreError::Poisoned)
    }

    /// A connection for reads: a free reader if there is one, else the next in turn.
    fn read(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        if self.readers.is_empty() {
            return self.lock();
        }
        for r in &self.readers {
            if let Ok(g) = r.try_lock() {
                return Ok(g);
            }
        }
        let i = self
            .next_reader
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            % self.readers.len();
        self.readers[i].lock().map_err(|_| StoreError::Poisoned)
    }

    pub fn apply(&self, a: Apply<'_>) -> Result<(Object, Outcome)> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let current = select(&tx, a.key)?;
        let now = Utc::now();
        let (mut obj, outcome) = match current {
            None => {
                if a.expected_rv.is_some() {
                    return Err(StoreError::Conflict(format!(
                        "{} does not exist; omit resourceVersion to create it",
                        a.key
                    )));
                }
                let obj = Object {
                    api_version: a.api_version.to_owned(),
                    kind: a.key.kind.to_owned(),
                    metadata: ObjectMeta {
                        name: a.key.name.to_owned(),
                        tenant: tenant_opt(a.key.tenant),
                        uid: Some(
                            a.uid
                                .map(str::to_owned)
                                .unwrap_or_else(|| uuid::Uuid::now_v7().to_string()),
                        ),
                        generation: Some(1),
                        resource_version: None,
                        labels: a.labels.clone(),
                        created_at: Some(now),
                        updated_at: Some(now),
                    },
                    spec: a.spec.clone(),
                    status: a.initial_status,
                };
                (obj, Outcome::Created)
            }
            Some(cur) => {
                check_rv(a.key, &cur, a.expected_rv)?;
                let spec_changed = &cur.spec != a.spec;
                if !spec_changed
                    && &cur.metadata.labels == a.labels
                    && cur.api_version == a.api_version
                {
                    return Ok((cur, Outcome::Unchanged));
                }
                let mut obj = cur;
                obj.api_version = a.api_version.to_owned();
                obj.spec = a.spec.clone();
                obj.metadata.labels = a.labels.clone();
                obj.metadata.generation = obj.metadata.generation.map(|g| g + spec_changed as i64);
                obj.metadata.updated_at = Some(now);
                (obj, Outcome::Updated)
            }
        };
        let uid = obj.metadata.uid.clone().unwrap_or_default();
        let ev = insert_event(
            &tx,
            a.key,
            &uid,
            EVENT_APPLIED,
            a.principal,
            &object_payload(&obj)?,
            now,
        )?;
        obj.metadata.resource_version = Some(ev.seq.to_string());
        upsert(&tx, a.key, &obj, ev.seq)?;
        tx.commit()?;
        let seq = self.committed();
        drop(conn);
        self.durable(seq)?;
        let _ = self.events.send(ev);
        Ok((obj, outcome))
    }

    /// Recreates `obj` as it was, uid and status included, for recovery from a snapshot. Returns
    /// false, changing nothing, when an object already has that key.
    pub fn restore(&self, key: Key<'_>, obj: &Object, principal: &str) -> Result<bool> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if select(&tx, key)?.is_some() {
            return Ok(false);
        }
        let now = Utc::now();
        let mut obj = obj.clone();
        obj.kind = key.kind.to_owned();
        obj.metadata.name = key.name.to_owned();
        obj.metadata.tenant = tenant_opt(key.tenant);
        obj.metadata.generation = Some(obj.metadata.generation.unwrap_or(1));
        obj.metadata.created_at = Some(obj.metadata.created_at.unwrap_or(now));
        obj.metadata.updated_at = Some(now);
        let uid = obj
            .metadata
            .uid
            .get_or_insert_with(|| uuid::Uuid::now_v7().to_string())
            .clone();
        let ev = insert_event(
            &tx,
            key,
            &uid,
            EVENT_APPLIED,
            principal,
            &object_payload(&obj)?,
            now,
        )?;
        obj.metadata.resource_version = Some(ev.seq.to_string());
        upsert(&tx, key, &obj, ev.seq)?;
        tx.commit()?;
        let seq = self.committed();
        drop(conn);
        self.durable(seq)?;
        let _ = self.events.send(ev);
        Ok(true)
    }

    /// Replaces `status`. `check` sees the old and new status and may refuse the change, which
    /// is how kind-specific rules such as the agent state machine are enforced atomically.
    pub fn update_status(
        &self,
        key: Key<'_>,
        status: Value,
        expected_rv: Option<i64>,
        principal: &str,
        check: impl FnOnce(&Value, &Value) -> std::result::Result<(), String>,
    ) -> Result<(Object, Outcome)> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let (obj, outcome, ev) = status_in(&tx, key, status, expected_rv, principal, check)?;
        tx.commit()?;
        let seq = self.committed();
        drop(conn);
        self.durable(seq)?;
        if let Some(ev) = ev {
            let _ = self.events.send(ev);
        }
        Ok((obj, outcome))
    }

    /// Journal entries and status changes in one transaction: one fsync for all of them, in
    /// order. A status change its `check` refuses (or whose object is gone) is skipped and
    /// reported in its slot; the rest still commit.
    pub fn commit_batch(&self, items: Vec<BatchItem<'_>>) -> Result<Vec<Result<()>>> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let now = Utc::now();
        let mut sent = vec![];
        let mut results = Vec::with_capacity(items.len());
        for item in items {
            match item {
                BatchItem::Event(e) => {
                    sent.push(insert_event(
                        &tx,
                        e.key,
                        e.uid,
                        e.event_type,
                        e.principal,
                        e.payload,
                        now,
                    )?);
                    results.push(Ok(()));
                }
                BatchItem::Status {
                    key,
                    status,
                    principal,
                    check,
                } => match status_in(&tx, key, status, None, principal, check) {
                    Ok((_, _, ev)) => {
                        sent.extend(ev);
                        results.push(Ok(()));
                    }
                    Err(
                        e @ (StoreError::Rejected(_)
                        | StoreError::NotFound(_)
                        | StoreError::Conflict(_)),
                    ) => results.push(Err(e)),
                    Err(e) => return Err(e),
                },
            }
        }
        tx.commit()?;
        let seq = self.committed();
        drop(conn);
        self.durable(seq)?;
        for ev in sent {
            let _ = self.events.send(ev);
        }
        Ok(results)
    }

    /// Removes the object. Its journal stays, ending with a `deleted` event carrying the last state.
    pub fn delete(
        &self,
        key: Key<'_>,
        expected_rv: Option<i64>,
        principal: &str,
    ) -> Result<Object> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let mut obj = select(&tx, key)?.ok_or_else(|| StoreError::NotFound(key.to_string()))?;
        check_rv(key, &obj, expected_rv)?;
        let uid = obj.metadata.uid.clone().unwrap_or_default();
        let ev = insert_event(
            &tx,
            key,
            &uid,
            EVENT_DELETED,
            principal,
            &object_payload(&obj)?,
            Utc::now(),
        )?;
        tx.execute(
            "DELETE FROM resources WHERE tenant=?1 AND api_group=?2 AND kind=?3 AND name=?4",
            params![key.tenant, key.group, key.kind, key.name],
        )?;
        sync_ports(&tx, key, &Value::Null)?;
        tx.commit()?;
        let seq = self.committed();
        drop(conn);
        self.durable(seq)?;
        obj.metadata.resource_version = Some(ev.seq.to_string());
        let _ = self.events.send(ev);
        Ok(obj)
    }

    /// `e.uid` must come from an object the server resolved for the caller's tenant, never from
    /// a request or a sandbox, or a caller could write into another tenant's journal.
    pub fn append(&self, e: NewEvent<'_>) -> Result<StoredEvent> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let ev = insert_event(
            &tx,
            e.key,
            e.uid,
            e.event_type,
            e.principal,
            e.payload,
            Utc::now(),
        )?;
        tx.commit()?;
        let seq = self.committed();
        drop(conn);
        self.durable(seq)?;
        let _ = self.events.send(ev.clone());
        Ok(ev)
    }

    /// Appends several events in one transaction, so they share one fsync. Group commit for
    /// callers that journal concurrently; the same rule about `uid` applies as for `append`.
    pub fn append_batch(&self, events: &[NewEvent<'_>]) -> Result<Vec<StoredEvent>> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let now = Utc::now();
        let mut out = Vec::with_capacity(events.len());
        for e in events {
            out.push(insert_event(
                &tx,
                e.key,
                e.uid,
                e.event_type,
                e.principal,
                e.payload,
                now,
            )?);
        }
        tx.commit()?;
        let seq = self.committed();
        drop(conn);
        self.durable(seq)?;
        for ev in &out {
            let _ = self.events.send(ev.clone());
        }
        Ok(out)
    }

    pub fn create_token(&self, t: &TokenRecord) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            &format!(
                "INSERT INTO tokens ({TOKEN_COLUMNS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, ?8)"
            ),
            params![
                t.id,
                t.name,
                t.tenant,
                t.platform_admin as i64,
                t.secret_sha256,
                t.created_at.to_rfc3339(),
                t.expires_at.map(|d| d.to_rfc3339()),
                serde_json::to_string(&t.labels).unwrap_or_else(|_| "{}".into())
            ],
        )?;
        let seq = self.committed();
        drop(conn);
        self.durable(seq)
    }

    /// Inserts or replaces a token by id, clearing any revocation: for tokens whose secret
    /// comes from outside the daemon and may be rotated under the same id.
    pub fn put_token(&self, t: &TokenRecord) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            &format!(
                "INSERT INTO tokens ({TOKEN_COLUMNS}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, ?8) \
                 ON CONFLICT(id) DO UPDATE SET name=excluded.name, tenant=excluded.tenant, \
                 platform_admin=excluded.platform_admin, secret_sha256=excluded.secret_sha256, \
                 created_at=excluded.created_at, expires_at=excluded.expires_at, revoked_at=NULL, \
                 labels=excluded.labels"
            ),
            params![
                t.id,
                t.name,
                t.tenant,
                t.platform_admin as i64,
                t.secret_sha256,
                t.created_at.to_rfc3339(),
                t.expires_at.map(|d| d.to_rfc3339()),
                serde_json::to_string(&t.labels).unwrap_or_else(|_| "{}".into())
            ],
        )?;
        let seq = self.committed();
        drop(conn);
        self.durable(seq)
    }

    pub fn token(&self, id: &str) -> Result<Option<TokenRecord>> {
        let conn = self.read()?;
        let mut stmt =
            conn.prepare_cached(&format!("SELECT {TOKEN_COLUMNS} FROM tokens WHERE id=?1"))?;
        let mut rows = stmt.query_map(params![id], row_to_token)?;
        Ok(rows.next().transpose()?)
    }

    /// The exposed port `slug` names, from any tenant's agents.
    pub fn port(&self, slug: &str) -> Result<Option<PortRoute>> {
        let conn = self.read()?;
        let mut stmt =
            conn.prepare_cached("SELECT tenant, name, port, public FROM ports WHERE slug=?1")?;
        Ok(stmt
            .query_row(params![slug], |r| {
                Ok(PortRoute {
                    tenant: r.get(0)?,
                    name: r.get(1)?,
                    port: r.get(2)?,
                    public: r.get::<_, i64>(3)? != 0,
                })
            })
            .optional()?)
    }

    pub fn tokens(&self) -> Result<Vec<TokenRecord>> {
        let conn = self.read()?;
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {TOKEN_COLUMNS} FROM tokens ORDER BY created_at"
        ))?;
        Ok(stmt
            .query_map([], row_to_token)?
            .collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Marks a token revoked. Returns false if there was no such live token.
    pub fn revoke_token(&self, id: &str) -> Result<bool> {
        let conn = self.lock()?;
        let n = conn.execute(
            "UPDATE tokens SET revoked_at=?2 WHERE id=?1 AND revoked_at IS NULL",
            params![id, Utc::now().to_rfc3339()],
        )?;
        let seq = self.committed();
        drop(conn);
        self.durable(seq)?;
        Ok(n > 0)
    }

    pub fn get(&self, key: Key<'_>) -> Result<Option<Object>> {
        let conn = self.read()?;
        select(&conn, key)
    }

    /// Every object of one kind in one tenant, by name, plus the journal head to start a watch from.
    pub fn list_all(&self, tenant: &str, group: &str, kind: &str) -> Result<(Vec<Object>, i64)> {
        let (objs, head, _) = self.list_page(tenant, group, kind, None, i64::MAX)?;
        Ok((objs, head))
    }

    /// One page of objects with names after `after`, plus the journal head and whether more remain.
    pub fn list_page(
        &self,
        tenant: &str,
        group: &str,
        kind: &str,
        after: Option<&str>,
        limit: i64,
    ) -> Result<(Vec<Object>, i64, bool)> {
        let mut guard = self.read()?;
        // One read transaction, so the head matches the rows exactly: a watch that starts
        // from it can neither miss nor repeat a write.
        let conn = guard.transaction()?;
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {COLUMNS} FROM resources WHERE tenant=?1 AND api_group=?2 AND kind=?3 AND name>?4 \
             ORDER BY name LIMIT ?5"
        ))?;
        // Fetch one extra row to learn whether another page exists without a second query.
        let mut objs = stmt
            .query_map(
                params![
                    tenant,
                    group,
                    kind,
                    after.unwrap_or(""),
                    limit.saturating_add(1)
                ],
                row_to_object,
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        let more = objs.len() as i64 > limit;
        objs.truncate(limit.max(0) as usize);
        Ok((objs, head(&conn)?, more))
    }

    /// Every object of one kind in every tenant: controllers use it to recover after a restart.
    pub fn list_kind(&self, group: &str, kind: &str) -> Result<Vec<Object>> {
        let conn = self.read()?;
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {COLUMNS} FROM resources WHERE api_group=?1 AND kind=?2 ORDER BY tenant, name"
        ))?;
        stmt.query_map(params![group, kind], row_to_object)?
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .collect()
    }

    /// Objects of one kind across every tenant; used to refuse deleting a definition in use.
    pub fn count_kind(&self, group: &str, kind: &str) -> Result<i64> {
        let conn = self.read()?;
        Ok(conn.query_row(
            "SELECT COUNT(*) FROM resources WHERE api_group=?1 AND kind=?2",
            params![group, kind],
            |r| r.get(0),
        )?)
    }

    pub fn head_seq(&self) -> Result<i64> {
        head(&*self.read()?)
    }

    /// Journal of one object (by uid, so it works after deletion), oldest first.
    pub fn events_for_uid(
        &self,
        uid: &str,
        after_object_seq: i64,
        limit: i64,
    ) -> Result<Vec<StoredEvent>> {
        let conn = self.read()?;
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS} FROM events WHERE uid=?1 AND object_seq>?2 ORDER BY object_seq LIMIT ?3"
        ))?;
        collect_events(stmt.query_map(params![uid, after_object_seq, limit], row_to_event)?)
    }

    /// One tenant's events of one kind after a global sequence, oldest first; a watch's catch-up
    /// read. Filtering by tenant in SQL keeps a watcher from loading other tenants' payloads.
    pub fn events_after(
        &self,
        tenant: &str,
        group: &str,
        kind: &str,
        after_seq: i64,
        limit: i64,
    ) -> Result<Vec<StoredEvent>> {
        let conn = self.read()?;
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS} FROM events WHERE tenant=?1 AND api_group=?2 AND kind=?3 AND seq>?4 \
             ORDER BY seq LIMIT ?5"
        ))?;
        collect_events(
            stmt.query_map(params![tenant, group, kind, after_seq, limit], row_to_event)?,
        )
    }

    /// Every tenant's events of one kind after a global sequence (or one tenant's), oldest
    /// first: what an export reads. One writer assigns sequences in commit order, so a reader
    /// that moves past a sequence never misses an earlier one.
    pub fn events_after_all(
        &self,
        group: &str,
        kind: &str,
        after_seq: i64,
        tenant: Option<&str>,
        limit: i64,
    ) -> Result<Vec<StoredEvent>> {
        let conn = self.read()?;
        let mut stmt = conn.prepare_cached(&format!(
            "SELECT {EVENT_COLUMNS} FROM events WHERE api_group=?1 AND kind=?2 AND seq>?3 \
             AND (?4 IS NULL OR tenant=?4) ORDER BY seq LIMIT ?5"
        ))?;
        collect_events(
            stmt.query_map(params![group, kind, after_seq, tenant, limit], row_to_event)?,
        )
    }
}

const COLUMNS: &str = "tenant, api_group, kind, name, uid, api_version, generation, resource_version, \
                       spec, status, labels, created_at, updated_at";
const EVENT_COLUMNS: &str =
    "seq, object_seq, tenant, api_group, kind, name, uid, type, principal, payload, at";

fn tenant_opt(t: &str) -> Option<String> {
    (!t.is_empty()).then(|| t.to_owned())
}

fn ts(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn parse_ts(s: String) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(&s)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|_| StoreError::Timestamp(s))
}

/// The body of a status change, inside the caller's transaction.
fn status_in(
    tx: &rusqlite::Transaction<'_>,
    key: Key<'_>,
    status: Value,
    expected_rv: Option<i64>,
    principal: &str,
    check: impl FnOnce(&Value, &Value) -> std::result::Result<(), String>,
) -> Result<(Object, Outcome, Option<StoredEvent>)> {
    let mut obj = select(tx, key)?.ok_or_else(|| StoreError::NotFound(key.to_string()))?;
    check_rv(key, &obj, expected_rv)?;
    check(&obj.status, &status).map_err(StoreError::Rejected)?;
    if obj.status == status {
        return Ok((obj, Outcome::Unchanged, None));
    }
    let now = Utc::now();
    obj.status = status;
    obj.metadata.updated_at = Some(now);
    let uid = obj.metadata.uid.clone().unwrap_or_default();
    let ev = insert_event(
        tx,
        key,
        &uid,
        EVENT_STATUS,
        principal,
        &object_payload(&obj)?,
        now,
    )?;
    obj.metadata.resource_version = Some(ev.seq.to_string());
    upsert(tx, key, &obj, ev.seq)?;
    Ok((obj, Outcome::Updated, Some(ev)))
}

fn head(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0))?)
}

fn check_rv(key: Key<'_>, cur: &Object, expected: Option<i64>) -> Result<()> {
    match expected {
        Some(rv) if Some(rv) != cur.resource_version() => Err(StoreError::Conflict(format!(
            "{key} is at resourceVersion {}, not {rv}",
            cur.metadata.resource_version.as_deref().unwrap_or("?")
        ))),
        _ => Ok(()),
    }
}

/// Snapshots omit resourceVersion: it is the event's own seq, filled in on read.
fn object_payload(obj: &Object) -> Result<Value> {
    let mut v = serde_json::to_value(obj)?;
    if let Some(m) = v.get_mut("metadata").and_then(Value::as_object_mut) {
        m.remove("resourceVersion");
    }
    // The journal is append-only and read widely: secrets stay in the object alone.
    if obj.api_version.starts_with("basera.dev/")
        && let Some(spec) = v.get_mut("spec")
    {
        basera_api::secrets::redact_spec(&obj.kind, spec);
    }
    Ok(v)
}

fn select(conn: &Connection, key: Key<'_>) -> Result<Option<Object>> {
    let mut stmt = conn.prepare_cached(&format!(
        "SELECT {COLUMNS} FROM resources WHERE tenant=?1 AND api_group=?2 AND kind=?3 AND name=?4"
    ))?;
    stmt.query_row(
        params![key.tenant, key.group, key.kind, key.name],
        row_to_object,
    )
    .optional()?
    .transpose()
}

fn row_to_object(r: &Row<'_>) -> rusqlite::Result<Result<Object>> {
    let tenant: String = r.get(0)?;
    let spec: String = r.get(8)?;
    let status: String = r.get(9)?;
    let labels: String = r.get(10)?;
    let created: String = r.get(11)?;
    let updated: String = r.get(12)?;
    let rv: i64 = r.get(7)?;
    let meta = (|| -> Result<ObjectMeta> {
        Ok(ObjectMeta {
            name: r.get(3)?,
            tenant: tenant_opt(&tenant),
            uid: Some(r.get(4)?),
            generation: Some(r.get(6)?),
            resource_version: Some(rv.to_string()),
            labels: serde_json::from_str(&labels)?,
            created_at: Some(parse_ts(created)?),
            updated_at: Some(parse_ts(updated)?),
        })
    })();
    Ok((|| {
        Ok(Object {
            api_version: r.get(5)?,
            kind: r.get(2)?,
            metadata: meta?,
            spec: serde_json::from_str(&spec)?,
            status: serde_json::from_str(&status)?,
        })
    })())
}

fn upsert(tx: &Transaction<'_>, key: Key<'_>, obj: &Object, rv: i64) -> Result<()> {
    let m = &obj.metadata;
    tx.execute(
        "INSERT INTO resources (tenant, api_group, kind, name, uid, api_version, generation, \
         resource_version, spec, status, labels, created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13) \
         ON CONFLICT (tenant, api_group, kind, name) DO UPDATE SET \
         api_version=excluded.api_version, generation=excluded.generation, \
         resource_version=excluded.resource_version, spec=excluded.spec, status=excluded.status, \
         labels=excluded.labels, updated_at=excluded.updated_at",
        params![
            key.tenant,
            key.group,
            key.kind,
            key.name,
            m.uid.as_deref().unwrap_or_default(),
            obj.api_version,
            m.generation.unwrap_or(1),
            rv,
            serde_json::to_string(&obj.spec)?,
            serde_json::to_string(&obj.status)?,
            serde_json::to_string(&m.labels)?,
            ts(m.created_at.unwrap_or_else(Utc::now)),
            ts(m.updated_at.unwrap_or_else(Utc::now)),
        ],
    )?;
    sync_ports(tx, key, &obj.spec)
}

/// Makes the `ports` table match an agent's `spec.ports`. Slugs are filled in by the server
/// before a write; a slug another agent holds fails the whole write.
fn sync_ports(tx: &Transaction<'_>, key: Key<'_>, spec: &Value) -> Result<()> {
    if key.group != basera_api::GROUP || key.kind != "Agent" {
        return Ok(());
    }
    tx.execute(
        "DELETE FROM ports WHERE tenant=?1 AND name=?2",
        params![key.tenant, key.name],
    )?;
    for p in spec["ports"].as_array().into_iter().flatten() {
        let (Some(slug), Some(port)) = (p["slug"].as_str(), p["port"].as_u64()) else {
            continue;
        };
        let public = p["public"].as_bool().unwrap_or(false);
        match tx.execute(
            "INSERT INTO ports (slug, tenant, name, port, public) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![slug, key.tenant, key.name, port as i64, public as i64],
        ) {
            Err(rusqlite::Error::SqliteFailure(e, _))
                if e.code == rusqlite::ErrorCode::ConstraintViolation =>
            {
                return Err(StoreError::Conflict(format!(
                    "slug {slug:?} is taken by another agent"
                )));
            }
            r => {
                r?;
            }
        }
    }
    Ok(())
}

fn insert_event(
    tx: &Transaction<'_>,
    key: Key<'_>,
    uid: &str,
    event_type: &str,
    principal: &str,
    payload: &Value,
    at: DateTime<Utc>,
) -> Result<StoredEvent> {
    // Gapless because the store has a single writer and this runs inside its transaction.
    let object_seq: i64 = tx.query_row(
        "SELECT COALESCE(MAX(object_seq), 0) + 1 FROM events WHERE uid=?1",
        params![uid],
        |r| r.get(0),
    )?;
    tx.execute(
        "INSERT INTO events (tenant, api_group, kind, name, uid, object_seq, type, principal, payload, at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            key.tenant,
            key.group,
            key.kind,
            key.name,
            uid,
            object_seq,
            event_type,
            principal,
            serde_json::to_string(payload)?,
            ts(at),
        ],
    )?;
    Ok(StoredEvent {
        seq: tx.last_insert_rowid(),
        object_seq,
        tenant: key.tenant.to_owned(),
        group: key.group.to_owned(),
        kind: key.kind.to_owned(),
        name: key.name.to_owned(),
        uid: uid.to_owned(),
        event_type: event_type.to_owned(),
        principal: principal.to_owned(),
        at,
        payload: payload.clone(),
    })
}

fn row_to_event(r: &Row<'_>) -> rusqlite::Result<Result<StoredEvent>> {
    let payload: String = r.get(9)?;
    let at: String = r.get(10)?;
    let ev = StoredEvent {
        seq: r.get(0)?,
        object_seq: r.get(1)?,
        tenant: r.get(2)?,
        group: r.get(3)?,
        kind: r.get(4)?,
        name: r.get(5)?,
        uid: r.get(6)?,
        event_type: r.get(7)?,
        principal: r.get(8)?,
        at: Utc::now(),
        payload: Value::Null,
    };
    Ok((|| {
        Ok(StoredEvent {
            at: parse_ts(at)?,
            payload: serde_json::from_str(&payload)?,
            ..ev
        })
    })())
}

fn collect_events(
    rows: impl Iterator<Item = rusqlite::Result<Result<StoredEvent>>>,
) -> Result<Vec<StoredEvent>> {
    rows.collect::<std::result::Result<Vec<_>, _>>()?
        .into_iter()
        .collect()
}

#[cfg(test)]
mod tests;
