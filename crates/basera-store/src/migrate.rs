use crate::{Result, StoreError};
use rusqlite::Connection;

/// Forward-only, applied in order; the database's `user_version` records the last one.
const MIGRATIONS: &[&str] = &[
    include_str!("../migrations/0001_init.sql"),
    include_str!("../migrations/0002_events_tenant_index.sql"),
    include_str!("../migrations/0003_tokens.sql"),
    include_str!("../migrations/0004_ports.sql"),
    include_str!("../migrations/0005_token_labels.sql"),
];

pub const LATEST_SCHEMA: i64 = MIGRATIONS.len() as i64;

pub(crate) fn run(conn: &mut Connection) -> Result<()> {
    let current: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    // An older binary must not write rows a newer schema expects in another shape.
    if current > LATEST_SCHEMA {
        return Err(StoreError::SchemaTooNew {
            found: current,
            supported: LATEST_SCHEMA,
        });
    }
    for (i, sql) in MIGRATIONS.iter().enumerate().skip(current as usize) {
        let tx = conn.transaction()?;
        tx.execute_batch(sql)?;
        tx.pragma_update(None, "user_version", i as i64 + 1)?;
        tx.commit()?;
    }
    Ok(())
}
