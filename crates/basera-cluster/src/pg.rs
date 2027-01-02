use crate::schema::MIGRATIONS;
use crate::*;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::{Row, error::SqlState};

/// Reserves room on chunk $1 of pool $4, devices ($5) included.
const RESERVE: &str = "
update chunks set res_cpu_millis = res_cpu_millis + $2, res_memory_bytes = res_memory_bytes + $3,
                  res_devices = basera_devices_add(res_devices, $5, 1)
where id = $1 and pool = $4 and state = 'active' and not stopping and lease_until > now()
  and res_cpu_millis + $2 <= (cap_cpu_millis * cpu_overcommit)::bigint
  and res_memory_bytes + $3 <= cap_memory_bytes
  and basera_devices_fit(cap_devices, res_devices, $5)
returning id";

const RELEASE: &str = "
update chunks set res_cpu_millis = greatest(res_cpu_millis - $2, 0),
                  res_memory_bytes = greatest(res_memory_bytes - $3, 0),
                  res_devices = basera_devices_add(res_devices, $4, -1)
where id = $1";

fn devices_json(d: &Devices) -> serde_json::Value {
    serde_json::to_value(d).unwrap_or_else(|_| serde_json::json!({}))
}

fn devices_of(r: &Row, column: &str) -> Result<Devices, StoreError> {
    let v: serde_json::Value = r.try_get(column).map_err(db)?;
    Ok(serde_json::from_value(v).unwrap_or_default())
}

/// The advisory lock that elects the controller; session-scoped, so it goes with the connection.
const LEADER_LOCK: i64 = 4243;

const HOLDING: &str = "('Starting', 'Running', 'Paused')";
/// An agent a scale-down may unlink from its chunk: asleep, with its latest state stored.
const RELEASABLE: &str = "phase = 'Suspended' and snapshot_ref is not null and not snapshot_pending
                          and snapshot_current and snapshot_epoch = epoch";

/// The cluster store on Postgres.
#[derive(Clone)]
pub struct PgStore {
    pool: Pool,
    dsn: String,
    tls: bool,
}

impl std::fmt::Debug for PgStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PgStore")
    }
}

fn unavailable(e: impl std::fmt::Display) -> StoreError {
    StoreError::Unavailable(e.to_string())
}

fn db(e: tokio_postgres::Error) -> StoreError {
    // "db error" alone says nothing; carry Postgres's own message.
    let text = match e.as_db_error() {
        Some(d) => format!("{}: {}", d.code().code(), d.message()),
        None => e.to_string(),
    };
    match e.code() {
        Some(c)
            if *c == SqlState::T_R_SERIALIZATION_FAILURE || *c == SqlState::UNIQUE_VIOLATION =>
        {
            StoreError::Conflict(text)
        }
        Some(_) => StoreError::Other(text),
        None => StoreError::Unavailable(text),
    }
}

fn tls_config() -> rustls::ClientConfig {
    // ring has no post-quantum key exchange yet; moving providers is a change of its own.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    #[allow(deprecated)]
    let builder = rustls::ClientConfig::builder();
    builder.with_root_certificates(roots).with_no_client_auth()
}

fn wants_tls(dsn: &str) -> bool {
    dsn.contains("sslmode=require") || dsn.contains("sslmode=verify")
}

fn agent_row(r: &Row) -> Result<AgentRow, StoreError> {
    let phase: String = r.try_get("phase").map_err(db)?;
    Ok(AgentRow {
        tenant: r.try_get("tenant").map_err(db)?,
        name: r.try_get("name").map_err(db)?,
        uid: r.try_get("uid").map_err(db)?,
        spec: r.try_get("spec").map_err(db)?,
        phase: phase.parse().map_err(StoreError::Other)?,
        chunk_id: r.try_get("chunk_id").map_err(db)?,
        epoch: r.try_get("epoch").map_err(db)?,
        need: Need {
            cpu_millis: r.try_get("cpu_millis").map_err(db)?,
            memory_bytes: r.try_get("memory_bytes").map_err(db)?,
            disk_bytes: r.try_get("disk_bytes").map_err(db)?,
            devices: devices_of(r, "devices")?,
        },
        version: r.try_get("version").map_err(db)?,
        pool: r.try_get("pool_id").map_err(db)?,
        snapshot_ref: r.try_get("snapshot_ref").map_err(db)?,
        snapshot_epoch: r.try_get("snapshot_epoch").map_err(db)?,
        snapshot_seq: r.try_get("snapshot_seq").map_err(db)?,
        snapshot_pending: r.try_get("snapshot_pending").map_err(db)?,
        snapshot_current: r.try_get("snapshot_current").map_err(db)?,
        failure_reason: r.try_get("failure_reason").map_err(db)?,
        phase_since: r.try_get("phase_since").map_err(db)?,
        moved_from: r.try_get("moved_from").map_err(db)?,
        lost_from: r
            .try_get::<_, Option<String>>("lost_from")
            .map_err(db)?
            .map(|p| p.parse().map_err(StoreError::Other))
            .transpose()?,
    })
}

fn chunk_row(r: &Row) -> Result<ChunkRow, StoreError> {
    Ok(ChunkRow {
        id: r.try_get("id").map_err(db)?,
        pool: r.try_get("pool").map_err(db)?,
        endpoint: r.try_get("endpoint").map_err(db)?,
        labels: r.try_get("labels").map_err(db)?,
        capacity: ChunkCapacity {
            cpu_millis: r.try_get("cap_cpu_millis").map_err(db)?,
            memory_bytes: r.try_get("cap_memory_bytes").map_err(db)?,
            cpu_overcommit: r.try_get("cpu_overcommit").map_err(db)?,
            devices: devices_of(r, "cap_devices")?,
            disk: disk_of(r)?,
        },
        reserved: Need {
            cpu_millis: r.try_get("res_cpu_millis").map_err(db)?,
            memory_bytes: r.try_get("res_memory_bytes").map_err(db)?,
            disk_bytes: 0,
            devices: devices_of(r, "res_devices")?,
        },
        lease_until: r.try_get("lease_until").map_err(db)?,
        state: r.try_get("state").map_err(db)?,
        warm: r.try_get("warm").map_err(db)?,
        warm_wanted: r.try_get("warm_wanted").map_err(db)?,
        stopping: r.try_get("stopping").map_err(db)?,
    })
}

fn disk_of(r: &Row) -> Result<Option<ChunkDisk>, StoreError> {
    let Some(total_bytes) = r
        .try_get::<_, Option<i64>>("disk_total_bytes")
        .map_err(db)?
    else {
        return Ok(None);
    };
    let n = |c: &str| -> Result<i64, StoreError> {
        Ok(r.try_get::<_, Option<i64>>(c).map_err(db)?.unwrap_or(0))
    };
    Ok(Some(ChunkDisk {
        free_bytes: n("disk_free_bytes")?,
        total_bytes,
        promised_bytes: n("disk_promised_bytes")?,
        checkpoint_reserve_bytes: n("checkpoint_reserve_bytes")?,
        floor_bytes: n("disk_floor_bytes")?,
        overcommit: r
            .try_get::<_, Option<f64>>("disk_overcommit")
            .map_err(db)?
            .unwrap_or(1.0),
        reserve_checkpoints: r
            .try_get::<_, Option<bool>>("disk_reserve_checkpoints")
            .map_err(db)?
            .unwrap_or(true),
    }))
}

fn pool_row(r: &Row) -> Result<PoolRow, StoreError> {
    let tenancy: String = r.try_get("tenancy").map_err(db)?;
    Ok(PoolRow {
        id: r.try_get("id").map_err(db)?,
        tenancy: tenancy.parse().map_err(StoreError::Other)?,
        tenant: r.try_get("tenant").map_err(db)?,
        tiers: r.try_get("tiers").map_err(db)?,
    })
}

fn event_row(r: &Row) -> Result<Event, StoreError> {
    Ok(Event {
        id: r.try_get("id").map_err(db)?,
        at: r.try_get("at").map_err(db)?,
        tenant: r.try_get("tenant").map_err(db)?,
        name: r.try_get("name").map_err(db)?,
        uid: r.try_get("uid").map_err(db)?,
        epoch: r.try_get("epoch").map_err(db)?,
        kind: r.try_get("kind").map_err(db)?,
        phase: r.try_get("phase").map_err(db)?,
        chunk: r.try_get("chunk_id").map_err(db)?,
        pool: r.try_get("pool_id").map_err(db)?,
        reason: r.try_get("reason").map_err(db)?,
    })
}

fn named_row(r: &Row) -> Result<NamedSnapshotRow, StoreError> {
    Ok(NamedSnapshotRow {
        tenant: r.try_get("tenant").map_err(db)?,
        agent_uid: r.try_get("agent_uid").map_err(db)?,
        name: r.try_get("name").map_err(db)?,
        snapshot_ref: r.try_get("snapshot_ref").map_err(db)?,
        size: r.try_get("size").map_err(db)?,
        memory: r.try_get("memory").map_err(db)?,
        sealed: r.try_get("sealed").map_err(db)?,
        rescue: r
            .try_get::<_, Option<String>>("rescued_from")
            .map_err(db)?
            .is_some(),
        created_at: r.try_get("created_at").map_err(db)?,
    })
}

fn token_row(r: &Row) -> Result<TokenRow, StoreError> {
    Ok(TokenRow {
        id: r.try_get("id").map_err(db)?,
        name: r.try_get("name").map_err(db)?,
        tenant: r.try_get("tenant").map_err(db)?,
        platform_admin: r.try_get("platform_admin").map_err(db)?,
        secret_sha256: r.try_get("secret_sha256").map_err(db)?,
        created_at: r.try_get("created_at").map_err(db)?,
        expires_at: r.try_get("expires_at").map_err(db)?,
        revoked_at: r.try_get("revoked_at").map_err(db)?,
        labels: serde_json::from_value(r.try_get("labels").map_err(db)?).unwrap_or_default(),
    })
}

impl PgStore {
    pub async fn connect(dsn: &str) -> Result<Self, StoreError> {
        let mut cfg: tokio_postgres::Config = dsn
            .parse()
            .map_err(|e| StoreError::Other(format!("dsn: {e}")))?;
        // A dead or black-holed server must fail calls in seconds, not after TCP gives up.
        cfg.keepalives(true)
            .keepalives_idle(Duration::from_secs(5))
            .tcp_user_timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(5));
        if cfg.get_options().is_none() {
            cfg.options("-c statement_timeout=5000");
        }
        let mgr_cfg = ManagerConfig {
            recycling_method: RecyclingMethod::Verified,
        };
        let tls = wants_tls(dsn);
        let mgr = if tls {
            let t = tokio_postgres_rustls::MakeRustlsConnect::new(tls_config());
            Manager::from_config(cfg, t, mgr_cfg)
        } else {
            Manager::from_config(cfg, tokio_postgres::NoTls, mgr_cfg)
        };
        let pool = Pool::builder(mgr)
            .max_size(16)
            .wait_timeout(Some(Duration::from_secs(5)))
            .create_timeout(Some(Duration::from_secs(5)))
            .runtime(deadpool_postgres::Runtime::Tokio1)
            .build()
            .map_err(unavailable)?;
        let s = Self {
            pool,
            dsn: dsn.to_owned(),
            tls,
        };
        drop(s.client().await?);
        Ok(s)
    }

    async fn client(&self) -> Result<deadpool_postgres::Object, StoreError> {
        self.pool.get().await.map_err(unavailable)
    }

    #[cfg(feature = "test-util")]
    pub async fn reset_for_tests(&self) -> Result<(), StoreError> {
        let c = self.client().await?;
        // A previous test's background tasks may still be writing: a deadlock just means retry.
        let mut tries = 0;
        loop {
            let r = c
                .batch_execute(
                    "truncate ports, agents, chunks, shared_objects, tokens, tenants, outbox, sink_cursors, pool_scaling, journal, named_snapshots;
                     delete from pools where id <> 'default';
                     insert into pools (id, tenancy) values ('default', 'shared')
                       on conflict (id) do update set tenancy = 'shared', tenant = null, tiers = '{}'",
                )
                .await;
            match r {
                Err(e) if e.code() == Some(&SqlState::T_R_DEADLOCK_DETECTED) && tries < 10 => {
                    tries += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                r => return r.map_err(db),
            }
        }
    }

    #[cfg(feature = "test-util")]
    pub async fn exec_for_tests(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<u64, StoreError> {
        let c = self.client().await?;
        c.execute(sql, params).await.map_err(db)
    }
}

impl PgStore {
    /// The newest id kept in `table`; with none kept, the last one handed out, once every
    /// transaction that could still commit an earlier one has ended.
    async fn max_id(&self, table: &str) -> Result<i64, StoreError> {
        let c = self.client().await?;
        // With nothing kept, ids already handed out are still never reused. One of them may
        // belong to a transaction still open: wait for every transaction open now to end.
        let row = c
            .query_one(
                &format!(
                    "select coalesce(max(id), pg_sequence_last_value('{table}_id_seq'), 0),
                        count(*) = 0,
                        array(select pid from pg_stat_activity
                              where datname = current_database() and pid <> pg_backend_pid()
                                and backend_xid is not null),
                        array(select xact_start from pg_stat_activity
                              where datname = current_database() and pid <> pg_backend_pid()
                                and backend_xid is not null)
                 from {table}"
                ),
                &[],
            )
            .await
            .map_err(db)?;
        let id: i64 = row.try_get(0).map_err(db)?;
        let kept: bool = !row.try_get::<_, bool>(1).map_err(db)?;
        if kept {
            return Ok(id);
        }
        let pids: Vec<i32> = row.try_get(2).map_err(db)?;
        let starts: Vec<chrono::DateTime<chrono::Utc>> = row.try_get(3).map_err(db)?;
        let started = std::time::Instant::now();
        while started.elapsed() < Duration::from_secs(15) {
            let open: i64 = c
                .query_one(
                    "select count(*) from pg_stat_activity a
                       join unnest($1::int[], $2::timestamptz[]) t(pid, at) on a.pid = t.pid
                      where a.xact_start = t.at",
                    &[&pids, &starts],
                )
                .await
                .map_err(db)?
                .get(0);
            if open == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok(id)
    }
}

#[async_trait::async_trait]
impl ClusterStore for PgStore {
    async fn migrate(&self) -> Result<(), StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        tx.batch_execute(
            "select pg_advisory_xact_lock(4242);
             create table if not exists basera_schema (n int primary key)",
        )
        .await
        .map_err(db)?;
        let done: i64 = tx
            .query_one("select count(*) from basera_schema", &[])
            .await
            .map_err(db)?
            .get(0);
        for (i, m) in MIGRATIONS.iter().enumerate().skip(done as usize) {
            tx.batch_execute(m).await.map_err(db)?;
            tx.execute("insert into basera_schema values ($1)", &[&(i as i32)])
                .await
                .map_err(db)?;
        }
        tx.commit().await.map_err(db)
    }

    async fn renew_chunk(
        &self,
        c: &ChunkRegistration,
        ttl: Duration,
    ) -> Result<Vec<Assignment>, StoreError> {
        let mut client = self.client().await?;
        let tx = client.transaction().await.map_err(db)?;
        // A lost chunk that renews (one restarted under its id) takes agents again; those moved
        // off it stay moved, as the assignments below tell it.
        let sql =
            "insert into chunks (id, pool, endpoint, labels, cap_cpu_millis, cap_memory_bytes, cpu_overcommit, lease_until, warm, cap_devices, stopping,
                                 disk_free_bytes, disk_total_bytes, disk_promised_bytes, checkpoint_reserve_bytes, disk_floor_bytes, disk_overcommit, disk_reserve_checkpoints, warm_wanted)
             values ($1, $2, $3, $4, $5, $6, $7, now() + make_interval(secs => $8), $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
             on conflict (id) do update set endpoint = excluded.endpoint,
               labels = excluded.labels, warm = excluded.warm, warm_wanted = excluded.warm_wanted, cap_cpu_millis = excluded.cap_cpu_millis,
               cap_memory_bytes = excluded.cap_memory_bytes, cpu_overcommit = excluded.cpu_overcommit,
               cap_devices = excluded.cap_devices,
               disk_free_bytes = excluded.disk_free_bytes, disk_total_bytes = excluded.disk_total_bytes,
               disk_promised_bytes = excluded.disk_promised_bytes,
               checkpoint_reserve_bytes = excluded.checkpoint_reserve_bytes,
               disk_floor_bytes = excluded.disk_floor_bytes, disk_overcommit = excluded.disk_overcommit,
               disk_reserve_checkpoints = excluded.disk_reserve_checkpoints,
               lease_until = excluded.lease_until,
               lost_at = null,
               stopping = excluded.stopping,
               state = case when chunks.state = 'draining' then chunks.state else 'active' end
             where chunks.pool = excluded.pool";
        let st = tx.prepare_cached(sql).await.map_err(db)?;
        let disk = c.capacity.disk;
        let n = tx
            .execute(
                &st,
                &[
                    &c.id,
                    &c.pool,
                    &c.endpoint,
                    &c.labels,
                    &c.capacity.cpu_millis,
                    &c.capacity.memory_bytes,
                    &c.capacity.cpu_overcommit,
                    &ttl.as_secs_f64(),
                    &c.warm,
                    &devices_json(&c.capacity.devices),
                    &c.stopping,
                    &disk.map(|d| d.free_bytes),
                    &disk.map(|d| d.total_bytes),
                    &disk.map(|d| d.promised_bytes),
                    &disk.map(|d| d.checkpoint_reserve_bytes),
                    &disk.map(|d| d.floor_bytes),
                    &disk.map(|d| d.overcommit),
                    &disk.map(|d| d.reserve_checkpoints),
                    &c.warm_wanted,
                ],
            )
            .await
            .map_err(db)?;
        if n == 0 {
            return Err(StoreError::Conflict(format!(
                "chunk {} is registered in another pool",
                c.id
            )));
        }
        // Back before its agents moved: each continues where it was, and holds room again below.
        // Only those it lost (Lost, or Failed with no backup): an adoption keeps `lost_from` too.
        let st = tx
            .prepare_cached(
                "update agents set phase = lost_from, lost_from = null, failure_reason = null,
                   version = version + 1, phase_since = now()
                 where chunk_id = $1 and lost_from is not null and phase in ('Lost', 'Failed')",
            )
            .await
            .map_err(db)?;
        tx.execute(&st, &[&c.id]).await.map_err(db)?;
        // A statement of its own, after the row lock: it sees every reservation committed while
        // the upsert waited, which one statement's earlier snapshot would overwrite.
        let sql = format!(
            "update chunks set
               res_cpu_millis = (select coalesce(sum(cpu_millis), 0)::bigint from agents
                                 where chunk_id = $1 and phase in {HOLDING}),
               res_memory_bytes = (select coalesce(sum(memory_bytes), 0)::bigint from agents
                                   where chunk_id = $1 and phase in {HOLDING}),
               res_devices = (select coalesce(jsonb_object_agg(k, n), '{{}}') from
                               (select k, sum((a.devices->>k)::bigint) as n
                                from agents a, jsonb_object_keys(a.devices) as k
                                where a.chunk_id = $1 and a.phase in {HOLDING} group by k) d)
             where id = $1"
        );
        tx.execute(&sql, &[&c.id]).await.map_err(db)?;
        let st = tx
            .prepare_cached(
                "select tenant, name, uid, epoch, snapshot_ref is not null as durable from agents
                 where chunk_id = $1 order by tenant, name",
            )
            .await
            .map_err(db)?;
        let rows = tx
            .query(&st, &[&c.id])
            .await
            .map_err(db)?
            .iter()
            .map(|r| {
                Ok(Assignment {
                    tenant: r.try_get("tenant").map_err(db)?,
                    name: r.try_get("name").map_err(db)?,
                    uid: r.try_get("uid").map_err(db)?,
                    epoch: r.try_get("epoch").map_err(db)?,
                    durable: r.try_get("durable").map_err(db)?,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        tx.commit().await.map_err(db)?;
        Ok(rows)
    }

    async fn chunks(&self) -> Result<Vec<ChunkRow>, StoreError> {
        let c = self.client().await?;
        let st = c
            .prepare_cached("select * from chunks order by id")
            .await
            .map_err(db)?;
        c.query(&st, &[])
            .await
            .map_err(db)?
            .iter()
            .map(chunk_row)
            .collect()
    }

    async fn agent(&self, tenant: &str, name: &str) -> Result<Option<AgentRow>, StoreError> {
        let c = self.client().await?;
        let st = c
            .prepare_cached("select * from agents where tenant = $1 and name = $2")
            .await
            .map_err(db)?;
        c.query_opt(&st, &[&tenant, &name])
            .await
            .map_err(db)?
            .as_ref()
            .map(agent_row)
            .transpose()
    }

    async fn agents(&self, tenant: &str) -> Result<Vec<AgentRow>, StoreError> {
        let c = self.client().await?;
        let st = c
            .prepare_cached("select * from agents where tenant = $1 order by name")
            .await
            .map_err(db)?;
        c.query(&st, &[&tenant])
            .await
            .map_err(db)?
            .iter()
            .map(agent_row)
            .collect()
    }

    async fn tenant_counts(&self, tenant: &str) -> Result<(i64, i64), StoreError> {
        let c = self.client().await?;
        let sql = format!(
            "select count(*), count(*) filter (where phase in {HOLDING} or phase = 'Lost')
             from agents where tenant = $1"
        );
        let st = c.prepare_cached(&sql).await.map_err(db)?;
        let r = c.query_one(&st, &[&tenant]).await.map_err(db)?;
        Ok((r.try_get(0).map_err(db)?, r.try_get(1).map_err(db)?))
    }

    async fn tenant_devices(&self, tenant: &str) -> Result<Devices, StoreError> {
        let c = self.client().await?;
        let sql = format!(
            "select k, sum((a.devices->>k)::bigint)::bigint from agents a, jsonb_object_keys(a.devices) as k
             where a.tenant = $1 and (a.phase in {HOLDING} or a.phase = 'Lost') group by k"
        );
        let st = c.prepare_cached(&sql).await.map_err(db)?;
        c.query(&st, &[&tenant])
            .await
            .map_err(db)?
            .iter()
            .map(|r| Ok((r.try_get(0).map_err(db)?, r.try_get(1).map_err(db)?)))
            .collect()
    }

    async fn shared_object(
        &self,
        kind: &str,
        tenant: &str,
        name: &str,
    ) -> Result<Option<SharedObject>, StoreError> {
        let c = self.client().await?;
        let st = c
            .prepare_cached(
                "select * from shared_objects
                 where kind = $1 and tenant = $2 and name = $3 and deleted_at is null",
            )
            .await
            .map_err(db)?;
        c.query_opt(&st, &[&kind, &tenant, &name])
            .await
            .map_err(db)?
            .map(|r| {
                Ok(SharedObject {
                    kind: r.try_get("kind").map_err(db)?,
                    tenant: r.try_get("tenant").map_err(db)?,
                    name: r.try_get("name").map_err(db)?,
                    body: r.try_get("body").map_err(db)?,
                    version: r.try_get("version").map_err(db)?,
                })
            })
            .transpose()
    }

    async fn port(&self, slug: &str) -> Result<Option<PortRow>, StoreError> {
        let c = self.client().await?;
        let st = c
            .prepare_cached("select tenant, name, port, public from ports where slug = $1")
            .await
            .map_err(db)?;
        Ok(c.query_opt(&st, &[&slug])
            .await
            .map_err(db)?
            .map(|r| PortRow {
                tenant: r.get(0),
                name: r.get(1),
                port: u16::try_from(r.get::<_, i32>(2)).unwrap_or_default(),
                public: r.get(3),
            }))
    }

    async fn running_agents(&self) -> Result<Vec<AgentRow>, StoreError> {
        let c = self.client().await?;
        c.query(
            "select * from agents where phase = 'Running' and chunk_id is not null
             order by tenant, name",
            &[],
        )
        .await
        .map_err(db)?
        .iter()
        .map(agent_row)
        .collect()
    }

    async fn place(&self, a: &NewAgent, chunk_id: &str) -> Result<Placed, StoreError> {
        let devices = devices_json(&a.need.devices);
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        // A look without locks first: a create refused for room then writes nothing, not even
        // an event id. The locks below keep delete's order (agent row, then chunk row).
        let fits: bool = tx
            .query_one(
                "select exists (select 1 from chunks
                   where id = $1 and pool = $4 and state = 'active' and not stopping
                     and lease_until > now()
                     and res_cpu_millis + $2 <= (cap_cpu_millis * cpu_overcommit)::bigint
                     and res_memory_bytes + $3 <= cap_memory_bytes
                     and basera_devices_fit(cap_devices, res_devices, $5))",
                &[
                    &chunk_id,
                    &a.need.cpu_millis,
                    &a.need.memory_bytes,
                    &a.pool,
                    &devices,
                ],
            )
            .await
            .map_err(db)?
            .get(0);
        if !fits {
            let existing = tx
                .query_opt(
                    "select * from agents where tenant = $1 and name = $2",
                    &[&a.tenant, &a.name],
                )
                .await
                .map_err(db)?;
            return Ok(match existing {
                Some(row) => Placed::Exists(agent_row(&row)?),
                None => Placed::NoRoom,
            });
        }
        let inserted = tx
            .query_opt(
                "insert into agents (tenant, name, uid, spec, phase, chunk_id, cpu_millis, memory_bytes, pool_id, devices, disk_bytes)
                 values ($1, $2, $3, $4, 'Starting', $5, $6, $7, $8, $9, $10)
                 on conflict (tenant, name) do nothing returning *",
                &[&a.tenant, &a.name, &a.uid, &a.spec, &chunk_id, &a.need.cpu_millis, &a.need.memory_bytes, &a.pool, &devices, &a.need.disk_bytes],
            )
            .await;
        let inserted = match inserted {
            Ok(r) => r,
            Err(e) if e.code() == Some(&SqlState::FOREIGN_KEY_VIOLATION) => {
                return Ok(Placed::NoRoom);
            }
            Err(e) => return Err(db(e)),
        };
        let Some(row) = inserted else {
            let existing = tx
                .query_one(
                    "select * from agents where tenant = $1 and name = $2",
                    &[&a.tenant, &a.name],
                )
                .await
                .map_err(db)?;
            return Ok(Placed::Exists(agent_row(&existing)?));
        };
        let reserved = tx
            .query_opt(
                RESERVE,
                &[
                    &chunk_id,
                    &a.need.cpu_millis,
                    &a.need.memory_bytes,
                    &a.pool,
                    &devices,
                ],
            )
            .await
            .map_err(db)?;
        if reserved.is_none() {
            // Filled up since the look: rolled back.
            return Ok(Placed::NoRoom);
        }
        tx.commit().await.map_err(db)?;
        Ok(Placed::Created(agent_row(&row)?))
    }

    async fn set_phase(
        &self,
        tenant: &str,
        name: &str,
        from: &[Phase],
        to: Phase,
        release: bool,
    ) -> Result<Option<AgentRow>, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let from: Vec<&str> = from.iter().map(|p| p.as_str()).collect();
        let row = tx
            .query_opt(
                "update agents set phase = $3, version = version + 1, phase_since = now(),
                   failure_reason = case when $3 = 'Failed' then failure_reason end
                 where tenant = $1 and name = $2 and phase = any($4) returning *",
                &[&tenant, &name, &to.as_str(), &from],
            )
            .await
            .map_err(db)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let a = agent_row(&row)?;
        if release && let Some(chunk) = &a.chunk_id {
            tx.execute(
                RELEASE,
                &[
                    chunk,
                    &a.need.cpu_millis,
                    &a.need.memory_bytes,
                    &devices_json(&a.need.devices),
                ],
            )
            .await
            .map_err(db)?;
        }
        tx.commit().await.map_err(db)?;
        Ok(Some(a))
    }

    async fn reserve_again(&self, tenant: &str, name: &str) -> Result<bool, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let Some(row) = tx
            .query_opt(
                "select * from agents where tenant = $1 and name = $2 for update",
                &[&tenant, &name],
            )
            .await
            .map_err(db)?
        else {
            return Ok(false);
        };
        let a = agent_row(&row)?;
        let Some(chunk) = &a.chunk_id else {
            return Ok(false);
        };
        if a.phase.holds_room() {
            return Ok(true);
        }
        if tx
            .query_opt(
                RESERVE,
                &[
                    chunk,
                    &a.need.cpu_millis,
                    &a.need.memory_bytes,
                    &a.pool,
                    &devices_json(&a.need.devices),
                ],
            )
            .await
            .map_err(db)?
            .is_none()
        {
            return Ok(false);
        }
        tx.execute(
            "update agents set phase = 'Starting', version = version + 1, phase_since = now()
             where tenant = $1 and name = $2",
            &[&tenant, &name],
        )
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(true)
    }

    async fn update_spec(
        &self,
        tenant: &str,
        name: &str,
        spec: &serde_json::Value,
        need: Need,
    ) -> Result<(), StoreError> {
        let c = self.client().await?;
        c.execute(
            "update agents set spec = $3, cpu_millis = $4, memory_bytes = $5, devices = $6,
               disk_bytes = $7, version = version + 1
             where tenant = $1 and name = $2",
            &[
                &tenant,
                &name,
                spec,
                &need.cpu_millis,
                &need.memory_bytes,
                &devices_json(&need.devices),
                &need.disk_bytes,
            ],
        )
        .await
        .map_err(db)?;
        Ok(())
    }

    async fn resize_in_place(
        &self,
        tenant: &str,
        name: &str,
        spec: &serde_json::Value,
        need: Need,
    ) -> Result<bool, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        // The agent row first, then its chunk's: the order every other writer takes them in.
        let Some(row) = tx
            .query_opt(
                "select * from agents where tenant = $1 and name = $2 for update",
                &[&tenant, &name],
            )
            .await
            .map_err(db)?
        else {
            return Err(StoreError::Conflict(format!("agent {name} does not exist")));
        };
        let a = agent_row(&row)?;
        if let (Some(chunk), true) = (&a.chunk_id, a.phase.holds_room()) {
            let (dc, dm) = (
                need.cpu_millis - a.need.cpu_millis,
                need.memory_bytes - a.need.memory_bytes,
            );
            let fits = tx
                .query_opt(
                    "update chunks set res_cpu_millis = greatest(res_cpu_millis + $2::bigint, 0),
                       res_memory_bytes = greatest(res_memory_bytes + $3::bigint, 0),
                       res_devices = basera_devices_add(basera_devices_add(res_devices, $4, -1), $5, 1)
                     where id = $1
                       and ($2::bigint <= 0
                            or res_cpu_millis + $2::bigint <= (cap_cpu_millis * cpu_overcommit)::bigint)
                       and ($3::bigint <= 0 or res_memory_bytes + $3::bigint <= cap_memory_bytes)
                       and ($4::jsonb = $5::jsonb
                            or basera_devices_fit(cap_devices, basera_devices_add(res_devices, $4, -1), $5))
                     returning id",
                    &[chunk, &dc, &dm, &devices_json(&a.need.devices), &devices_json(&need.devices)],
                )
                .await
                .map_err(db)?
                .is_some();
            if !fits {
                return Ok(false);
            }
        }
        tx.execute(
            "update agents set spec = $3, cpu_millis = $4, memory_bytes = $5, devices = $6,
               disk_bytes = $7, version = version + 1
             where tenant = $1 and name = $2",
            &[
                &tenant,
                &name,
                spec,
                &need.cpu_millis,
                &need.memory_bytes,
                &devices_json(&need.devices),
                &need.disk_bytes,
            ],
        )
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(true)
    }

    async fn delete_agent(&self, tenant: &str, name: &str) -> Result<bool, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let Some(row) = tx
            .query_opt(
                "delete from agents where tenant = $1 and name = $2 returning *",
                &[&tenant, &name],
            )
            .await
            .map_err(db)?
        else {
            return Ok(false);
        };
        let a = agent_row(&row)?;
        if a.phase.holds_room()
            && let Some(chunk) = &a.chunk_id
        {
            tx.execute(
                RELEASE,
                &[
                    chunk,
                    &a.need.cpu_millis,
                    &a.need.memory_bytes,
                    &devices_json(&a.need.devices),
                ],
            )
            .await
            .map_err(db)?;
        }
        tx.commit().await.map_err(db)?;
        Ok(true)
    }

    async fn put_shared(&self, o: &SharedObject) -> Result<(), StoreError> {
        let c = self.client().await?;
        c.execute(
            "insert into shared_objects (kind, tenant, name, body) values ($1, $2, $3, $4)
             on conflict (kind, tenant, name) do update set body = excluded.body,
               version = shared_objects.version + 1, deleted_at = null",
            &[&o.kind, &o.tenant, &o.name, &o.body],
        )
        .await
        .map_err(db)?;
        Ok(())
    }

    async fn delete_shared(
        &self,
        kind: &str,
        tenant: &str,
        name: &str,
    ) -> Result<bool, StoreError> {
        let c = self.client().await?;
        let n = c
            .execute(
                "update shared_objects set deleted_at = now(), version = version + 1
                 where kind = $1 and tenant = $2 and name = $3 and deleted_at is null",
                &[&kind, &tenant, &name],
            )
            .await
            .map_err(db)?;
        Ok(n > 0)
    }

    async fn shared(&self) -> Result<Vec<SharedObject>, StoreError> {
        let c = self.client().await?;
        let rows = c
            .query(
                "select * from shared_objects where deleted_at is null order by kind, tenant, name",
                &[],
            )
            .await
            .map_err(db)?;
        rows.iter()
            .map(|r| {
                Ok(SharedObject {
                    kind: r.try_get("kind").map_err(db)?,
                    tenant: r.try_get("tenant").map_err(db)?,
                    name: r.try_get("name").map_err(db)?,
                    body: r.try_get("body").map_err(db)?,
                    version: r.try_get("version").map_err(db)?,
                })
            })
            .collect()
    }

    async fn shared_tombstones(&self) -> Result<Vec<SharedObject>, StoreError> {
        let c = self.client().await?;
        c.execute(
            "delete from shared_objects where deleted_at < now() - interval '1 day'",
            &[],
        )
        .await
        .map_err(db)?;
        let rows = c
            .query(
                "select * from shared_objects where deleted_at is not null order by kind, tenant, name",
                &[],
            )
            .await
            .map_err(db)?;
        rows.iter()
            .map(|r| {
                Ok(SharedObject {
                    kind: r.try_get("kind").map_err(db)?,
                    tenant: r.try_get("tenant").map_err(db)?,
                    name: r.try_get("name").map_err(db)?,
                    body: r.try_get("body").map_err(db)?,
                    version: r.try_get("version").map_err(db)?,
                })
            })
            .collect()
    }

    async fn token(&self, id: &str) -> Result<Option<TokenRow>, StoreError> {
        let c = self.client().await?;
        let st = c
            .prepare_cached("select * from tokens where id = $1")
            .await
            .map_err(db)?;
        c.query_opt(&st, &[&id])
            .await
            .map_err(db)?
            .as_ref()
            .map(token_row)
            .transpose()
    }

    async fn put_token(&self, t: &TokenRow) -> Result<(), StoreError> {
        let c = self.client().await?;
        c.execute(
            "insert into tokens (id, name, tenant, platform_admin, secret_sha256, created_at, expires_at, revoked_at, labels)
             values ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             on conflict (id) do update set name = excluded.name, tenant = excluded.tenant,
               platform_admin = excluded.platform_admin, secret_sha256 = excluded.secret_sha256,
               expires_at = excluded.expires_at, revoked_at = excluded.revoked_at,
               labels = excluded.labels",
            &[&t.id, &t.name, &t.tenant, &t.platform_admin, &t.secret_sha256, &t.created_at, &t.expires_at, &t.revoked_at, &serde_json::json!(t.labels)],
        )
        .await
        .map_err(db)?;
        Ok(())
    }

    async fn tokens(&self) -> Result<Vec<TokenRow>, StoreError> {
        let c = self.client().await?;
        c.query("select * from tokens order by created_at", &[])
            .await
            .map_err(db)?
            .iter()
            .map(token_row)
            .collect()
    }

    async fn revoke_token(&self, id: &str) -> Result<bool, StoreError> {
        let c = self.client().await?;
        let n = c
            .execute(
                "update tokens set revoked_at = now() where id = $1 and revoked_at is null",
                &[&id],
            )
            .await
            .map_err(db)?;
        Ok(n > 0)
    }

    async fn want_snapshot(
        &self,
        f: &SnapshotFence,
        pool: &str,
    ) -> Result<Option<AgentRow>, StoreError> {
        let c = self.client().await?;
        // No version bump: a snapshot must not lose a concurrent move its race.
        c.query_opt(
            "update agents set snapshot_wanted = greatest(coalesce(snapshot_wanted, 0), $5),
               snapshot_pending = true
             where tenant = $1 and name = $2 and uid = $3 and epoch = $4 and pool_id = $6
             returning *",
            &[&f.tenant, &f.name, &f.uid, &f.epoch, &f.seq, &pool],
        )
        .await
        .map_err(db)?
        .as_ref()
        .map(agent_row)
        .transpose()
    }

    async fn record_snapshot(
        &self,
        f: &SnapshotFence,
        pool: &str,
        snapshot: &str,
        current: bool,
        asleep: bool,
    ) -> Result<Recorded, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let Some(row) = tx
            .query_opt(
                "select * from agents
                 where tenant = $1 and name = $2 and uid = $3 and epoch = $4 and pool_id = $5
                 for update",
                &[&f.tenant, &f.name, &f.uid, &f.epoch, &pool],
            )
            .await
            .map_err(db)?
        else {
            return Ok(Recorded::default());
        };
        let a = agent_row(&row)?;
        let older = a.snapshot_epoch == Some(f.epoch) && a.snapshot_seq.is_some_and(|s| s > f.seq);
        // A backup of a running agent never replaces what a suspend kept: it has no memory, and
        // the files it read may be older.
        let not_running = !matches!(a.phase, Phase::Starting | Phase::Running | Phase::Paused);
        if older || (!current && (a.snapshot_current || not_running)) {
            return Ok(Recorded {
                outdated: true,
                ..Recorded::default()
            });
        }
        // A backup claims nothing (see the chunk API's backups path), so it settles no claim.
        tx.execute(
            "update agents set snapshot_ref = $3, snapshot_epoch = $4, snapshot_seq = $5,
               snapshot_current = $6,
               snapshot_pending = snapshot_pending and ($6 = false or coalesce(snapshot_wanted, 0) > $5)
             where tenant = $1 and name = $2",
            &[&f.tenant, &f.name, &snapshot, &f.epoch, &f.seq, &current],
        )
        .await
        .map_err(db)?;
        // Only a suspend records a current snapshot: an agent its owner froze gives its room back,
        // as an owner suspend does, unless it ran since and this is an earlier suspend's upload.
        if current && asleep && a.phase == Phase::Paused {
            tx.execute(
                "update agents set phase = 'Suspended', version = version + 1, phase_since = now()
                 where tenant = $1 and name = $2",
                &[&f.tenant, &f.name],
            )
            .await
            .map_err(db)?;
            if let Some(chunk) = &a.chunk_id {
                tx.execute(
                    RELEASE,
                    &[
                        chunk,
                        &a.need.cpu_millis,
                        &a.need.memory_bytes,
                        &devices_json(&a.need.devices),
                    ],
                )
                .await
                .map_err(db)?;
            }
        }
        tx.commit().await.map_err(db)?;
        Ok(Recorded {
            recorded: true,
            superseded: a.snapshot_ref.filter(|r| r != snapshot),
            outdated: false,
        })
    }

    async fn release_stopped(&self, f: &SnapshotFence, pool: &str) -> Result<bool, StoreError> {
        let c = self.client().await?;
        // The row may say Running: a chunk suspends idle agents on its own without telling the
        // store, so the chunk's word that `f` is its last suspend is what this rests on.
        let n = c
            .execute(
                "update agents set chunk_id = null, epoch = epoch + 1, version = version + 1,
                   phase = 'Suspended', phase_since = now()
                 where tenant = $1 and name = $2 and uid = $3 and epoch = $4 and pool_id = $5
                   and snapshot_seq = $6 and snapshot_epoch = epoch and snapshot_current
                   and not snapshot_pending and snapshot_ref is not null
                   and phase in ('Running', 'Suspended')
                   and chunk_id in (select id from chunks where stopping and state <> 'lost')",
                &[&f.tenant, &f.name, &f.uid, &f.epoch, &pool, &f.seq],
            )
            .await
            .map_err(db)?;
        Ok(n > 0)
    }

    async fn abandon_snapshot(&self, f: &SnapshotFence, pool: &str) -> Result<bool, StoreError> {
        let c = self.client().await?;
        let n = c
            .execute(
                "update agents set snapshot_pending = false
                 where tenant = $1 and name = $2 and uid = $3 and epoch = $4 and pool_id = $5
                   and snapshot_pending and coalesce(snapshot_wanted, 0) <= $6",
                &[&f.tenant, &f.name, &f.uid, &f.epoch, &pool, &f.seq],
            )
            .await
            .map_err(db)?;
        Ok(n > 0)
    }

    async fn claim_named(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        epoch: i64,
        snapshot: &str,
        snapshot_ref: &str,
        stale_after: Duration,
    ) -> Result<(NamedClaim, Vec<String>), StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        // The agent's row lock orders claims of the same agent.
        let Some(row) = tx
            .query_opt(
                "select epoch from agents where tenant = $1 and name = $2 and uid = $3 for update",
                &[&tenant, &name, &uid],
            )
            .await
            .map_err(db)?
        else {
            return Ok((NamedClaim::NoAgent, Vec::new()));
        };
        let now: i64 = row.try_get("epoch").map_err(db)?;
        if now != epoch {
            return Ok((NamedClaim::Moved, Vec::new()));
        }
        let stale = tx
            .query(
                "delete from named_snapshots where tenant = $1 and agent_uid = $2
                   and state = 'pending' and created_at < now() - make_interval(secs => $3)
                 returning snapshot_ref",
                &[&tenant, &uid, &stale_after.as_secs_f64()],
            )
            .await
            .map_err(db)?
            .iter()
            .map(|r| r.try_get("snapshot_ref").map_err(db))
            .collect::<Result<Vec<String>, _>>()?;
        let busy = tx
            .query_opt(
                "select 1 from named_snapshots
                 where tenant = $1 and agent_uid = $2 and state = 'pending'",
                &[&tenant, &uid],
            )
            .await
            .map_err(db)?;
        if busy.is_some() {
            tx.commit().await.map_err(db)?;
            return Ok((NamedClaim::InFlight, stale));
        }
        let token = tx
            .query_opt(
                "insert into named_snapshots (tenant, agent_uid, name, snapshot_ref, epoch, claim)
                 values ($1, $2, $3, $4, $5, gen_random_uuid()::text) on conflict do nothing
                 returning claim",
                &[&tenant, &uid, &snapshot, &snapshot_ref, &epoch],
            )
            .await
            .map_err(db)?
            .map(|r| r.try_get::<_, String>("claim").map_err(db))
            .transpose()?;
        tx.commit().await.map_err(db)?;
        let claim = match token {
            Some(token) => NamedClaim::Reserved(token),
            None => NamedClaim::Exists,
        };
        Ok((claim, stale))
    }

    async fn drop_all_named(&self, tenant: &str, uid: &str) -> Result<Vec<String>, StoreError> {
        let c = self.client().await?;
        c.query(
            "delete from named_snapshots where tenant = $1 and agent_uid = $2
             returning snapshot_ref",
            &[&tenant, &uid],
        )
        .await
        .map_err(db)?
        .iter()
        .map(|r| r.try_get("snapshot_ref").map_err(db))
        .collect()
    }

    async fn finish_named(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        snapshot: &str,
        size: i64,
        memory: bool,
        sealed: bool,
        claim: &str,
    ) -> Result<Option<NamedSnapshotRow>, StoreError> {
        let c = self.client().await?;
        c.query_opt(
            "update named_snapshots s set state = 'ready', size = $5, memory = $6, sealed = $8,
               created_at = now()
             from agents a
             where s.tenant = $1 and s.agent_uid = $3 and s.name = $4 and s.state = 'pending'
               and s.claim = $7
               and a.tenant = $1 and a.name = $2 and a.uid = $3 and a.epoch = s.epoch
             returning s.*",
            &[
                &tenant, &name, &uid, &snapshot, &size, &memory, &claim, &sealed,
            ],
        )
        .await
        .map_err(db)?
        .as_ref()
        .map(named_row)
        .transpose()
    }

    async fn drop_named(
        &self,
        tenant: &str,
        uid: &str,
        snapshot: &str,
    ) -> Result<Option<String>, StoreError> {
        let c = self.client().await?;
        c.query_opt(
            "delete from named_snapshots where tenant = $1 and agent_uid = $2 and name = $3
             returning snapshot_ref",
            &[&tenant, &uid, &snapshot],
        )
        .await
        .map_err(db)?
        .map(|r| r.try_get("snapshot_ref").map_err(db))
        .transpose()
    }

    async fn release_named(
        &self,
        tenant: &str,
        uid: &str,
        snapshot: &str,
        claim: &str,
    ) -> Result<Option<String>, StoreError> {
        let c = self.client().await?;
        c.query_opt(
            "delete from named_snapshots where tenant = $1 and agent_uid = $2 and name = $3
               and state = 'pending' and claim = $4
             returning snapshot_ref",
            &[&tenant, &uid, &snapshot, &claim],
        )
        .await
        .map_err(db)?
        .map(|r| r.try_get("snapshot_ref").map_err(db))
        .transpose()
    }

    async fn named_snapshots(
        &self,
        tenant: &str,
        uid: &str,
    ) -> Result<Vec<NamedSnapshotRow>, StoreError> {
        let c = self.client().await?;
        c.query(
            "select * from named_snapshots where tenant = $1 and agent_uid = $2 and state = 'ready'
             order by created_at, name",
            &[&tenant, &uid],
        )
        .await
        .map_err(db)?
        .iter()
        .map(named_row)
        .collect()
    }

    async fn wake_move(
        &self,
        tenant: &str,
        name: &str,
        version: i64,
        to_chunk: &str,
    ) -> Result<Option<AgentRow>, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let Some(row) = tx
            .query_opt(
                "select * from agents where tenant = $1 and name = $2 and version = $3
                   and phase = 'Suspended' and snapshot_ref is not null and not snapshot_pending
                 for update",
                &[&tenant, &name, &version],
            )
            .await
            .map_err(db)?
        else {
            return Ok(None);
        };
        let a = agent_row(&row)?;
        if tx
            .query_opt(
                RESERVE,
                &[
                    &to_chunk,
                    &a.need.cpu_millis,
                    &a.need.memory_bytes,
                    &a.pool,
                    &devices_json(&a.need.devices),
                ],
            )
            .await
            .map_err(db)?
            .is_none()
        {
            return Ok(None);
        }
        let moved = tx
            .query_one(
                "update agents set phase = 'Starting', epoch = epoch + 1, chunk_id = $3,
                   version = version + 1, phase_since = now(), snapshot_wanted = null,
                   snapshot_pending = false, lost_from = null
                 where tenant = $1 and name = $2 returning *",
                &[&tenant, &name, &to_chunk],
            )
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(Some(agent_row(&moved)?))
    }

    async fn abandon_start(
        &self,
        tenant: &str,
        name: &str,
        epoch: i64,
        reason: &str,
    ) -> Result<bool, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let Some(row) = tx
            .query_opt(
                "select * from agents where tenant = $1 and name = $2 and epoch = $3
                   and phase = 'Starting' for update",
                &[&tenant, &name, &epoch],
            )
            .await
            .map_err(db)?
        else {
            return Ok(false);
        };
        let a = agent_row(&row)?;
        let ran_here = row.try_get::<_, Option<i64>>("ran_epoch").map_err(db)? == Some(a.epoch);
        if let Some(chunk) = &a.chunk_id {
            tx.execute(
                RELEASE,
                &[
                    chunk,
                    &a.need.cpu_millis,
                    &a.need.memory_bytes,
                    &devices_json(&a.need.devices),
                ],
            )
            .await
            .map_err(db)?;
        }
        let (sql, params): (&str, Vec<&(dyn tokio_postgres::types::ToSql + Sync)>) =
            match (ran_here, a.snapshot_ref.is_some()) {
                // It ran here since its last snapshot was taken, if any: the chunk holds the
                // newest.
                (true, _) => (
                    "update agents set phase = 'Suspended', version = version + 1,
                       phase_since = now()
                     where tenant = $1 and name = $2",
                    vec![&tenant, &name],
                ),
                (false, true) => (
                    "update agents set chunk_id = null, epoch = epoch + 1, phase = 'Suspended',
                       version = version + 1, phase_since = now()
                     where tenant = $1 and name = $2",
                    vec![&tenant, &name],
                ),
                (false, false) => (
                    "update agents set chunk_id = null, phase = 'Failed', failure_reason = $3,
                       version = version + 1, phase_since = now()
                     where tenant = $1 and name = $2",
                    vec![&tenant, &name, &reason],
                ),
            };
        tx.execute(sql, &params).await.map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(true)
    }

    async fn mark_chunk_lost(
        &self,
        chunk: &str,
        grace: Duration,
    ) -> Result<LostReport, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        // Checked again here: the chunk may have renewed since the controller looked.
        let lost = tx
            .execute(
                "update chunks set state = 'lost', lost_at = now(), res_cpu_millis = 0,
                   res_memory_bytes = 0, res_devices = '{}'
                 where id = $1 and state = 'active'
                   and lease_until < now() - make_interval(secs => $2)",
                &[&chunk, &grace.as_secs_f64()],
            )
            .await
            .map_err(db)?;
        if lost == 0 {
            return Ok(LostReport::default());
        }
        let suspended = tx
            .execute(
                &format!(
                    "update agents set chunk_id = null, epoch = epoch + 1, version = version + 1,
                       phase_since = now()
                     where chunk_id = $1 and {RELEASABLE}"
                ),
                &[&chunk],
            )
            .await
            .map_err(db)?;
        // Any snapshot of the rest is older than what the chunk holds: they wait for it.
        let lost = tx
            .execute(
                "update agents set lost_from = phase, phase = 'Lost', version = version + 1,
                   phase_since = now()
                 where chunk_id = $1 and lost_from is null",
                &[&chunk],
            )
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(LostReport {
            suspended: suspended as usize,
            lost: lost as usize,
        })
    }

    async fn move_lost_agents(&self, older_than: Duration) -> Result<MoveReport, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        // An upload the lost chunk claimed can't finish without it: the recorded copy is the
        // newest there will be.
        let moved = tx
            .execute(
                "update agents set phase = 'Suspended', moved_from = chunk_id, chunk_id = null,
                   epoch = epoch + 1, moved_at = now(),
                   version = version + 1, phase_since = now(),
                   snapshot_pending = false, snapshot_wanted = null,
                   failure_reason = 'restored_from_backup: chunk ' || chunk_id
                     || ' lost; backup taken '
                     || to_char(to_timestamp(snapshot_seq / 1000.0) at time zone 'UTC',
                                'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')
                 where phase = 'Lost' and phase_since < now() - make_interval(secs => $1)
                   and snapshot_ref is not null",
                &[&older_than.as_secs_f64()],
            )
            .await
            .map_err(db)?;
        let failed = tx
            .execute(
                "update agents set phase = 'Failed', version = version + 1, phase_since = now(),
                   failure_reason = 'chunk ' || chunk_id || ' lost, and no backup to restore'
                 where phase = 'Lost' and phase_since < now() - make_interval(secs => $1)",
                &[&older_than.as_secs_f64()],
            )
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(MoveReport {
            moved: moved as usize,
            failed: failed as usize,
        })
    }

    async fn settle_rescue(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        chunk: &str,
    ) -> Result<bool, StoreError> {
        let c = self.client().await?;
        let n = c
            .execute(
                "update agents set moved_from = null
                 where tenant = $1 and name = $2 and uid = $3 and moved_from = $4",
                &[&tenant, &name, &uid, &chunk],
            )
            .await
            .map_err(db)?;
        Ok(n > 0)
    }

    async fn mark_rescue(
        &self,
        tenant: &str,
        uid: &str,
        snapshot: &str,
        chunk: &str,
    ) -> Result<bool, StoreError> {
        let c = self.client().await?;
        let n = c
            .execute(
                "update named_snapshots set rescued_from = $4
                 where tenant = $1 and agent_uid = $2 and name = $3",
                &[&tenant, &uid, &snapshot, &chunk],
            )
            .await
            .map_err(db)?;
        Ok(n > 0)
    }

    async fn rescuing_from(&self, tenant: &str, uid: &str) -> Result<Option<String>, StoreError> {
        let c = self.client().await?;
        c.query_opt(
            "select rescued_from from named_snapshots
             where tenant = $1 and agent_uid = $2 and state = 'pending'
               and rescued_from is not null",
            &[&tenant, &uid],
        )
        .await
        .map_err(db)?
        .map(|r| r.try_get(0).map_err(db))
        .transpose()
    }

    async fn copies_reported(
        &self,
        pool: &str,
        chunk: &str,
        uids: &[String],
    ) -> Result<u64, StoreError> {
        let c = self.client().await?;
        c.execute(
            // One being taken back by this chunk is on it, so not in its list of copies.
            "update agents set moved_from = null, moved_at = null
             where moved_from = $1 and pool_id = $2 and not (uid = any($3))
               and chunk_id is distinct from $1",
            &[&chunk, &pool, &uids],
        )
        .await
        .map_err(db)
    }

    async fn forget_rescues(&self, retention: Duration) -> Result<u64, StoreError> {
        let c = self.client().await?;
        c.execute(
            "update agents set moved_from = null, moved_at = null
             where moved_from is not null and moved_at < now() - make_interval(secs => $1)",
            &[&retention.as_secs_f64()],
        )
        .await
        .map_err(db)
    }

    async fn adopt_copy(
        &self,
        tenant: &str,
        name: &str,
        uid: &str,
        chunk: &str,
    ) -> Result<Option<AgentRow>, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let Some(row) = tx
            .query_opt(
                "select * from agents where tenant = $1 and name = $2 and uid = $3
                   and moved_from = $4 and chunk_id is null and lost_from is not null
                   and phase = 'Suspended'
                 for update",
                &[&tenant, &name, &uid, &chunk],
            )
            .await
            .map_err(db)?
        else {
            return Ok(None);
        };
        let a = agent_row(&row)?;
        // As its spec now says: an owner may have put it to sleep while it waited.
        let hold_room = !matches!(a.spec["state"].as_str(), Some("Suspended" | "Frozen"));
        if hold_room
            && tx
                .query_opt(
                    RESERVE,
                    &[
                        &chunk,
                        &a.need.cpu_millis,
                        &a.need.memory_bytes,
                        &a.pool,
                        &devices_json(&a.need.devices),
                    ],
                )
                .await
                .map_err(db)?
                .is_none()
        {
            return Ok(None);
        }
        // Forward, never back: anything the chunk uploads at the copy's old epoch is refused,
        // and its copy is newer anyway.
        let adopted = tx
            .query_one(
                "update agents set phase = 'Starting', epoch = epoch + 1, chunk_id = $3,
                   version = version + 1, phase_since = now(), snapshot_wanted = null,
                   snapshot_pending = false
                 where tenant = $1 and name = $2 returning *",
                &[&tenant, &name, &chunk],
            )
            .await
            .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(Some(agent_row(&adopted)?))
    }

    async fn finish_adopt(
        &self,
        tenant: &str,
        name: &str,
        epoch: i64,
        to: Phase,
    ) -> Result<bool, StoreError> {
        let c = self.client().await?;
        let n = c
            .execute(
                "update agents set phase = $4, lost_from = null, moved_from = null,
                   moved_at = null, failure_reason = null, version = version + 1,
                   phase_since = now()
                 where tenant = $1 and name = $2 and epoch = $3 and phase = 'Starting'",
                &[&tenant, &name, &epoch, &to.as_str()],
            )
            .await
            .map_err(db)?;
        Ok(n > 0)
    }

    async fn expire_rescues(&self, older_than: Duration) -> Result<Vec<String>, StoreError> {
        let c = self.client().await?;
        c.query(
            "delete from named_snapshots where state = 'ready' and rescued_from is not null
               and created_at < now() - make_interval(secs => $1)
             returning snapshot_ref",
            &[&older_than.as_secs_f64()],
        )
        .await
        .map_err(db)?
        .iter()
        .map(|r| r.try_get("snapshot_ref").map_err(db))
        .collect()
    }

    async fn release_suspended(&self, older_than: Duration, limit: i64) -> Result<u64, StoreError> {
        let c = self.client().await?;
        // A wake locks its agent first: skip it rather than wait.
        c.execute(
            &format!(
                "update agents set chunk_id = null, epoch = epoch + 1, version = version + 1
                 where (tenant, name) in (
                   select tenant, name from agents
                   where chunk_id is not null and moved_from is null and {RELEASABLE}
                     and phase_since < now() - make_interval(secs => $1)
                   order by phase_since limit $2 for update skip locked)"
            ),
            &[&older_than.as_secs_f64(), &limit],
        )
        .await
        .map_err(db)
    }

    async fn snapshot_refs(&self) -> Result<std::collections::HashSet<String>, StoreError> {
        let c = self.client().await?;
        c.query(
            "select snapshot_ref from agents where snapshot_ref is not null
             union select snapshot_ref from named_snapshots",
            &[],
        )
        .await
        .map_err(db)?
        .iter()
        .map(|r| r.try_get("snapshot_ref").map_err(db))
        .collect()
    }

    async fn lost_agents(&self) -> Result<std::collections::HashMap<String, i64>, StoreError> {
        let c = self.client().await?;
        c.query(
            "select pool_id, count(*) from agents where phase = 'Lost' group by pool_id",
            &[],
        )
        .await
        .map_err(db)?
        .iter()
        .map(|r| Ok((r.try_get(0).map_err(db)?, r.try_get(1).map_err(db)?)))
        .collect()
    }

    async fn forget_lost_chunks(&self, older_than: Duration) -> Result<u64, StoreError> {
        let c = self.client().await?;
        // A chunk that may hold a newer copy of a moved agent is kept for when it returns.
        c.execute(
            "delete from chunks where state = 'lost'
               and coalesce(lost_at, lease_until) < now() - make_interval(secs => $1)
               and not exists (select 1 from agents where agents.chunk_id = chunks.id
                                 or agents.moved_from = chunks.id)",
            &[&older_than.as_secs_f64()],
        )
        .await
        .map_err(db)
    }

    async fn stale_starts(&self, older_than: Duration) -> Result<Vec<AgentRow>, StoreError> {
        let c = self.client().await?;
        c.query(
            "select * from agents where phase = 'Starting'
               and phase_since < now() - make_interval(secs => $1) order by phase_since",
            &[&older_than.as_secs_f64()],
        )
        .await
        .map_err(db)?
        .iter()
        .map(agent_row)
        .collect()
    }

    async fn pools(&self) -> Result<Vec<PoolRow>, StoreError> {
        let c = self.client().await?;
        c.query("select * from pools order by id", &[])
            .await
            .map_err(db)?
            .iter()
            .map(pool_row)
            .collect()
    }

    async fn put_pool(&self, p: &PoolRow) -> Result<(), StoreError> {
        p.validate().map_err(StoreError::Other)?;
        let c = self.client().await?;
        c.execute(
            "insert into pools (id, tenancy, tenant, tiers) values ($1, $2, $3, $4)
             on conflict (id) do update set tenancy = excluded.tenancy,
               tenant = excluded.tenant, tiers = excluded.tiers",
            &[&p.id, &p.tenancy.as_str(), &p.tenant, &p.tiers],
        )
        .await
        .map_err(db)?;
        Ok(())
    }

    async fn delete_pool(&self, id: &str) -> Result<bool, StoreError> {
        let c = self.client().await?;
        let used: bool = c
            .query_one(
                "select exists (select 1 from chunks where pool = $1 and state = 'active')
                     or exists (select 1 from agents where pool_id = $1)",
                &[&id],
            )
            .await
            .map_err(db)?
            .get(0);
        if used {
            return Err(StoreError::Conflict(format!(
                "pool {id} still has chunks or agents"
            )));
        }
        let n = c
            .execute("delete from pools where id = $1", &[&id])
            .await
            .map_err(db)?;
        Ok(n > 0)
    }

    async fn tenants(&self) -> Result<Vec<TenantRow>, StoreError> {
        let c = self.client().await?;
        c.query("select id, tier from tenants order by id", &[])
            .await
            .map_err(db)?
            .iter()
            .map(|r| {
                Ok(TenantRow {
                    id: r.try_get("id").map_err(db)?,
                    tier: r.try_get("tier").map_err(db)?,
                })
            })
            .collect()
    }

    async fn put_tenant(&self, t: &TenantRow) -> Result<(), StoreError> {
        let c = self.client().await?;
        c.execute(
            "insert into tenants (id, tier) values ($1, $2)
             on conflict (id) do update set tier = excluded.tier",
            &[&t.id, &t.tier],
        )
        .await
        .map_err(db)?;
        Ok(())
    }

    async fn delete_tenant(&self, id: &str) -> Result<bool, StoreError> {
        let c = self.client().await?;
        let n = c
            .execute("delete from tenants where id = $1", &[&id])
            .await
            .map_err(db)?;
        Ok(n > 0)
    }

    async fn lapsed_chunks(&self, grace: Duration) -> Result<Vec<String>, StoreError> {
        let c = self.client().await?;
        let rows = c
            .query(
                "select id from chunks where state = 'active'
                   and lease_until < now() - make_interval(secs => $1) order by id",
                &[&grace.as_secs_f64()],
            )
            .await
            .map_err(db)?;
        rows.iter().map(|r| r.try_get(0).map_err(db)).collect()
    }

    async fn acquire_leadership(&self) -> Result<Option<Box<dyn Leadership>>, StoreError> {
        let held = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let cfg = dedicated_config(&self.dsn)?;
        let client = if self.tls {
            let t = tokio_postgres_rustls::MakeRustlsConnect::new(tls_config());
            let (client, conn) = cfg.connect(t).await.map_err(db)?;
            drive(conn, held.clone());
            client
        } else {
            let (client, conn) = cfg.connect(tokio_postgres::NoTls).await.map_err(db)?;
            drive(conn, held.clone());
            client
        };
        let got: bool = client
            .query_one("select pg_try_advisory_lock($1)", &[&LEADER_LOCK])
            .await
            .map_err(db)?
            .get(0);
        if !got {
            return Ok(None);
        }
        let client = Arc::new(client);
        ping(Arc::downgrade(&client), held.clone());
        Ok(Some(Box::new(PgLeadership {
            _client: client,
            held,
        })))
    }

    async fn events_after(
        &self,
        after: i64,
        tenant: Option<&str>,
        limit: i64,
    ) -> Result<Vec<Event>, StoreError> {
        let c = self.client().await?;
        let rows = match tenant {
            Some(t) => {
                let st = c
                    .prepare_cached(
                        "select * from outbox where tenant = $1 and id > $2 order by id limit $3",
                    )
                    .await
                    .map_err(db)?;
                c.query(&st, &[&t, &after, &limit]).await
            }
            None => {
                let st = c
                    .prepare_cached("select * from outbox where id > $1 order by id limit $2")
                    .await
                    .map_err(db)?;
                c.query(&st, &[&after, &limit]).await
            }
        }
        .map_err(db)?;
        rows.iter().map(event_row).collect()
    }

    async fn event_ids_after(&self, after: i64, limit: i64) -> Result<EventIds, StoreError> {
        let c = self.client().await?;
        let st = c
            .prepare_cached("select id, at from outbox where id > $1 order by id limit $2")
            .await
            .map_err(db)?;
        let ids = c
            .query(&st, &[&after, &limit])
            .await
            .map_err(db)?
            .iter()
            .map(|r| Ok((r.try_get(0).map_err(db)?, r.try_get(1).map_err(db)?)))
            .collect::<Result<Vec<_>, StoreError>>()?;
        let now = c
            .query_one("select clock_timestamp()", &[])
            .await
            .map_err(db)?
            .try_get(0)
            .map_err(db)?;
        Ok((ids, now))
    }

    async fn max_event_id(&self) -> Result<i64, StoreError> {
        self.max_id("outbox").await
    }

    async fn oldest_event_id(&self) -> Result<Option<i64>, StoreError> {
        let c = self.client().await?;
        let r = c
            .query_one("select min(id) from outbox", &[])
            .await
            .map_err(db)?;
        r.try_get(0).map_err(db)
    }

    async fn sink_cursor(&self, sink: &str) -> Result<i64, StoreError> {
        let c = self.client().await?;
        let r = c
            .query_opt("select last_id from sink_cursors where sink = $1", &[&sink])
            .await
            .map_err(db)?;
        Ok(match r {
            Some(r) => r.try_get(0).map_err(db)?,
            None => 0,
        })
    }

    async fn set_sink_cursor(&self, sink: &str, id: i64) -> Result<(), StoreError> {
        let c = self.client().await?;
        c.execute(
            "insert into sink_cursors (sink, last_id) values ($1, $2)
             on conflict (sink) do update set last_id = greatest(sink_cursors.last_id, excluded.last_id)",
            &[&sink, &id],
        )
        .await
        .map_err(db)?;
        Ok(())
    }

    async fn prune_events(
        &self,
        older_than: Duration,
        sinks: &[String],
    ) -> Result<u64, StoreError> {
        let c = self.client().await?;
        // An event a sink hasn't had yet stays, however old.
        c.execute(
            "delete from outbox where at < now() - make_interval(secs => $1)
               and id <= coalesce((select min(coalesce(c.last_id, 0)) from unnest($2::text[]) s(name)
                                   left join sink_cursors c on c.sink = s.name), 9223372036854775807)",
            &[&older_than.as_secs_f64(), &sinks],
        )
        .await
        .map_err(db)
    }

    async fn insert_journal(
        &self,
        entries: &[JournalEntry],
        pool: &str,
    ) -> Result<u64, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let st = tx
            .prepare_cached(
                "insert into journal (tenant, agent, uid, seq, entry_at, type, principal, detail, pool_id, cluster_uid)
                 values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) on conflict (uid, seq) do nothing",
            )
            .await
            .map_err(db)?;
        let mut added = 0;
        for e in entries {
            let (principal, detail) = (no_nul(&e.principal), without_nul(&e.detail));
            added += tx
                .execute(
                    &st,
                    &[
                        &e.tenant,
                        &e.agent,
                        &e.uid,
                        &e.seq,
                        &e.at,
                        &e.kind,
                        &&*principal,
                        &*detail,
                        &pool,
                        &e.cluster_uid,
                    ],
                )
                .await
                .map_err(db)?;
        }
        tx.commit().await.map_err(db)?;
        Ok(added)
    }

    async fn journal_after(
        &self,
        after: i64,
        tenant: Option<&str>,
        limit: i64,
    ) -> Result<Vec<JournalEntry>, StoreError> {
        let c = self.client().await?;
        let st = c
            .prepare_cached(
                "select * from journal where id > $1 and ($2::text is null or tenant = $2)
                 order by id limit $3",
            )
            .await
            .map_err(db)?;
        c.query(&st, &[&after, &tenant, &limit])
            .await
            .map_err(db)?
            .iter()
            .map(journal_row)
            .collect()
    }

    async fn display_steps(
        &self,
        tenant: &str,
        agent: &str,
        cluster_uid: &str,
        after: i64,
        limit: i64,
    ) -> Result<Vec<JournalEntry>, StoreError> {
        let c = self.client().await?;
        let st = c
            .prepare_cached(
                "select * from journal where tenant = $1 and agent = $2 and type = 'display_step'
                   and cluster_uid = $3 and id > $4 order by id limit $5",
            )
            .await
            .map_err(db)?;
        c.query(&st, &[&tenant, &agent, &cluster_uid, &after, &limit])
            .await
            .map_err(db)?
            .iter()
            .map(journal_row)
            .collect()
    }

    async fn journal_ids_after(&self, after: i64, limit: i64) -> Result<EventIds, StoreError> {
        let c = self.client().await?;
        let st = c
            .prepare_cached("select id, at from journal where id > $1 order by id limit $2")
            .await
            .map_err(db)?;
        let ids = c
            .query(&st, &[&after, &limit])
            .await
            .map_err(db)?
            .iter()
            .map(|r| Ok((r.try_get(0).map_err(db)?, r.try_get(1).map_err(db)?)))
            .collect::<Result<Vec<_>, StoreError>>()?;
        let now = c
            .query_one("select clock_timestamp()", &[])
            .await
            .map_err(db)?
            .try_get(0)
            .map_err(db)?;
        Ok((ids, now))
    }

    async fn max_journal_id(&self) -> Result<i64, StoreError> {
        self.max_id("journal").await
    }

    async fn oldest_journal_id(&self) -> Result<Option<i64>, StoreError> {
        let c = self.client().await?;
        c.query_one("select min(id) from journal", &[])
            .await
            .map_err(db)?
            .try_get(0)
            .map_err(db)
    }

    async fn prune_journal(
        &self,
        older_than: Duration,
        sinks: &[String],
    ) -> Result<u64, StoreError> {
        let c = self.client().await?;
        // An entry a sink hasn't had yet stays, however old, and a recorded step stays as long
        // as its frames: until the day its last one expires.
        c.execute(
            "delete from journal where at < now() - make_interval(secs => $1)
               and id <= coalesce((select min(coalesce(c.last_id, 0)) from unnest($2::text[]) s(name)
                                   left join sink_cursors c on c.sink = s.name), 9223372036854775807)
               and not (type = 'display_step' and coalesce(
                     greatest(left(detail->'after'->>'id', 10), left(detail->'before'->>'id', 10)),
                     to_char(entry_at + interval '30 days', 'YYYY-MM-DD'))
                   >= to_char(now() at time zone 'utc', 'YYYY-MM-DD'))",
            &[&older_than.as_secs_f64(), &sinks],
        )
        .await
        .map_err(db)
    }

    async fn scalings(&self) -> Result<Vec<PoolScaling>, StoreError> {
        let c = self.client().await?;
        c.query("select * from pool_scaling order by pool_id", &[])
            .await
            .map_err(db)?
            .iter()
            .map(|r| {
                let scaler: serde_json::Value = r.try_get("scaler").map_err(db)?;
                Ok(PoolScaling {
                    pool: r.try_get("pool_id").map_err(db)?,
                    min_chunks: r.try_get("min_chunks").map_err(db)?,
                    max_chunks: r.try_get("max_chunks").map_err(db)?,
                    headroom: r.try_get("headroom").map_err(db)?,
                    scaler: serde_json::from_value(scaler)
                        .map_err(|e| StoreError::Other(e.to_string()))?,
                })
            })
            .collect()
    }

    async fn put_scaling(&self, p: &PoolScaling) -> Result<(), StoreError> {
        p.validate().map_err(StoreError::Other)?;
        let scaler =
            serde_json::to_value(&p.scaler).map_err(|e| StoreError::Other(e.to_string()))?;
        let c = self.client().await?;
        c.execute(
            "insert into pool_scaling (pool_id, min_chunks, max_chunks, headroom, scaler)
             values ($1, $2, $3, $4, $5)
             on conflict (pool_id) do update set min_chunks = excluded.min_chunks,
               max_chunks = excluded.max_chunks, headroom = excluded.headroom,
               scaler = excluded.scaler, source = 'api'",
            &[&p.pool, &p.min_chunks, &p.max_chunks, &p.headroom, &scaler],
        )
        .await
        .map_err(db)?;
        Ok(())
    }

    async fn sync_flag_scalings(&self, flags: &[PoolScaling]) -> Result<(), StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let pools: Vec<String> = flags.iter().map(|f| f.pool.clone()).collect();
        tx.execute(
            "delete from pool_scaling where source = 'flag' and not (pool_id = any($1))",
            &[&pools],
        )
        .await
        .map_err(db)?;
        for p in flags {
            p.validate().map_err(StoreError::Other)?;
            let scaler =
                serde_json::to_value(&p.scaler).map_err(|e| StoreError::Other(e.to_string()))?;
            tx.execute(
                "insert into pool_scaling (pool_id, min_chunks, max_chunks, headroom, scaler, source)
                 values ($1, $2, $3, $4, $5, 'flag')
                 on conflict (pool_id) do update set min_chunks = excluded.min_chunks,
                   max_chunks = excluded.max_chunks, headroom = excluded.headroom,
                   scaler = excluded.scaler, source = 'flag'",
                &[&p.pool, &p.min_chunks, &p.max_chunks, &p.headroom, &scaler],
            )
            .await
            .map_err(db)?;
        }
        tx.commit().await.map_err(db)
    }

    async fn delete_scaling(&self, pool: &str) -> Result<bool, StoreError> {
        let c = self.client().await?;
        let n = c
            .execute("delete from pool_scaling where pool_id = $1", &[&pool])
            .await
            .map_err(db)?;
        Ok(n > 0)
    }

    async fn chunk_agent_counts(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, StoreError> {
        let c = self.client().await?;
        // A chunk named in `moved_from` may still hold a copy to rescue: never empty.
        c.query(
            "select id, count(*) from (
               select chunk_id id from agents where chunk_id is not null
               union all select moved_from from agents where moved_from is not null) h
             group by id",
            &[],
        )
        .await
        .map_err(db)?
        .iter()
        .map(|r| Ok((r.try_get(0).map_err(db)?, r.try_get(1).map_err(db)?)))
        .collect()
    }

    async fn drain_chunk(&self, id: &str) -> Result<bool, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        // Lock the chunk first, then look for agents in a statement of its own: it sees every
        // placement that held the lock before us (one reserving room now waits, then finds the
        // chunk draining).
        let active = tx
            .query_opt(
                "select 1 from chunks where id = $1 and state = 'active' for update",
                &[&id],
            )
            .await
            .map_err(db)?;
        if active.is_none() {
            return Ok(false);
        }
        let busy: bool = tx
            .query_one(
                "select exists (select 1 from agents where chunk_id = $1 or moved_from = $1)",
                &[&id],
            )
            .await
            .map_err(db)?
            .get(0);
        if busy {
            return Ok(false);
        }
        tx.execute(
            "update chunks set state = 'draining', draining_since = now() where id = $1",
            &[&id],
        )
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(true)
    }

    async fn releasable_chunks(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, StoreError> {
        let c = self.client().await?;
        c.query(
            &format!(
                "select chunk_id, count(*) from agents where chunk_id is not null
                   and chunk_id not in (select moved_from from agents where moved_from is not null)
                 group by chunk_id having bool_and({RELEASABLE})"
            ),
            &[],
        )
        .await
        .map_err(db)?
        .iter()
        .map(|r| Ok((r.try_get(0).map_err(db)?, r.try_get(1).map_err(db)?)))
        .collect()
    }

    async fn drain_chunk_releasing(&self, id: &str) -> Result<bool, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let active = tx
            .query_opt(
                "select 1 from chunks where id = $1 and state = 'active' for update",
                &[&id],
            )
            .await
            .map_err(db)?;
        if active.is_none() {
            return Ok(false);
        }
        // A resume locks its agent before the chunk: skip, never wait, so the two can't deadlock.
        let total: i64 = tx
            .query_one("select count(*) from agents where chunk_id = $1", &[&id])
            .await
            .map_err(db)?
            .get(0);
        let locked = tx
            .query(
                &format!(
                    "select {RELEASABLE} from agents where chunk_id = $1 for update skip locked"
                ),
                &[&id],
            )
            .await
            .map_err(db)?;
        let rescuing: bool = tx
            .query_one(
                "select exists (select 1 from agents where moved_from = $1)",
                &[&id],
            )
            .await
            .map_err(db)?
            .get(0);
        if rescuing || locked.len() as i64 != total || locked.iter().any(|r| !r.get::<_, bool>(0)) {
            return Ok(false);
        }
        tx.execute(
            "update agents set chunk_id = null, epoch = epoch + 1, version = version + 1
             where chunk_id = $1",
            &[&id],
        )
        .await
        .map_err(db)?;
        tx.execute(
            "update chunks set state = 'draining', draining_since = now() where id = $1",
            &[&id],
        )
        .await
        .map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(true)
    }

    async fn undrain(&self, id: &str) -> Result<(), StoreError> {
        let c = self.client().await?;
        c.execute(
            "update chunks set state = 'active', draining_since = null
             where id = $1 and state = 'draining'",
            &[&id],
        )
        .await
        .map_err(db)?;
        Ok(())
    }

    async fn undrain_stale(&self, older_than: Duration) -> Result<u64, StoreError> {
        let c = self.client().await?;
        c.execute(
            "update chunks set state = 'active', draining_since = null
             where state = 'draining' and lease_until > now()
               and draining_since < now() - make_interval(secs => $1)",
            &[&older_than.as_secs_f64()],
        )
        .await
        .map_err(db)
    }

    async fn listen_agents(&self) -> Result<tokio::sync::mpsc::Receiver<String>, StoreError> {
        let (tx, rx) = tokio::sync::mpsc::channel(1024);
        if self.tls {
            let t = tokio_postgres_rustls::MakeRustlsConnect::new(tls_config());
            let (client, conn) = dedicated_config(&self.dsn)?.connect(t).await.map_err(db)?;
            spawn_listener(client, conn, tx).await?;
        } else {
            let (client, conn) = dedicated_config(&self.dsn)?
                .connect(tokio_postgres::NoTls)
                .await
                .map_err(db)?;
            spawn_listener(client, conn, tx).await?;
        }
        Ok(rx)
    }
}

/// Drives a dedicated connection that LISTENs. The task owns the only sender and, once
/// subscribed, the client: when the connection dies both go, and the receiver sees the end.
async fn spawn_listener<S, T>(
    client: tokio_postgres::Client,
    mut conn: tokio_postgres::Connection<S, T>,
    tx: tokio::sync::mpsc::Sender<String>,
) -> Result<(), StoreError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    use futures_util::StreamExt;
    let (hand_over, client_rx) = tokio::sync::oneshot::channel::<tokio_postgres::Client>();
    tokio::spawn(async move {
        let mut client_rx = Some(client_rx);
        let mut _client: Option<tokio_postgres::Client> = None;
        let mut stream = futures_util::stream::poll_fn(move |cx| conn.poll_message(cx));
        loop {
            tokio::select! {
                c = async { client_rx.as_mut()?.await.ok() }, if client_rx.is_some() => {
                    client_rx = None;
                    _client = c;
                }
                msg = stream.next() => match msg {
                    Some(Ok(tokio_postgres::AsyncMessage::Notification(n))) => {
                        if tx.send(n.payload().to_owned()).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => {
                        tracing::warn!(error = %e, "cluster store listener closed");
                        break;
                    }
                    None => break,
                },
                () = tx.closed() => break,
            }
        }
    });
    client
        .batch_execute("listen basera_agents")
        .await
        .map_err(db)?;
    let _ = hand_over.send(client);
    Ok(())
}

/// A long-lived connection that notices a dead or black-holed server within seconds.
fn dedicated_config(dsn: &str) -> Result<tokio_postgres::Config, StoreError> {
    let mut cfg: tokio_postgres::Config = dsn
        .parse()
        .map_err(|e| StoreError::Other(format!("dsn: {e}")))?;
    cfg.keepalives(true)
        .keepalives_idle(Duration::from_secs(5))
        .keepalives_interval(Duration::from_secs(2))
        .keepalives_retries(3)
        .tcp_user_timeout(Duration::from_secs(10))
        .connect_timeout(Duration::from_secs(5));
    Ok(cfg)
}

/// Gives the role up when the server stops answering, before another router can take it.
fn ping(client: std::sync::Weak<tokio_postgres::Client>, held: Arc<std::sync::atomic::AtomicBool>) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let Some(c) = client.upgrade() else { return };
            let ok = matches!(
                tokio::time::timeout(Duration::from_secs(3), c.simple_query("select 1")).await,
                Ok(Ok(_))
            );
            if !ok {
                tracing::warn!("leadership connection stopped answering");
                held.store(false, std::sync::atomic::Ordering::SeqCst);
                return;
            }
        }
    });
}

#[derive(Debug)]
struct PgLeadership {
    _client: Arc<tokio_postgres::Client>,
    held: Arc<std::sync::atomic::AtomicBool>,
}

impl Leadership for PgLeadership {
    fn held(&self) -> bool {
        self.held.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Drives a dedicated connection, marking `held` false when it ends.
fn drive<S, T>(conn: tokio_postgres::Connection<S, T>, held: Arc<std::sync::atomic::AtomicBool>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            tracing::warn!(error = %e, "leadership connection closed");
        }
        held.store(false, std::sync::atomic::Ordering::SeqCst);
    });
}

/// Postgres refuses U+0000 in text and jsonb. An entry carries what an agent sent (a path, a
/// command), so a NUL there is stored as U+FFFD rather than holding up every entry after it.
fn no_nul(s: &str) -> std::borrow::Cow<'_, str> {
    if s.contains('\0') {
        s.replace('\0', "\u{FFFD}").into()
    } else {
        s.into()
    }
}

/// [`no_nul`] over every string and key of `v`.
fn without_nul(v: &serde_json::Value) -> std::borrow::Cow<'_, serde_json::Value> {
    use serde_json::Value;
    fn has(v: &Value) -> bool {
        match v {
            Value::String(s) => s.contains('\0'),
            Value::Array(a) => a.iter().any(has),
            Value::Object(o) => o.iter().any(|(k, v)| k.contains('\0') || has(v)),
            _ => false,
        }
    }
    fn clean(v: &Value) -> Value {
        match v {
            Value::String(s) => Value::String(no_nul(s).into_owned()),
            Value::Array(a) => Value::Array(a.iter().map(clean).collect()),
            Value::Object(o) => Value::Object(
                o.iter()
                    .map(|(k, v)| (no_nul(k).into_owned(), clean(v)))
                    .collect(),
            ),
            other => other.clone(),
        }
    }
    if has(v) {
        std::borrow::Cow::Owned(clean(v))
    } else {
        std::borrow::Cow::Borrowed(v)
    }
}

fn journal_row(r: &tokio_postgres::Row) -> Result<JournalEntry, StoreError> {
    Ok(JournalEntry {
        tenant: r.try_get("tenant").map_err(db)?,
        agent: r.try_get("agent").map_err(db)?,
        uid: r.try_get("uid").map_err(db)?,
        seq: r.try_get("seq").map_err(db)?,
        at: r.try_get("entry_at").map_err(db)?,
        kind: r.try_get("type").map_err(db)?,
        principal: r.try_get("principal").map_err(db)?,
        detail: r.try_get("detail").map_err(db)?,
        cursor: r.try_get("id").map_err(db)?,
        cluster_uid: r.try_get("cluster_uid").map_err(db)?,
    })
}

#[cfg(test)]
mod nul_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn nuls_become_replacement_characters_everywhere() {
        let v = json!({"path": "a\u{0}b", "args": ["x", "\u{0}"], "k\u{0}": {"n": 1}});
        assert_eq!(
            *without_nul(&v),
            json!({"path": "a\u{FFFD}b", "args": ["x", "\u{FFFD}"], "k\u{FFFD}": {"n": 1}})
        );
        let plain = json!({"path": "a\\u0000b"});
        assert!(
            matches!(without_nul(&plain), std::borrow::Cow::Borrowed(_)),
            "an escape is not a NUL"
        );
        assert_eq!(no_nul("user:\u{0}x"), "user:\u{FFFD}x");
    }
}
