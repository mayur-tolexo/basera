use crate::schema::MIGRATIONS;
use crate::*;
use deadpool_postgres::{Manager, ManagerConfig, Pool, RecyclingMethod};
use std::time::Duration;
use tokio_postgres::{Row, error::SqlState};

const RESERVE: &str = "
update chunks set res_cpu_millis = res_cpu_millis + $2, res_memory_bytes = res_memory_bytes + $3
where id = $1 and state = 'active' and lease_until > now()
  and res_cpu_millis + $2 <= (cap_cpu_millis * cpu_overcommit)::bigint
  and res_memory_bytes + $3 <= cap_memory_bytes
returning id";

const RELEASE: &str = "
update chunks set res_cpu_millis = greatest(res_cpu_millis - $2, 0),
                  res_memory_bytes = greatest(res_memory_bytes - $3, 0)
where id = $1";

const HOLDING: &str = "('Starting', 'Running', 'Paused')";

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
    let _ = rustls::crypto::ring::default_provider().install_default();
    let roots = rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth()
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
        },
        version: r.try_get("version").map_err(db)?,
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
        },
        reserved: Need {
            cpu_millis: r.try_get("res_cpu_millis").map_err(db)?,
            memory_bytes: r.try_get("res_memory_bytes").map_err(db)?,
        },
        lease_until: r.try_get("lease_until").map_err(db)?,
        state: r.try_get("state").map_err(db)?,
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
        c.batch_execute("truncate agents, chunks, shared_objects, tokens")
            .await
            .map_err(db)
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

    async fn renew_chunk(&self, c: &ChunkRegistration, ttl: Duration) -> Result<(), StoreError> {
        let client = self.client().await?;
        let sql = format!(
            "insert into chunks (id, pool, endpoint, labels, cap_cpu_millis, cap_memory_bytes, cpu_overcommit, lease_until)
             values ($1, $2, $3, $4, $5, $6, $7, now() + make_interval(secs => $8))
             on conflict (id) do update set pool = excluded.pool, endpoint = excluded.endpoint,
               labels = excluded.labels, cap_cpu_millis = excluded.cap_cpu_millis,
               cap_memory_bytes = excluded.cap_memory_bytes, cpu_overcommit = excluded.cpu_overcommit,
               lease_until = excluded.lease_until, state = 'active',
               res_cpu_millis = (select coalesce(sum(cpu_millis), 0)::bigint from agents
                                 where chunk_id = $1 and phase in {HOLDING}),
               res_memory_bytes = (select coalesce(sum(memory_bytes), 0)::bigint from agents
                                   where chunk_id = $1 and phase in {HOLDING})"
        );
        let st = client.prepare_cached(&sql).await.map_err(db)?;
        client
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
                ],
            )
            .await
            .map_err(db)?;
        Ok(())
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

    async fn place(&self, a: &NewAgent, chunk_id: &str) -> Result<Placed, StoreError> {
        let mut c = self.client().await?;
        let tx = c.transaction().await.map_err(db)?;
        let inserted = tx
            .query_opt(
                "insert into agents (tenant, name, uid, spec, phase, chunk_id, cpu_millis, memory_bytes)
                 values ($1, $2, $3, $4, 'Starting', $5, $6, $7)
                 on conflict (tenant, name) do nothing returning *",
                &[&a.tenant, &a.name, &a.uid, &a.spec, &chunk_id, &a.need.cpu_millis, &a.need.memory_bytes],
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
                &[&chunk_id, &a.need.cpu_millis, &a.need.memory_bytes],
            )
            .await
            .map_err(db)?;
        if reserved.is_none() {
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
                "update agents set phase = $3, version = version + 1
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
            tx.execute(RELEASE, &[chunk, &a.need.cpu_millis, &a.need.memory_bytes])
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
            .query_opt(RESERVE, &[chunk, &a.need.cpu_millis, &a.need.memory_bytes])
            .await
            .map_err(db)?
            .is_none()
        {
            return Ok(false);
        }
        tx.execute(
            "update agents set phase = 'Starting', version = version + 1 where tenant = $1 and name = $2",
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
            "update agents set spec = $3, cpu_millis = $4, memory_bytes = $5, version = version + 1
             where tenant = $1 and name = $2",
            &[&tenant, &name, spec, &need.cpu_millis, &need.memory_bytes],
        )
        .await
        .map_err(db)?;
        Ok(())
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
            tx.execute(RELEASE, &[chunk, &a.need.cpu_millis, &a.need.memory_bytes])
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
            "insert into tokens (id, name, tenant, platform_admin, secret_sha256, created_at, expires_at, revoked_at)
             values ($1, $2, $3, $4, $5, $6, $7, $8)
             on conflict (id) do update set name = excluded.name, tenant = excluded.tenant,
               platform_admin = excluded.platform_admin, secret_sha256 = excluded.secret_sha256,
               expires_at = excluded.expires_at, revoked_at = excluded.revoked_at",
            &[&t.id, &t.name, &t.tenant, &t.platform_admin, &t.secret_sha256, &t.created_at, &t.expires_at, &t.revoked_at],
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

    async fn listen_agents(&self) -> Result<tokio::sync::mpsc::Receiver<String>, StoreError> {
        let (tx, rx) = tokio::sync::mpsc::channel(1024);
        if self.tls {
            let t = tokio_postgres_rustls::MakeRustlsConnect::new(tls_config());
            let (client, conn) = tokio_postgres::connect(&self.dsn, t).await.map_err(db)?;
            spawn_listener(client, conn, tx).await?;
        } else {
            let (client, conn) = tokio_postgres::connect(&self.dsn, tokio_postgres::NoTls)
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
