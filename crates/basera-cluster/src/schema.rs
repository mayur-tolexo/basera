/// Applied in order, each once, recorded in basera_schema. Never edit an applied entry.
pub const MIGRATIONS: &[&str] = &[
    r#"
create table chunks (
  id text primary key,
  pool text not null,
  endpoint text not null,
  labels jsonb not null default '{}',
  cap_cpu_millis bigint not null,
  cap_memory_bytes bigint not null,
  cpu_overcommit double precision not null default 1,
  res_cpu_millis bigint not null default 0,
  res_memory_bytes bigint not null default 0,
  state text not null default 'active',
  lease_until timestamptz not null
);
create table agents (
  tenant text not null,
  name text not null,
  uid text not null,
  spec jsonb not null,
  phase text not null,
  chunk_id text references chunks(id),
  epoch bigint not null default 1,
  cpu_millis bigint not null,
  memory_bytes bigint not null,
  version bigint not null default 1,
  primary key (tenant, name)
);
create index agents_chunk on agents (chunk_id) where chunk_id is not null;
create table shared_objects (
  kind text not null,
  tenant text not null,
  name text not null,
  body jsonb not null,
  version bigint not null default 1,
  primary key (kind, tenant, name)
);
create table tokens (
  id text primary key,
  name text not null,
  tenant text not null,
  platform_admin boolean not null,
  secret_sha256 text not null,
  created_at timestamptz not null,
  expires_at timestamptz,
  revoked_at timestamptz
);
create function basera_agent_notify() returns trigger language plpgsql as $$
begin
  if tg_op = 'DELETE' then
    perform pg_notify('basera_agents', old.tenant || '/' || old.name);
  else
    perform pg_notify('basera_agents', new.tenant || '/' || new.name);
  end if;
  return null;
end $$;
create trigger agents_notify after insert or update or delete on agents
  for each row execute function basera_agent_notify();
"#,
    // Deletes become tombstones until every chunk has had the chance to apply them.
    r#"alter table shared_objects add column deleted_at timestamptz;"#,
    // The last durable snapshot of each agent, and when a chunk was declared lost.
    r#"alter table agents add column snapshot_ref text, add column snapshot_epoch bigint;
       alter table chunks add column lost_at timestamptz;"#,
    // Pools are the tenant boundary. Chunks from before pools join a shared `default` pool.
    r#"
create table pools (
  id text primary key,
  tenancy text not null check (tenancy in ('shared', 'dedicated')),
  tenant text,
  tiers text[] not null default '{}',
  created_at timestamptz not null default now(),
  check ((tenancy = 'dedicated') = (tenant is not null))
);
create unique index pools_dedicated_tenant on pools (tenant) where tenancy = 'dedicated';
create table tenants (id text primary key, tier text not null);
insert into pools (id, tenancy) values ('default', 'shared');
insert into pools (id, tenancy) select distinct pool, 'shared' from chunks on conflict do nothing;
alter table agents
  add column pool_id text references pools(id),
  add column snapshot_seq bigint,
  add column snapshot_wanted bigint,
  add column snapshot_pending boolean not null default false,
  add column failure_reason text,
  add column phase_since timestamptz not null default now();
update agents a set pool_id = coalesce((select c.pool from chunks c where c.id = a.chunk_id), 'default');
alter table agents alter column pool_id set not null;
create index agents_starting on agents (phase_since) where phase = 'Starting';
"#,
    // Every lifecycle change becomes an event in the same transaction; the id is the cluster's
    // change version. `at` is the insert's wall clock, which readers use to tell a rolled-back
    // id from one still in flight.
    r#"
create table outbox (
  id bigserial primary key,
  at timestamptz not null default clock_timestamp(),
  tenant text not null,
  name text not null,
  uid text not null,
  epoch bigint not null,
  kind text not null,
  phase text,
  chunk_id text,
  pool_id text,
  reason text
);
create index outbox_tenant on outbox (tenant, id);
create table sink_cursors (sink text primary key, last_id bigint not null default 0);
create function basera_agent_event() returns trigger language plpgsql as $$
declare k text;
begin
  if tg_op = 'DELETE' then
    insert into outbox (tenant, name, uid, epoch, kind, phase, chunk_id, pool_id, reason)
      values (old.tenant, old.name, old.uid, old.epoch, 'deleted', old.phase, old.chunk_id,
              old.pool_id, old.failure_reason);
    return null;
  elsif tg_op = 'INSERT' then
    k := 'created';
  elsif new.phase is distinct from old.phase then
    k := lower(new.phase);
  elsif new.epoch is distinct from old.epoch or new.chunk_id is distinct from old.chunk_id then
    k := 'moved';
  else
    return null;
  end if;
  insert into outbox (tenant, name, uid, epoch, kind, phase, chunk_id, pool_id, reason)
    values (new.tenant, new.name, new.uid, new.epoch, k, new.phase, new.chunk_id, new.pool_id,
            new.failure_reason);
  return null;
end $$;
create trigger agents_events after insert or update or delete on agents
  for each row execute function basera_agent_event();
"#,
    // Pool sizing, set by admins: the controller keeps `headroom` empty chunks between min and
    // max. A draining chunk takes no placements while its removal is under way.
    r#"
create table pool_scaling (
  pool_id text primary key references pools(id) on delete cascade,
  min_chunks int not null,
  max_chunks int not null,
  headroom int not null,
  scaler jsonb not null,
  -- 'flag' rows follow the routers' --pool-scale flags; 'api' rows are left alone by them.
  source text not null default 'api'
);
alter table chunks add column draining_since timestamptz;
"#,
    // Whether an agent's snapshot holds its latest state: set when one is recorded, cleared when
    // it runs again. Only then may scale-down release the agent from its chunk.
    r#"
alter table agents add column snapshot_current boolean not null default false;
create function basera_snapshot_staleness() returns trigger language plpgsql as $$
begin
  if new.phase in ('Starting', 'Running', 'Paused') and new.phase is distinct from old.phase then
    new.snapshot_current := false;
  end if;
  return new;
end $$;
create trigger agents_snapshot_staleness before update on agents
  for each row execute function basera_snapshot_staleness();
"#,
    // Exposed ports by slug, kept from each agent's spec.ports by trigger, so every path that
    // writes a spec claims its slugs (a slug held elsewhere fails the write). A change on a
    // running agent is a `ports` event, so the route feed carries it.
    r#"
create table ports (
  slug text primary key,
  tenant text not null,
  name text not null,
  port int not null,
  public boolean not null default false,
  foreign key (tenant, name) references agents (tenant, name) on delete cascade
);
create index ports_agent on ports (tenant, name);
create function basera_agent_ports() returns trigger language plpgsql as $$
begin
  if tg_op = 'UPDATE' and new.spec->'ports' is not distinct from old.spec->'ports' then
    return null;
  end if;
  delete from ports where tenant = new.tenant and name = new.name;
  insert into ports (slug, tenant, name, port, public)
    select p->>'slug', new.tenant, new.name, (p->>'port')::int, coalesce((p->>'public')::boolean, false)
    from jsonb_array_elements(coalesce(new.spec->'ports', '[]')) p
    where p->>'slug' is not null;
  if tg_op = 'UPDATE' and new.phase = 'Running' then
    insert into outbox (tenant, name, uid, epoch, kind, phase, chunk_id, pool_id, reason)
      values (new.tenant, new.name, new.uid, new.epoch, 'ports', new.phase, new.chunk_id,
              new.pool_id, new.failure_reason);
  end if;
  return null;
end $$;
create trigger agents_ports after insert or update of spec on agents
  for each row execute function basera_agent_ports();
"#,
    // Agent journals shipped by chunks, kept for platforms to read and webhooks to receive.
    r#"
create table journal (
  id bigserial primary key,
  at timestamptz not null default clock_timestamp(),
  tenant text not null,
  agent text not null,
  uid text not null,
  seq bigint not null,
  entry_at timestamptz not null,
  type text not null,
  principal text not null,
  detail jsonb not null,
  cluster_uid text,
  pool_id text,
  unique (uid, seq)
);
create index journal_tenant on journal (tenant, id);
"#,
    // Labels on a token: its callers' audit events carry them.
    "alter table tokens add column labels jsonb not null default '{}';",
    // Named snapshots, kept until deleted. A row is 'pending' from the router's claim until the
    // chunk's upload is recorded at the same uid and epoch.
    r#"
create table named_snapshots (
  tenant text not null,
  agent_uid text not null,
  name text not null,
  snapshot_ref text not null,
  epoch bigint not null,
  state text not null default 'pending' check (state in ('pending', 'ready')),
  size bigint not null default 0,
  memory boolean not null default false,
  claim text not null default '',
  created_at timestamptz not null default now(),
  primary key (tenant, agent_uid, name)
);
"#,
    // Free warm slots a chunk reported in its last lease renewal, by tenant/class (RFC-0005).
    "alter table chunks add column warm jsonb not null default '{}';",
    // Named snapshots a chunk encrypted (RFC-0008); every earlier one is in the clear.
    "alter table named_snapshots add column sealed boolean not null default false;",
    // Accelerator devices by class (RFC-0007): what a chunk offers, what its agents hold and
    // what each agent needs, counted like CPU and memory. A class missing from a map is zero.
    r#"
alter table chunks add column cap_devices jsonb not null default '{}',
                   add column res_devices jsonb not null default '{}';
alter table agents add column devices jsonb not null default '{}';
create function basera_devices_add(have jsonb, delta jsonb, sign bigint) returns jsonb
language sql immutable as $$
  select coalesce(jsonb_object_agg(k, v), '{}') from (
    select k, coalesce((have->>k)::bigint, 0) + sign * coalesce((delta->>k)::bigint, 0) as v
    from jsonb_object_keys(have || delta) as k
  ) s where v > 0
$$;
create function basera_devices_fit(cap jsonb, res jsonb, need jsonb) returns boolean
language sql immutable as $$
  select coalesce(bool_and(coalesce((res->>k)::bigint, 0) + (need->>k)::bigint
                           <= coalesce((cap->>k)::bigint, 0)), true)
  from jsonb_object_keys(need) as k
$$;
"#,
    // RFC-0009. `lost_from`: the phase an agent had before its chunk was lost, kept until it
    // wakes again. `moved_from`: the lost chunk it was unlinked from, whose copy may be newer
    // than the one it would wake from, until that chunk reports the copy rescued or gone.
    // `ran_epoch`: the last placement it ran at, so a stale start knows whether its chunk holds
    // newer state than its snapshot.
    r#"
alter table agents add column lost_from text, add column moved_from text,
  add column moved_at timestamptz, add column ran_epoch bigint;
update agents set ran_epoch = epoch
  where phase in ('Running', 'Paused') or (phase in ('Suspended', 'Starting') and chunk_id is not null);
alter table named_snapshots add column rescued_from text;
create or replace function basera_snapshot_staleness() returns trigger language plpgsql as $$
begin
  if new.phase in ('Starting', 'Running', 'Paused') and new.phase is distinct from old.phase then
    new.snapshot_current := false;
  end if;
  if new.phase = 'Running' and new.phase is distinct from old.phase then
    new.ran_epoch := new.epoch;
  end if;
  return new;
end $$;
"#,
    // Suspended agents still on a chunk, oldest first, for releasing them to the store.
    "create index agents_suspended_on_chunk on agents (phase_since)
       where phase = 'Suspended' and chunk_id is not null;",
    // An agent's recorded display steps, read in order.
    "create index journal_display_steps on journal (tenant, agent, id) where type = 'display_step';",
    // A stopping chunk: placed on no more, its agents handed on as their snapshots land. A column
    // of its own, so routers that predate it still see the chunk as active and route to it.
    "alter table chunks add column stopping boolean not null default false;",
    // A chunk's disk as its last renewal reported it; null from chunks that predate it, which
    // placement then doesn't check. An agent's disk sizes, so a move counts them on its new chunk.
    r#"
alter table chunks add column disk_free_bytes bigint, add column disk_total_bytes bigint,
  add column disk_promised_bytes bigint, add column checkpoint_reserve_bytes bigint,
  add column disk_floor_bytes bigint, add column disk_overcommit double precision,
  add column disk_reserve_checkpoints boolean;
alter table agents add column disk_bytes bigint not null default 0;
"#,
    // Each chunk's last claim or miss per class, so any router can idle a class pool-wide.
    "alter table chunks add column warm_wanted jsonb not null default '{}';",
];
