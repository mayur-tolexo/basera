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
];
