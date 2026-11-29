-- Watch catch-up reads one tenant's events of one kind in seq order.
DROP INDEX idx_events_kind_seq;
CREATE INDEX idx_events_tenant_kind_seq ON events (tenant, api_group, kind, seq);
