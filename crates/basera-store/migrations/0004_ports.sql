-- Each agent's exposed ports (spec.ports) by slug, written with the agent in one transaction:
-- a slug names one port on the daemon, and a request finds its agent without a scan.
CREATE TABLE ports (
    slug   TEXT PRIMARY KEY,
    tenant TEXT NOT NULL,
    name   TEXT NOT NULL,
    port   INTEGER NOT NULL,
    public INTEGER NOT NULL DEFAULT 0
) STRICT;
CREATE INDEX ports_agent ON ports (tenant, name);
