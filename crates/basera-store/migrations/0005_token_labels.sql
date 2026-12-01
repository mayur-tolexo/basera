-- Labels on a token (JSON object of strings): its callers' audit events carry them.
ALTER TABLE tokens ADD COLUMN labels TEXT NOT NULL DEFAULT '{}';
