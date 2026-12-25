CREATE TABLE IF NOT EXISTS agent_runs (
  id uuid PRIMARY KEY,
  card_id bigint NOT NULL,
  state jsonb NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);

-- A finished card stays open for rework until it is archived.
DROP INDEX IF EXISTS one_active_run_per_card;
CREATE UNIQUE INDEX IF NOT EXISTS one_open_run_per_card ON agent_runs (card_id)
  WHERE (state->>'stage') NOT IN ('closed', 'cancelled');

CREATE TABLE IF NOT EXISTS agent_events (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  run_id uuid NOT NULL REFERENCES agent_runs(id),
  stage text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS agent_commands (
  comment_id bigint PRIMARY KEY,
  card_id bigint NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS agent_jobs (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  run_id uuid NOT NULL REFERENCES agent_runs(id),
  job_key text NOT NULL UNIQUE,
  status text NOT NULL DEFAULT 'pending',
  attempts integer NOT NULL DEFAULT 0,
  generation integer NOT NULL DEFAULT 0,
  available_at timestamptz NOT NULL DEFAULT now(),
  lease_until timestamptz
);
CREATE INDEX IF NOT EXISTS agent_jobs_ready ON agent_jobs (status, available_at, id);
CREATE UNIQUE INDEX IF NOT EXISTS agent_jobs_running ON agent_jobs (run_id) WHERE status = 'running';

CREATE TABLE IF NOT EXISTS agent_outbox (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  run_id uuid NOT NULL REFERENCES agent_runs(id),
  event_key text NOT NULL UNIQUE,
  payload jsonb NOT NULL,
  done boolean NOT NULL DEFAULT false,
  attempts integer NOT NULL DEFAULT 0,
  available_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS agent_installation (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  installed_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO agent_installation (singleton) VALUES (true) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS agent_executions (
  run_id uuid NOT NULL REFERENCES agent_runs(id),
  number integer NOT NULL,
  reserved_usd double precision NOT NULL,
  actual_usd double precision,
  outcome text,
  started_at timestamptz NOT NULL DEFAULT now(),
  ended_at timestamptz,
  PRIMARY KEY (run_id, number)
);