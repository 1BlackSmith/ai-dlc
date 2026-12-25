-- Free-form comments: one row per question, independent of a development run.
CREATE TABLE IF NOT EXISTS agent_chats (
  id uuid PRIMARY KEY,
  card_id bigint NOT NULL,
  comment_id bigint NOT NULL UNIQUE,
  author_id bigint NOT NULL,
  body text NOT NULL,
  status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'running', 'ready', 'done')),
  attempts integer NOT NULL DEFAULT 0,
  result jsonb,
  applied integer NOT NULL DEFAULT 0,
  notes jsonb NOT NULL DEFAULT '[]',
  waited boolean NOT NULL DEFAULT false,
  created_at timestamptz NOT NULL DEFAULT now(),
  available_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS agent_chats_open ON agent_chats (status, available_at) WHERE status <> 'done';

-- Comments written before the upgrade stay history and are not answered.
ALTER TABLE agent_installation ADD COLUMN IF NOT EXISTS chat_since timestamptz NOT NULL DEFAULT now();
