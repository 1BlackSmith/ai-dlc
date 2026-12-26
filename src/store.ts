import { readFile } from 'node:fs/promises';
import { Pool, type PoolClient } from 'pg';
import type { Answer, Chat } from './chat.js';
import type { Run } from './domain.js';

export interface Job { id: string; run_id: string; generation: number; attempts: number }
export interface Notice {
  message?: string;
  move?: { from: number; to: number; movedAt?: string | null; stage: Run['stage'] };
}
export interface Outbox { id: string; run_id: string; event_key: string; payload: Notice; attempts: number }

/** The run changed since it was read. The caller re-reads it and repeats the step. */
export class Conflict extends Error {}

export class Store {
  readonly pool: Pool;
  private leader?: PoolClient;

  constructor(database: string) {
    this.pool = new Pool({ connectionString: database, max: 8, connectionTimeoutMillis: 5000 });
    this.pool.on('error', () => console.error(JSON.stringify({ event: 'database_idle_error' })));
  }

  async open() {
    const client = await this.pool.connect();
    try {
      const result = await client.query('SELECT pg_try_advisory_lock(20260101, 1) AS ok');
      if (!result.rows[0]?.ok) throw new Error('Another supervisor is already running');
      for (const file of ['001.sql', '002.sql']) await client.query(await readFile('migrations/' + file, 'utf8'));
      client.on('error', () => {
        // Never retain worker permissions after losing the singleton lock connection.
        process.kill(process.pid, 'SIGTERM');
      });
      this.leader = client;
    } catch (error) {
      client.release(true);
      throw error;
    }
  }

  async close() {
    this.leader?.release(true);
    await this.pool.end();
  }

  async tx<T>(fn: (client: PoolClient) => Promise<T>) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const value = await fn(client);
      await client.query('COMMIT');
      return value;
    } catch (error) {
      await client.query('ROLLBACK');
      throw error;
    } finally {
      client.release();
    }
  }

  async installedAt(): Promise<Date> {
    return (await this.pool.query('SELECT installed_at FROM agent_installation')).rows[0]?.installed_at;
  }

  async chatSince(): Promise<Date> {
    return (await this.pool.query('SELECT chat_since FROM agent_installation')).rows[0]?.chat_since;
  }

  async active(): Promise<Run[]> {
    return (await this.pool.query("SELECT state FROM agent_runs WHERE state->>'stage' NOT IN ('closed','cancelled')"))
      .rows.map((row) => row.state);
  }

  async latest(card: number): Promise<Run | undefined> {
    return (await this.pool.query('SELECT state FROM agent_runs WHERE card_id=$1 ORDER BY updated_at DESC LIMIT 1', [card]))
      .rows[0]?.state;
  }

  async get(id: string, client: PoolClient | Pool = this.pool): Promise<Run | undefined> {
    return (await client.query('SELECT state FROM agent_runs WHERE id=$1', [id])).rows[0]?.state;
  }

  async command(client: PoolClient, id: number, card: number) {
    const result = await client.query('INSERT INTO agent_commands (comment_id, card_id) VALUES ($1,$2) ON CONFLICT DO NOTHING', [id, card]);
    return result.rowCount === 1;
  }

  async insert(client: PoolClient, run: Run) {
    const result = await client.query('INSERT INTO agent_runs (id,card_id,state) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING', [run.id, run.cardId, run]);
    if (result.rowCount === 1) await client.query('INSERT INTO agent_events (run_id, stage) VALUES ($1,$2)', [run.id, run.stage]);
    return result.rowCount === 1;
  }

  async write(client: PoolClient, previous: Run, current: Run) {
    const value = { ...current, version: previous.version + 1 };
    const result = await client.query(
      "UPDATE agent_runs SET state=$2, updated_at=now() WHERE id=$1 AND (state->>'version')::integer=$3",
      [previous.id, value, previous.version]);
    if (result.rowCount !== 1) throw new Conflict('Concurrent card update; re-read current state');
    if (previous.stage !== value.stage) {
      await client.query('INSERT INTO agent_events (run_id, stage) VALUES ($1,$2)', [value.id, value.stage]);
    }
    return value;
  }

  async enqueue(client: PoolClient, run: Run, key: string) {
    await client.query('INSERT INTO agent_jobs (run_id,job_key) VALUES ($1,$2) ON CONFLICT DO NOTHING', [run.id, run.id + ':' + key]);
  }

  async claim(): Promise<Job | undefined> {
    const { rows } = await this.pool.query(`
      WITH candidate AS (
        SELECT id FROM agent_jobs WHERE status='pending' AND available_at <= now()
        ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1
      )
      UPDATE agent_jobs j
      SET status='running', attempts=attempts+1, generation=generation+1, lease_until=now()+interval '90 seconds'
      FROM candidate c WHERE j.id=c.id RETURNING j.id,j.run_id,j.generation,j.attempts`);
    return rows[0];
  }

  async fence(job: Job, client: PoolClient | Pool = this.pool) {
    const result = await client.query(
      "UPDATE agent_jobs SET lease_until=now()+interval '90 seconds' WHERE id=$1 AND generation=$2 AND status='running' AND lease_until>now()",
      [job.id, job.generation]);
    if (result.rowCount !== 1) throw new Error('Worker lease lost');
  }

  async finish(job: Job, retryMs?: number) {
    await this.pool.query(
      "UPDATE agent_jobs SET status=$3, available_at=now()+$4*interval '1 millisecond', lease_until=NULL WHERE id=$1 AND generation=$2 AND status='running'",
      [job.id, job.generation, retryMs === undefined ? 'done' : 'pending', retryMs ?? 0]);
  }

  /** A reissued or dropped job must not change the run any more. */
  async owns(job: Job) {
    return (await this.pool.query("SELECT 1 FROM agent_jobs WHERE id=$1 AND generation=$2 AND status='running'", [job.id, job.generation])).rowCount === 1;
  }

  async recover() {
    await this.pool.query("UPDATE agent_chats SET status='pending' WHERE status='running'");
    await this.pool.query("UPDATE agent_jobs SET status='pending', lease_until=NULL WHERE status='running'");
  }

  async invalidate(client: PoolClient, runId: string) {
    await client.query("UPDATE agent_jobs SET status='done',generation=generation+1,lease_until=NULL WHERE run_id=$1 AND status<>'done'", [runId]);
  }

  async notify(client: PoolClient, run: Run, name: string, notice: Notice) {
    await client.query('INSERT INTO agent_outbox (run_id,event_key,payload) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING',
      [run.id, run.id.slice(0, 8) + '-' + name, notice]);
  }

  async hasPendingMove(runId: string, stage?: Run['stage']) {
    const result = await this.pool.query(
      "SELECT 1 FROM agent_outbox WHERE run_id=$1 AND NOT done AND payload ? 'move' AND ($2::text IS NULL OR payload->'move'->>'stage'=$2) LIMIT 1", [runId, stage ?? null]);
    return result.rowCount === 1;
  }

  async notices(): Promise<Outbox[]> {
    const { rows } = await this.pool.query(`
      SELECT a.* FROM agent_outbox a WHERE NOT a.done AND a.available_at<=now()
      AND NOT EXISTS (SELECT 1 FROM agent_outbox b WHERE b.run_id=a.run_id AND b.id<a.id AND NOT b.done)
      ORDER BY a.id LIMIT 20`);
    return rows;
  }

  async finishNotice(item: Outbox, retryMs?: number) {
    await this.pool.query("UPDATE agent_outbox SET done=$2, attempts=attempts+1, available_at=now()+$3*interval '1 millisecond' WHERE id=$1",
      [item.id, retryMs === undefined, retryMs ?? 0]);
  }

  /** A stored answer without a Claude call is used for short service replies. */
  async ask(client: PoolClient, chat: { id: string; card: number; comment: number; author: number; body: string }, reply?: string) {
    await client.query(`INSERT INTO agent_chats (id,card_id,comment_id,author_id,body,status,result)
      VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`,
    [chat.id, chat.card, chat.comment, chat.author, chat.body, reply ? 'ready' : 'pending',
      reply ? { reply, code: '', actions: [], files: [], usd: 0 } satisfies Answer : null]);
  }

  /** Questions of one card are answered in order. */
  async claimChat(): Promise<Chat | undefined> {
    const { rows } = await this.pool.query(`UPDATE agent_chats SET status='running', attempts=attempts+1 WHERE id=(
      SELECT id FROM agent_chats a WHERE status='pending' AND available_at<=now()
      AND NOT EXISTS (SELECT 1 FROM agent_chats b WHERE b.card_id=a.card_id AND b.comment_id<a.comment_id AND b.status<>'done')
      ORDER BY comment_id LIMIT 1) RETURNING *`);
    return rows[0];
  }

  async chat(id: string): Promise<Chat | undefined> {
    return (await this.pool.query('SELECT * FROM agent_chats WHERE id=$1', [id])).rows[0];
  }

  /** True while a comment on the card waits for its answer. */
  async talking(card: number): Promise<boolean> {
    return (await this.pool.query("SELECT 1 FROM agent_chats WHERE card_id=$1 AND status<>'done' LIMIT 1", [card])).rowCount === 1;
  }

  /** The remaining subscription limits as of the last answer. */
  async lastLimits(): Promise<Run['limits']> {
    return (await this.pool.query(`SELECT result->'limits' AS limits FROM agent_chats
      WHERE jsonb_array_length(COALESCE(result->'limits','[]'))>0 ORDER BY comment_id DESC LIMIT 1`)).rows[0]?.limits;
  }

  async readyChats(): Promise<Chat[]> {
    return (await this.pool.query("SELECT * FROM agent_chats WHERE status='ready' AND available_at<=now() ORDER BY comment_id")).rows;
  }

  async saveChat(id: string, fields: Partial<Pick<Chat, 'result' | 'applied' | 'attempts' | 'waited'>> & { notes?: string[]; status?: string; retryMs?: number }) {
    await this.pool.query(`UPDATE agent_chats SET status=COALESCE($2,status), result=COALESCE($3,result), applied=COALESCE($4,applied),
      notes=COALESCE($5,notes), attempts=COALESCE($6,attempts), waited=COALESCE($7,waited), available_at=now()+$8*interval '1 millisecond' WHERE id=$1`,
    [id, fields.status ?? null, fields.result ? JSON.stringify(fields.result) : null, fields.applied ?? null,
      fields.notes ? JSON.stringify(fields.notes) : null, fields.attempts ?? null, fields.waited ?? null, fields.retryMs ?? 0]);
  }

}