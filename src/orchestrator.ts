import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import type { PoolClient } from 'pg';
import { ApiError, GitLab, Kaiten, matchingMr, type CiJob, type GitProject, type MergeRequest } from './api.js';
import { confirmed, type Action, type Answer, type Chat } from './chat.js';
import { board, columns, type Config } from './config.js';
import {
  limitsText,
  afterPublish, allowedAt, allowedStart, assigned, awaitedColumn, byAgent, command, commentAllowed, commentParts, logExcerpt, mine, nextRound, onBoard, redact, returned,
  revision, terminal, transition, workColumn,
  type Card, type Command, type Comment, type Kind, type Run, type Stage,
} from './domain.js';
import { ciFile, ClaudeError, ExecutionError, Runtime } from './runtime.js';
import { Conflict, Store, type Job, type Notice } from './store.js';

const claudeRetryMs = 5 * 60000;
const stop = new Set<Stage>(['paused', 'blocked', 'cancelled', 'done', 'closed']);
const mergePending = new Set(['checking', 'unchecked', 'preparing', 'approvals_syncing', 'ci_still_running']);
const shaPattern = /^[a-f0-9]{40,64}$/;
const stopped = (run: Run) => stop.has(run.stage);
const transient = (error: unknown) => error instanceof ApiError && (error.status === 429 || error.status >= 500);
const backoff = (attempt: number, error: unknown) =>
  Math.max(1000 * Math.min(2 ** attempt, 300) + Math.floor(Math.random() * 500),
    error instanceof ApiError ? error.retryMs ?? 0 : 0);
const message = (error: unknown) => redact(error instanceof Error ? error.message : 'Неизвестная ошибка');

const columnNames: Record<keyof typeof columns, string> = {
  ready: 'Согласовано', work: 'В работе', review: 'Ревью', test: 'Тестирование', deploy: 'Деплой', done: 'Готово',
};

function log(event: string, extras: object = {}) {
  console.log(JSON.stringify({ time: new Date().toISOString(), event, ...extras }));
}

export class Orchestrator {
  readonly store: Store;
  readonly kaiten: Kaiten;
  readonly gitlab: GitLab;
  readonly runtime: Runtime;
  private project!: GitProject;
  private installedAt!: Date;
  private chatSince!: Date;
  private running = false;
  private ready = false;
  private worker?: { runId: string; abort: AbortController; promise: Promise<void> };
  private talk?: { id: string; since: number; abort: AbortController; promise: Promise<void> };
  /** Comments already handed over, and the last comment time of the cards without a run. */
  private readonly handled = new Set<number>();
  private readonly seen = new Map<number, string>();
  private titles: Array<{ id: number; title: string }> = [];
  private loop?: Promise<void>;
  private wake?: () => void;
  private nextPoll = 0;
  private lastPrune = 0;
  private limits?: Run['limits'];

  constructor(readonly config: Config, overrides: Partial<Pick<Orchestrator, 'store' | 'kaiten' | 'gitlab' | 'runtime'>> = {}) {
    this.store = overrides.store ?? new Store(config.databaseUrl);
    this.kaiten = overrides.kaiten ?? new Kaiten(config);
    this.gitlab = overrides.gitlab ?? new GitLab(config);
    this.runtime = overrides.runtime ?? new Runtime(config);
  }

  async start() {
    await this.store.open();
    try {
      this.installedAt = await this.store.installedAt();
      this.chatSince = await this.store.chatSince();
      this.limits = await this.store.lastLimits();
      await this.runtime.assertAvailable();
      await this.runtime.recover();
      await this.store.recover();
      await this.kaiten.assertAccess();
      this.project = await this.gitlab.projectInfo();
      this.running = true;
      this.ready = true;
      this.loop = this.runLoop();
    } catch (error) {
      await this.store.close();
      throw error;
    }
  }

  async close() {
    this.ready = false;
    this.running = false;
    this.worker?.abort.abort(new Error('Service stopping'));
    this.talk?.abort.abort(new Error('Service stopping'));
    this.wake?.();
    await this.loop;
    await this.worker?.promise;
    await this.talk?.promise;
    await this.store.close();
  }

  async isReady() {
    if (!this.ready) return false;
    try {
      await Promise.all([this.store.pool.query('SELECT 1'), this.runtime.probe()]);
      return true;
    } catch {
      return false;
    }
  }

  private async runLoop() {
    while (this.running) {
      try {
        if (Date.now() >= this.nextPoll) {
          this.nextPoll = Date.now() + this.config.pollMs;
          await this.scan();
        }
        void this.runtime.keepLogin().catch((error) => log('login_failed', { error: message(error) }));
        await this.drainOutbox();
        if (!this.worker && this.running) {
          const job = await this.store.claim();
          if (job) {
            const abort = new AbortController();
            const promise = this.processJob(job, abort)
              .catch((error) => log('job_failed', { jobId: job.id, error: message(error) }))
              .finally(() => { this.worker = undefined; this.wake?.(); });
            this.worker = { runId: job.run_id, abort, promise };
          }
        }
        await this.converse();
        if (Date.now() - this.lastPrune > 3600000) {
          await this.prune();
          this.lastPrune = Date.now();
        }
      } catch (error) {
        this.nextPoll = Math.max(this.nextPoll, Date.now() + backoff(4, error));
        log('poll_failed', { error: message(error) });
      }
      await Promise.race([delay(1200), new Promise<void>((resolve) => { this.wake = resolve; })]);
      this.wake = undefined;
    }
  }

  private async prune() {
    const result = await this.store.pool.query(
      "SELECT state FROM agent_runs WHERE state->>'stage' IN ('closed','cancelled') AND updated_at < now()-interval '7 days' AND state->>'pruned' IS NULL");
    for (const row of result.rows) {
      await this.runtime.cleanup(row.state);
      await this.store.pool.query("UPDATE agent_runs SET state=state||'{\"pruned\":true}'::jsonb WHERE id=$1", [row.state.id]);
    }
  }

  private async scan() {
    const cards = await this.kaiten.list();
    const known = new Map((await this.store.active()).map((run) => [run.cardId, run]));
    for (const brief of cards) {
      const active = known.get(brief.id);
      known.delete(brief.id);
      const news = brief.comment_last_added_at ?? '';
      if (!active && brief.column_id !== columns.ready && brief.column_id !== columns.work &&
          (!news || this.seen.get(brief.id) === news || Date.parse(news) < this.chatSince.getTime())) continue;
      try {
        const card = await this.kaiten.card(brief.id);
        let run = active;
        if (run && !stopped(run) && !assigned(card, this.config.actorId)) {
          run = await this.halt(run, 'paused', 'Карточку заблокировали, сняли с меня или убрали с доски.', card);
        }
        if (!mine(card, this.config.actorId)) continue;
        const checklist = await this.kaiten.checklist(card);
        const back = Boolean(run && returned(run, card));
        if (run && !back && !stopped(run) && run.revision !== revision(card, checklist)) {
          run = await this.halt(run, 'paused', 'Требования в карточке изменились. Проверьте их и напишите, что можно продолжать.', card);
        }
        const comments = await this.kaiten.comments(card.id);
        for (const feedback of comments
          .filter((item) => !this.handled.has(item.id) && commentAllowed(item, this.config, run?.cursor ?? 0) &&
            Date.parse(item.created) >= (active ? this.installedAt : this.chatSince).getTime())
          .sort((a, b) => a.id - b.id)) {
          run = await this.control(card, checklist, feedback, run);
        }
        this.seen.set(card.id, news);
        if (run && returned(run, card) && !await this.store.hasPendingMove(run.id)) run = await this.rework(run, card, checklist);
        if (run && !stopped(run) && this.worker?.runId !== run.id) await this.advance(run, card);
      } catch (error) {
        if (transient(error)) throw error;
        log('card_reconcile_failed', { cardId: brief.id, error: message(error) });
      }
    }
    for (const run of known.values()) {
      const card = await this.kaiten.card(run.cardId).catch((error) => {
        if (error instanceof ApiError && [403, 404].includes(error.status)) return undefined;
        throw error;
      });
      if (card?.condition === 2) await this.archive(run);
      else if (!stopped(run)) await this.halt(run, 'paused', 'Карточка покинула доску.');
    }
  }

  private async archive(run: Run) {
    await this.store.tx(async (db) => {
      const latest = await this.store.get(run.id, db);
      if (!latest || terminal(latest.stage)) return;
      await this.store.invalidate(db, run.id);
      await this.store.write(db, latest, { ...latest, stage: 'closed' });
    });
    this.interrupt(run.id);
    log('card_closed', { cardId: run.cardId, runId: run.id });
  }

  private async rework(run: Run, card: Card, checklist: string) {
    const fresh = (await this.gitlab.mr(run.mr!.iid)).state !== 'opened';
    return this.store.tx(async (db) => {
      await this.store.invalidate(db, run.id);
      const updated = await this.store.write(db, run, nextRound({
        ...run, revision: revision(card, checklist), context: this.context(card, checklist),
      }, fresh));
      await this.store.notify(db, updated, 'rework-' + updated.version, { message:
        'Карточку вернули на доработку. Начинаю круг ' + updated.round + (fresh ? ' в новой ветке от свежего ' + this.config.target + '.' : ' в том же MR.') });
      return updated;
    });
  }

  /** Known commands run at once. Any other text goes to Claude, which answers and picks the actions. */
  private async control(card: Card, checklist: string, feedback: Comment, current?: Run): Promise<Run | undefined> {
    const cmd = command(feedback.text);
    const text = feedback.text.trim();
    const say = (db: PoolClient, reply?: string) => this.store.ask(db, {
      id: randomUUID(), card: card.id, comment: feedback.id, author: feedback.author_id, body: redact(text, 20000),
    }, reply);
    let result = current;
    if (!cmd) {
      if (text && Date.parse(feedback.created) >= this.chatSince.getTime()) {
        await this.store.tx(async (db) => { if (await this.store.command(db, feedback.id, card.id)) await say(db); });
      }
    } else {
      const applied = await this.store.tx(async (db) => {
        if (!await this.store.command(db, feedback.id, card.id)) return undefined;
        const outcome = await this.apply(db, cmd, card, checklist, { id: feedback.id, author: feedback.author_id }, current);
        if (outcome.run) await this.store.notify(db, outcome.run, 'comment-' + feedback.id, { message: outcome.report });
        else await say(db, outcome.report);
        return outcome;
      });
      if (applied) result = applied.run;
      if (applied?.run && cmd.name !== 'status') await this.align(card, applied.run, cmd);
      if (applied?.run && (cmd.name === 'pause' || cmd.name === 'cancel')) this.interrupt(applied.run.id);
    }
    this.handled.add(feedback.id);
    return result;
  }

  /** Changes the run for a command, whether it was typed or understood from a comment. */
  private async apply(db: PoolClient, cmd: Command, card: Card, checklist: string, source: { id: number; author: number }, current?: Run):
    Promise<{ run?: Run; report: string }> {
    const cursor = Math.max(current?.cursor ?? 0, source.id);
    if (!current || terminal(current.stage)) {
      if (cmd.name !== 'start') return { report: 'Разработка по этой карточке не запущена. Напишите, что можно начинать, и я начну.' };
      if (!allowedStart(card, cmd.mode, this.config, source.author)) {
        return { report: 'Не могу начать: карточка должна стоять в «' + this.title(columns.ready) + '», быть назначена на меня и не быть заблокирована.' };
      }
      const id = randomUUID();
      const run: Run = {
        id, cardId: card.id, mode: cmd.mode, stage: 'queued', version: 0,
        revision: revision(card, checklist), context: this.context(card, checklist),
        authorizedBy: source.author, cursor, branch: 'ai/kaiten-' + card.id + '-' + id.slice(0, 8),
        kind: 'initial', counts: { executions: 0, ci: 0, review: 0, usd: 0 },
      };
      if (!await this.store.insert(db, run)) return { report: 'Задача уже запущена.' };
      return { run, report: 'Задача принята. Режим ' + run.mode + '.' + this.hint(run, card) };
    }
    let next: Run = { ...current, cursor };
    let report = '';
    switch (cmd.name) {
      case 'status':
        report = 'Режим ' + current.mode + ', этап ' + current.stage + ', запусков ' + current.counts.executions +
          (current.mr ? '\nMR: ' + current.mr.url : '') + (current.error ? '\n' + current.error : '') +
          limitsText(current.limits, this.config.timeZone);
        break;
      case 'pause':
      case 'cancel': {
        next = this.haltState(next, cmd.name === 'pause' ? 'paused' : 'cancelled', 'Команда пользователя.');
        await this.store.invalidate(db, next.id);
        report = cmd.name === 'pause' ? 'Работа приостановлена.' : 'Запуск отменён.';
        break;
      }
      case 'resume':
      case 'retry':
        if ((current.stage === 'paused' || current.stage === 'blocked') && current.resumeStage) {
          next = {
            ...transition(next, current.resumeStage), revision: revision(card, checklist),
            context: this.context(card, checklist), error: undefined, resumeStage: undefined,
          };
          if (current.revision !== next.revision) {
            if (next.pendingSha || next.stage === 'deploy' || next.stage === 'done') {
              next = { ...current, cursor };
              report = 'Требования изменились после фиксации SHA. Верните карточку в «В работе» после завершения этапа или отмените запуск.';
              break;
            }
            next.execution = undefined;
            next.agentResult = undefined;
            if (['review', 'test', 'merge'].includes(next.stage)) {
              if (next.counts.review >= this.config.maxReviewFixes) {
                next = { ...current, cursor };
                report = 'Требования изменились после исчерпания лимита исправлений. Нужен новый запуск.';
                break;
              }
              next = this.followup(next, 'review_fix', 'Требования карточки обновились. Проверь новую редакцию.');
            }
          }
          report = 'Работа возобновлена.';
        } else report = 'Разработка не остановлена, этап ' + current.stage + '.';
        break;
      case 'fix':
        if (!current.mr || !['review', 'test', 'merge', 'done'].includes(current.stage)) {
          report = 'Исправление доступно после открытия MR и вне деплоя.';
        } else if ((await this.gitlab.mr(current.mr.iid)).state !== 'opened') {
          next = nextRound({ ...next, revision: revision(card, checklist), context: this.context(card, checklist) }, true, cmd.text);
          report = 'Замечание принято, начинаю круг ' + next.round + ' в новой ветке.';
        } else if (current.counts.review >= this.config.maxReviewFixes) {
          next = this.haltState(next, 'blocked', 'Лимит исправлений по ревью исчерпан.');
          report = next.error ?? '';
        } else {
          next = this.followup(next, 'review_fix', cmd.text);
          report = 'Замечание принято, продолжу в той же сессии.';
        }
        break;
      case 'start':
        if (cmd.mode === 'auto' && current.stage !== 'done' && current.deployFiles?.length) {
          report = 'Режим остаётся hitl: в ветке изменены файлы деплоя (' + current.deployFiles.join(', ') + '), их выкладку подтверждаете вы.';
        } else if (current.stage !== 'done' && cmd.mode !== current.mode) {
          next.mode = cmd.mode;
          report = 'Режим изменён на ' + cmd.mode + '.';
        } else report = current.stage === 'done'
          ? 'Задача выполнена. Для доработки напишите, что исправить, или верните карточку в «В работе».'
          : 'Задача уже запущена: режим ' + current.mode + ', этап ' + current.stage + '.';
        break;
    }
    const updated = cmd.name === 'status' || (cmd.name === 'start' && next.mode === current.mode) ? current : await this.store.write(db, current, next);
    return { run: updated, report: report + (updated === current ? '' : this.hint(updated, card)) };
  }

  /** Tells a HITL user which column the run is waiting for. */
  private hint(run: Run, card: Card) {
    const column = awaitedColumn(run, card);
    return column ? '\nЖду карточку в «' + this.title(column) + '». Перенесите её или напишите мне, что можно продолжать.' : '';
  }

  private title(id: number) {
    const name = (Object.keys(columns) as Array<keyof typeof columns>).find((key) => columns[key] === id);
    return this.titles.find((item) => item.id === id)?.title ?? (name ? columnNames[name] : String(id));
  }

  /** Runs one Claude answer beside development and applies finished answers in the main loop, so scans never race with them. */
  private async converse() {
    for (const chat of await this.store.readyChats()) {
      try {
        await this.deliver(chat);
      } catch (error) {
        log('chat_retry', { cardId: Number(chat.card_id), attempt: chat.attempts + 1, error: message(error) });
        if (chat.attempts >= 6) await this.finishChat(chat);
        else await this.store.saveChat(chat.id, { attempts: chat.attempts + 1, retryMs: backoff(chat.attempts + 1, error) });
      }
    }
    if (this.talk) {
      if (Date.now() - this.talk.since < 90000) return;
      const { id } = this.talk;
      this.talk.since = Infinity;
      const chat = await this.store.chat(id);
      if (chat?.status === 'running' && !chat.waited) {
        await this.reply(chat, 'wait', 'Принял, работаю над ответом.');
        await this.store.saveChat(id, { waited: true });
      }
      return;
    }
    if (!this.running) return;
    const chat = await this.store.claimChat();
    if (!chat) return;
    const abort = new AbortController();
    const promise = this.think(chat, AbortSignal.any([abort.signal, AbortSignal.timeout(20 * 60000)]))
      .catch((error) => log('chat_failed', { cardId: Number(chat.card_id), error: message(error) }))
      .finally(() => { this.talk = undefined; this.wake?.(); });
    this.talk = { id: chat.id, since: Date.now(), abort, promise };
  }

  private async think(chat: Chat, signal: AbortSignal) {
    try {
      const card = await this.kaiten.card(Number(chat.card_id));
      if (!mine(card, this.config.actorId)) {
        await this.finishChat(chat);
        return;
      }
      const [comments, checklist, layout, latest] = await Promise.all([
        this.kaiten.comments(card.id), this.kaiten.checklist(card), this.kaiten.layout(), this.store.latest(card.id)]);
      this.titles = layout.columns;
      const run = latest && !terminal(latest.stage) ? latest : undefined;
      const question = {
        now: new Intl.DateTimeFormat('ru', { timeZone: this.config.timeZone, dateStyle: 'full', timeStyle: 'short' }).format(new Date()),
        comment: chat.body,
        card: {
          id: card.id, title: card.title, description: card.description ?? '', checklist, column: this.title(card.column_id),
          lane: layout.lanes.find((item) => item.id === card.lane_id)?.title, due_date: card.due_date, asap: card.asap, size: card.size_text,
          tags: card.tags?.map((item) => item.name), blocked: card.blocked,
        },
        board: {
          columns: layout.columns.map((item) => item.title), lanes: layout.lanes.map((item) => item.title),
          stages: Object.fromEntries(Object.entries(columns).map(([name, id]) => [name, this.title(id)])),
        },
        run: run && {
          mode: run.mode, stage: run.stage, stoppedAt: run.resumeStage, reason: run.error, branch: run.branch, mr: run.mr?.url, round: run.round,
          release: run.mergeSha, summary: run.agentResult?.summary, waitsForColumn: awaitedColumn(run, card) && this.title(awaitedColumn(run, card)!),
        },
        claudeLimits: limitsText(this.limits ?? run?.limits, this.config.timeZone).trim(),
        ci: await this.ciState(run),
        history: this.history(comments.filter((item) => item.id !== Number(chat.comment_id))),
      };
      const branch = run?.mr && run.head && run.stage !== 'deploy' && run.stage !== 'done' ? run.branch : this.config.target;
      const result = await this.runtime.answer(chat.id, question, { clone: this.project.http_url_to_repo, branch },
        (card.files ?? []).filter((file) => !file.deleted && [1, 8, 11].includes(file.type))
          .map((file) => ({ name: file.name, load: (maxBytes: number) => this.kaiten.download(card, file, maxBytes) })), signal);
      if (result.limits?.length) this.limits = result.limits;
      await this.store.saveChat(chat.id, { status: 'ready', attempts: 0, result });
      log('chat_ready', { cardId: card.id, chatId: chat.id, actions: result.actions.map((item) => item.type), files: result.files.length });
    } catch (error) {
      if (!this.running) return; // Startup recovery returns the question to the queue.
      log('chat_error', { cardId: Number(chat.card_id), attempt: chat.attempts, error: message(error) });
      if (error instanceof ClaudeError && error.temporary) {
        await this.store.saveChat(chat.id, { status: 'pending', attempts: 0, retryMs: claudeRetryMs });
        await this.reply(chat, 'delay', 'Пока не могу ответить: ' + message(error) + '. Просьбу помню и повторю сам, писать ещё раз не нужно.');
        return;
      }
      if (chat.attempts < 3) {
        await this.store.saveChat(chat.id, { status: 'pending', retryMs: 20000 * chat.attempts });
        return;
      }
      await this.store.saveChat(chat.id, { status: 'ready', attempts: 0,
        result: { reply: 'Не смог ответить: ' + message(error) + '.', code: '', actions: [], files: [], usd: 0 } });
    }
  }

  private history(comments: Comment[]) {
    let left = 60000;
    const output = [];
    for (const item of comments.filter((entry) => !entry.deleted && typeof entry.text === 'string').sort((a, b) => b.id - a.id).slice(0, 40)) {
      const text = redact(item.text, 6000);
      left -= text.length;
      if (left < 0) break;
      output.unshift({ from: byAgent(item.text) ? 'агент' : this.config.authorized.has(item.author_id) ? 'пользователь' : 'другой участник', at: item.created, text });
    }
    return output;
  }

  private async ciState(run?: Run) {
    if (!run?.mr || !run.head) return undefined;
    const pipeline = await (run.mergeSha ? this.gitlab.releasePipeline(run.mergeSha) : this.gitlab.mrPipeline(run.mr.iid, run.head));
    if (!pipeline) return undefined;
    const jobs = await this.gitlab.jobs(pipeline.id);
    const failed = jobs.filter((item) => item.status === 'failed');
    return { id: pipeline.id, status: pipeline.status, jobs: jobs.map((item) => item.name + ': ' + item.status), logs: failed.length ? redact(await this.failedLogs(failed), 14000) : undefined };
  }

  private async failedLogs(jobs: CiJob[]) {
    return (await Promise.all(jobs.slice(0, 3).map(async (item) =>
      item.name + ':\n' + logExcerpt(await this.gitlab.trace(item.id), 4000)))).join('\n');
  }

  /** Runs the chosen actions, posts the reply with their real results and attaches files to that comment. */
  private async deliver(chat: Chat) {
    const answer = chat.result!;
    const notes = [...chat.notes];
    const step = async (index: number, run: () => Promise<string | undefined>) => {
      if (index < chat.applied) return;
      try {
        const note = await run();
        if (note) notes.push(note);
      } catch (error) {
        if ((transient(error) || error instanceof Conflict) && chat.attempts < 5) throw error;
        notes.push('✗ Не получилось: ' + message(error));
      }
      chat.applied = index + 1;
      await this.store.saveChat(chat.id, { applied: chat.applied, notes });
    };
    const count = answer.actions.length;
    for (const [index, action] of answer.actions.entries()) await step(index, () => this.act(chat, action));
    const text = [redact(answer.reply, 8000), notes.slice(0, count).join('\n')].filter((part) => part.trim()).join('\n\n');
    const comment = await this.reply(chat, 'reply', text || (answer.files.length ? 'Файлы во вложении.' : 'Готово.'));
    for (const [index, name] of answer.files.entries()) {
      await step(count + index, async () => {
        if (!comment) return undefined;
        await this.kaiten.attach(await this.kaiten.card(Number(chat.card_id)), comment, name, await this.runtime.product(chat.id, name));
        return undefined;
      });
    }
    const failed = notes.slice(count);
    if (failed.length) await this.reply(chat, 'files', 'Не все файлы удалось приложить.\n' + failed.join('\n'));
    await this.finishChat(chat);
  }

  /** Posts a reply once, in several comments if it is long, and returns the last one. */
  private async reply(chat: Chat, kind: string, text: string): Promise<Comment | undefined> {
    const card = await this.kaiten.card(Number(chat.card_id));
    if (card.board_id !== board.id) return undefined;
    const comments = await this.kaiten.comments(card.id);
    const parts = commentParts(text);
    let last: Comment | undefined;
    for (const [index, part] of parts.entries()) {
      const marker = '[ai:' + chat.id.slice(0, 8) + '-' + kind + (index ? '-' + (index + 1) : '') + ']';
      last = comments.find((item) => item.author_id === this.config.actorId && !item.deleted && item.text.includes(marker)) ??
        await this.kaiten.post(card.id, part + '\n\n' + marker);
    }
    return last;
  }

  private async finishChat(chat: Chat) {
    await this.store.saveChat(chat.id, { status: 'done' });
    await this.runtime.forget(chat.id);
  }

  private async act(chat: Chat, action: Action): Promise<string> {
    const card = await this.kaiten.card(Number(chat.card_id));
    if (!mine(card, this.config.actorId)) return '✗ Карточка больше не назначена на меня или ушла с доски.';
    const value = action.value.trim();
    const same = (a: string) => (item: { title: string }) => item.title.trim().toLowerCase() === a.toLowerCase();
    const layout = action.type === 'move' || action.type === 'lane' ? await this.kaiten.layout() : undefined;
    const column = action.type === 'move' ? layout!.columns.find(same(value)) : undefined;
    if (!confirmed({ ...action, value }, chat.body, column?.id)) {
      const what = { move: 'слить и выложить изменения', start: 'запустить режим auto с выкладкой', archive: 'отправить карточку в архив', cancel: 'отменить задачу' }[action.type as string];
      return '✗ Не стал сам решать: ' + what + '. Напишите об этом прямо, например «' +
        ({ move: 'выкатывай', start: 'запускай в режиме авто', archive: 'в архив', cancel: 'отмени задачу' }[action.type as string]) + '».';
    }
    switch (action.type) {
      case 'move': {
        if (!column) return '✗ На доске нет колонки «' + redact(value, 60) + '».';
        await this.relocate(card, column.id);
        return '✓ Карточка в колонке «' + column.title + '».';
      }
      case 'start': return this.launch(chat, card, value === 'auto' ? 'auto' : 'hitl');
      case 'pause': case 'resume': case 'cancel': return this.order(chat, card, { name: action.type });
      case 'task': return this.handOver(chat, card);
      case 'title': case 'description': return this.rewrite(card, action.type, action.value);
      case 'size': await this.kaiten.update(card.id, { size_text: value || null }); return '✓ Размер: ' + (value || 'убран') + '.';
      case 'due_date': {
        if (value && (!/^\d{4}-\d\d-\d\d$/.test(value) || Number.isNaN(Date.parse(value)))) return '✗ Не понял дату «' + redact(value, 40) + '».';
        await this.kaiten.update(card.id, { due_date: value || null, due_date_time_present: false });
        return '✓ Срок: ' + (value ? value.split('-').reverse().join('.') : 'убран') + '.';
      }
      case 'asap': await this.kaiten.update(card.id, { asap: value === 'true' }); return value === 'true' ? '✓ Карточка отмечена срочной.' : '✓ Отметка срочности снята.';
      case 'lane': {
        const lane = layout!.lanes.find(same(value));
        if (!lane) return '✗ На доске нет дорожки «' + redact(value, 60) + '».';
        await this.kaiten.update(card.id, { lane_id: lane.id });
        return '✓ Дорожка: «' + lane.title + '».';
      }
      case 'tag_add': if (!value) return '✗ Метка без названия.'; await this.kaiten.addTag(card.id, value.slice(0, 100)); return '✓ Метка «' + redact(value, 100) + '» добавлена.';
      case 'tag_remove': return await this.kaiten.removeTag(card, value) ? '✓ Метка «' + redact(value, 100) + '» убрана.' : '✗ Метки «' + redact(value, 100) + '» на карточке нет.';
      case 'block': await this.kaiten.block(card.id, redact(value, 500) || 'По просьбе пользователя'); return '✓ Карточка заблокирована.';
      case 'unblock': await this.kaiten.update(card.id, { blocked: false }); return '✓ Блокировка снята.';
      case 'archive': await this.kaiten.update(card.id, { condition: 2 }); return '✓ Карточка в архиве, задача закрыта.';
    }
  }

  private async relocate(card: Card, column: number) {
    return card.column_id === column ? card : this.kaiten.move(card.id, card, column);
  }

  /** An auto run checks its column on every poll, so a resumed or switched run needs the card in the right place. */
  private async align(card: Card, run: Run, cmd: Command) {
    if (run.mode !== 'auto' || stopped(run) || !['start', 'resume', 'retry'].includes(cmd.name)) return;
    const column = run.stage === 'queued' ? (card.column_id === columns.ready ? columns.ready : columns.work) :
      run.stage === 'merge' ? columns.test : workColumn(run.stage);
    if (column) await this.relocate(card, column);
  }

  private async openRun(cardId: number) {
    const run = await this.store.latest(cardId);
    return run && !terminal(run.stage) ? run : undefined;
  }

  private async launch(chat: Chat, card: Card, mode: Run['mode']) {
    if (await this.openRun(card.id)) return this.order(chat, card, { name: 'start', mode });
    if (!assigned(card, this.config.actorId)) return '✗ Карточка заблокирована, снимите блокировку.';
    const column = mode === 'auto' ? columns.ready : columns.work;
    const moved = !allowedStart(card, mode, this.config, Number(chat.author_id));
    if (moved) await this.relocate(card, column);
    const report = await this.order(chat, await this.kaiten.card(card.id), { name: 'start', mode });
    return report + (moved ? ' Карточка в колонке «' + this.title(column) + '».' : '');
  }

  /** Applies a command on behalf of the comment author and moves a waiting HITL card to work. */
  private async order(chat: Chat, card: Card, cmd: Command) {
    const checklist = await this.kaiten.checklist(card);
    const before = await this.openRun(card.id);
    const { run, report } = await this.store.tx((db) =>
      this.apply(db, cmd, card, checklist, { id: Number(chat.comment_id), author: Number(chat.author_id) }, before));
    if (run && (cmd.name === 'pause' || cmd.name === 'cancel')) this.interrupt(run.id);
    if (run) await this.align(card, run, cmd);
    return this.toWork(card, run, report);
  }

  private async toWork(card: Card, run: Run | undefined, report: string) {
    if (run?.stage === 'queued' && awaitedColumn(run, card) === columns.work && assigned(card, this.config.actorId)) {
      await this.relocate(card, columns.work);
      return report.split('\nЖду карточку')[0] + ' Карточка в колонке «' + this.title(columns.work) + '», начинаю.';
    }
    return report;
  }

  /** Passes the original comment, not Claude's wording, to development at any stage. */
  private async handOver(chat: Chat, card: Card) {
    const run = await this.openRun(card.id);
    if (!run) return 'Разработка по карточке не запущена. Напишите «начинай», и я возьму задачу в работу.';
    const text = chat.body;
    if (['review', 'test', 'merge', 'done'].includes(run.stage)) return this.order(chat, card, { name: 'fix', text: text.slice(0, 5000) });
    const keep = async (next: Run, report: string) => this.toWork(card, await this.store.tx((db) => this.store.write(db, run, next)), report);
    const added = (previous?: string) => redact([previous, text].filter(Boolean).join('\n'), 5000);
    if (run.stage === 'clarification') return keep(this.followup(run, 'clarification', text), 'Ответ принят, продолжаю разработку.');
    if (run.stage === 'work' && !run.agentResult) {
      await this.supersede(run, added(run.feedback));
      return 'Передал в разработку, продолжаю с учётом комментария.';
    }
    if (afterPublish(run) || run.stage === 'work') {
      return keep({ ...run, remarks: added(run.remarks) }, 'Замечание записал. Учту его, когда карточка вернётся на доработку.');
    }
    return keep({ ...run, feedback: added(run.feedback) }, run.stage === 'queued' ? 'Учту это в разработке.' :
      'Записал для разработки. Сейчас она остановлена: напишите «продолжай», когда можно.');
  }

  /** Stops the current Claude turn and queues the same session again with a new note. */
  private async supersede(run: Run, feedback?: string) {
    const next = await this.store.tx(async (db) => {
      await this.store.invalidate(db, run.id);
      return this.store.write(db, run, { ...transition(run, 'queued'), execution: undefined, feedback });
    });
    this.interrupt(run.id);
    return next;
  }

  /** A requirement edited at the user's request must not look like a foreign change that pauses the run. */
  private async rewrite(card: Card, field: 'title' | 'description', value: string) {
    if (field === 'title' && !value.trim()) return '✗ Название не может быть пустым.';
    const known = await this.openRun(card.id);
    let run = known;
    if (run?.stage === 'work' && !run.agentResult) {
      run = await this.supersede(run, redact([run.feedback, 'Требования в карточке обновились, сверь с ними результат.'].filter(Boolean).join('\n'), 5000));
    }
    await this.kaiten.update(card.id, { [field]: value });
    if (run && ['queued', 'clarification'].includes(run.stage)) {
      const live = await this.kaiten.card(card.id);
      const checklist = await this.kaiten.checklist(live);
      await this.store.tx((db) => this.store.write(db, run, { ...run, revision: revision(live, checklist), context: this.context(live, checklist) }));
    }
    return field === 'title' ? '✓ Название изменено.' : '✓ Описание обновлено.';
  }

  private context(card: Card, checklist: string) {
    return JSON.stringify({ title: card.title, description: card.description ?? '', checklist }).slice(0, 36000);
  }

  private followup(current: Run, kind: Kind, text: string): Run {
    const counts = { ...current.counts };
    if (kind === 'ci_fix') counts.ci++;
    if (kind === 'review_fix') counts.review++;
    return {
      ...transition(current, 'queued'), kind, counts, feedback: redact(text, kind === 'ci_fix' ? 14000 : 5000),
      agentResult: undefined, pendingSha: undefined, pipeline: undefined, error: undefined,
    };
  }

  private haltState(run: Run, stage: 'paused' | 'blocked' | 'cancelled', reason: string): Run {
    const resumeStage = run.resumeStage ?? (run.stage === 'work' ? 'queued' : run.stage);
    return { ...transition(run, stage), error: reason, resumeStage };
  }

  private interrupt(runId?: string) {
    if (this.worker && this.worker.runId === runId) this.worker.abort.abort(new Error('Карточка остановлена'));
  }

  private async halt(run: Run, stage: 'paused' | 'blocked', why: string, card?: Card) {
    const updated = await this.store.tx(async (db) => {
      const latest = await this.store.get(run.id, db);
      if (!latest || stopped(latest)) return latest ?? run;
      await this.store.invalidate(db, run.id);
      const result = await this.store.write(db, latest, this.haltState(latest, stage, why));
      if (card && onBoard(card)) await this.store.notify(db, result, stage + '-' + result.version, { message: why });
      return result;
    });
    this.interrupt(run.id);
    log('card_stopped', { cardId: run.cardId, runId: run.id, stage, reason: why });
    return updated;
  }

  private notice(run: Run, card: Card, messageText: string): Notice {
    const target = run.mode === 'auto' ? workColumn(run.stage) : undefined;
    return {
      message: messageText + this.hint(run, card),
      move: target && card.column_id !== target
        ? { from: card.column_id, to: target, movedAt: card.last_moved_at, stage: run.stage } : undefined,
    };
  }

  private async save(run: Run, next: Run, job?: Job, card?: Card, text?: string, extra?: (db: PoolClient, updated: Run) => Promise<unknown>) {
    return this.store.tx(async (db) => {
      if (job) await this.store.fence(job, db);
      const updated = await this.store.write(db, run, next);
      if (card && text) await this.store.notify(db, updated, updated.stage + '-' + updated.version, this.notice(updated, card, text));
      if (extra) await extra(db, updated);
      log('checkpoint', { cardId: updated.cardId, runId: updated.id, stage: updated.stage });
      return updated;
    });
  }

  private async verify(run: Run, job: Job, signal: AbortSignal) {
    signal.throwIfAborted();
    await this.store.fence(job);
    const live = await this.store.get(run.id);
    if (!live || stopped(live) || live.stage !== run.stage) throw new Error('Устаревшее задание');
    const card = await this.kaiten.card(run.cardId);
    if (!assigned(card, this.config.actorId) || run.revision !== revision(card, await this.kaiten.checklist(card))) {
      await this.halt(live, 'paused', 'Карточка изменилась после начала работы. Напишите «продолжай», если всё верно.', card);
      throw new Error('Отозваны условия исполнения');
    }
    if (live.stage === 'work' && (live.mode === 'auto' ? card.column_id !== columns.work :
        !allowedAt({ ...live, stage: 'queued' }, card))) {
      await this.halt(live, 'paused', 'Карточку перенесли во время разработки. Напишите «продолжай», когда можно.', card);
      throw new Error('Этап разработки изменился');
    }
    return { card, live };
  }

  private async processJob(job: Job, abort: AbortController) {
    const signal = abort.signal;
    const heartbeat = setInterval(() => {
      void this.store.fence(job).catch((error) => abort.abort(error));
    }, 20000);
    try {
      await this.work(job, signal);
      await this.store.finish(job);
    } catch (error) {
      if (!this.running || !await this.store.owns(job)) return;
      const run = await this.store.get(job.run_id);
      if (!run || stopped(run)) await this.store.finish(job);
      else if (error instanceof ClaudeError && error.temporary) {
        await this.store.finish(job, claudeRetryMs);
        await this.store.tx((db) => this.store.notify(db, run, 'claude-' + error.kind + '-' + run.round,
          { message: 'Разработка ждёт: ' + message(error) + '. Продолжу сам, писать ничего не нужно.' }));
      } else if ((transient(error) || error instanceof Conflict) && job.attempts < 5) await this.store.finish(job, backoff(job.attempts, error));
      else {
        let card: Card | undefined;
        try { card = await this.kaiten.card(run.cardId); } catch { /* persist stop locally */ }
        await this.halt(run, 'blocked', message(error) + '\nКогда причина устранена, напишите «повтори».', card);
      }
    } finally {
      clearInterval(heartbeat);
    }
  }

  private async work(job: Job, signal: AbortSignal) {
    let run = await this.store.get(job.run_id);
    if (!run || (run.stage !== 'queued' && run.stage !== 'work')) return;
    let current = await this.verify(run, job, signal);
    if (run.stage === 'queued') {
      if (!allowedAt(run, current.card) || (run.mode === 'auto' && current.card.column_id !== columns.work)) return;
      run = await this.save(run, { ...transition(run, 'work'), workSince: current.card.column_changed_at ?? undefined }, job, current.card,
        'Начинаю этап разработки.');
    }
    if (!run.workspaceReady) {
      const base = await this.runtime.initialize(run, this.project.http_url_to_repo, signal);
      run = await this.save(run, { ...run, base, workspaceReady: true }, job);
    }
    const localChecks = this.config.checks.length > 0;
    if (localChecks && !run.initialChecks) {
      let initialChecks: 'passed' | 'failed' = 'passed';
      try { await this.runtime.checks(run, signal, true); } catch (error) {
        if (!(error instanceof ExecutionError) || signal.aborted) throw error;
        initialChecks = 'failed';
      }
      run = await this.save(run, { ...run, initialChecks }, job);
    }
    if (run.head && !run.pendingSha && run.head !== await this.runtime.remoteHead(run, this.project.http_url_to_repo, signal)) {
      await this.halt(run, 'paused', 'Удалённый SHA изменён вручную. Нужна сверка ветки.', current.card);
      return;
    }
    if (!run.agentResult) {
      current = await this.verify(run, job, signal);
      run = current.live;
      let result = run.execution ? await this.runtime.savedResult(run, run.execution.number) : undefined;
      if (!result) {
        const number = run.counts.executions + 1;
        run = await this.save(run, {
          ...run, execution: { number }, counts: { ...run.counts, executions: number },
        }, job, undefined, undefined, async (db, updated) => {
          await db.query("UPDATE agent_executions SET ended_at=now(), outcome='interrupted' WHERE run_id=$1 AND ended_at IS NULL", [updated.id]);
          await db.query('INSERT INTO agent_executions (run_id, number, reserved_usd) VALUES ($1,$2,0)', [updated.id, number]);
        });
        const discussion = this.history(await this.kaiten.comments(run.cardId)).filter((item) => item.from !== 'другой участник');
        result = await this.runtime.develop(run, signal, discussion);
      }
      current = await this.verify(run, job, signal);
      run = current.live;
      const settled = {
        ...run, sessionStarted: true, execution: undefined, limits: result.limits?.length ? result.limits : run.limits,
        counts: { ...run.counts, usd: run.counts.usd + result.usd },
      };
      const limits = limitsText(settled.limits, this.config.timeZone);
      const record = (db: PoolClient, updated: Run) => db.query(
        'UPDATE agent_executions SET ended_at=now(), outcome=$3, actual_usd=$4 WHERE run_id=$1 AND number=$2',
        [updated.id, updated.counts.executions, result.outcome, result.usd]);
      if (result.outcome === 'needs_clarification') {
        await this.save(run, transition({ ...settled, questionAt: Date.now() }, 'clarification'), job, current.card,
          'Нужно уточнение. Ответьте комментарием в этой карточке.\n' + (result.questions ?? []).map((q) => '- ' + redact(q, 400)).join('\n') + limits, record);
        return;
      }
      if (result.outcome !== 'implemented') {
        const why = (result.outcome === 'no_changes' ? 'Изменений нет. ' : 'Claude Code остановился. ') + redact(result.summary);
        await this.save(run, this.haltState(settled, 'blocked', why), job, current.card, why + limits, record);
        return;
      }
      run = await this.save(run, { ...settled, agentResult: { summary: redact(result.summary) } }, job, undefined, undefined, record);
    }
    if (localChecks && !run.agentResult?.checked) {
      await this.runtime.checks(run, signal);
      current = await this.verify(run, job, signal);
      run = await this.save(current.live, { ...current.live, agentResult: { summary: run.agentResult?.summary ?? '', checked: true } }, job);
    }
    if (!run.pendingSha) {
      const sha = await this.runtime.prepareCommit(run, signal);
      if (!sha) throw new Error('Проверки завершились, но нет изменений для MR');
      const deployFiles = await this.runtime.deployChanges(run, sha, signal);
      await this.checkDeployFiles(run, deployFiles);
      run = await this.save(run, { ...run, pendingSha: sha, deployFiles }, job);
    }
    const sha = run.pendingSha;
    if (!sha) throw new Error('Отсутствует SHA публикации');
    current = await this.verify(run, job, signal);
    await this.runtime.push(run, this.project.http_url_to_repo, sha, signal);
    current = await this.verify(run, job, signal);
    const marker = 'Agent-Run: ' + run.id;
    const existing = run.mr ? [await this.gitlab.mr(run.mr.iid)] : await this.gitlab.findMr(run.branch);
    if (existing.length > 1) throw new Error('С веткой связано несколько MR');
    const cardUrl = new URL('/space/' + board.spaceId + '/card/' + run.cardId, this.config.kaitenUrl).href;
    const mr = existing[0] ?? await this.gitlab.createMr(run.branch, '[Kaiten #' + run.cardId + '] ' + redact(current.card.title, 180),
      'Карточка: ' + cardUrl + '\n\n' + run.agentResult?.summary + '\n\n' + (localChecks ? 'Локальные проверки прошли.' : 'Тесты выполняет пайплайн GitLab.') + '\n\n' + marker);
    if (!matchingMr(mr, run.branch, this.config) || !mr.description?.includes(marker) || mr.state !== 'opened') {
      throw new Error('GitLab MR не совпадает с активной задачей');
    }
    const mrUrl = new URL(mr.web_url);
    if (mrUrl.origin !== new URL(this.config.gitlabUrl).origin) throw new Error('Неожиданный URL MR');
    current = await this.verify(run, job, signal);
    run = current.live;
    const next = transition({ ...run, head: sha, pendingSha: undefined, publishedAt: Date.now(),
      mr: { iid: mr.iid, url: mrUrl.href } }, 'review');
    await this.save(run, next, job, current.card, (localChecks ? 'Локальные проверки прошли.' : 'Изменения готовы, тесты выполняет пайплайн GitLab.') +
      (run.initialChecks === 'failed' ? ' На базовой ревизии часть проверок падала.' : '') +
      (run.deployFiles?.length ? '\n**Изменены файлы деплоя:** ' + run.deployFiles.join(', ') + '. Они попадут в ' + this.config.target + ', только когда вы отправите карточку в «' + this.title(columns.deploy) + '».' : '') + '\nMR: ' + mrUrl.href +
      limitsText(run.limits, this.config.timeZone));
  }

  private async advance(run: Run, card: Card) {
    if (!allowedAt(run, card)) return;
    if (run.stage === 'queued') {
      // An unanswered comment may ask for research or changes first, so development waits for the answer.
      if (await this.store.talking(card.id)) return;
      if (run.mode === 'auto' && card.column_id !== columns.work) {
        const eligible = run.kind === 'initial' ? card.column_id === columns.ready :
          run.kind !== 'clarification' && Object.values<number>(columns).includes(card.column_id);
        if (!eligible) {
          await this.halt(run, 'paused', 'Текущая колонка не соответствует запланированному этапу.', card);
          return;
        }
        await this.store.tx((db) => this.store.notify(db, run, 'queue-move-' + run.version, {
          move: { from: card.column_id, to: columns.work, movedAt: card.last_moved_at, stage: 'queued' },
        }));
        return;
      }
      await this.store.tx((db) => this.store.enqueue(db, run, 'work-' + run.version));
      return;
    }
    const expected = run.stage === 'merge' ? columns.test : workColumn(run.stage);
    if (run.mode === 'auto' && expected && card.column_id !== expected) {
      if (!(await this.store.hasPendingMove(run.id, run.stage))) {
        await this.halt(run, 'paused', 'Колонка изменилась вне запланированного перехода. Напишите «продолжай», когда можно.', card);
      }
      return;
    }
    if (!run.mr || !run.head || !['review', 'test', 'merge', 'deploy'].includes(run.stage)) return;
    const mr = await this.gitlab.mr(run.mr.iid);
    if (!matchingMr(mr, run.branch, this.config) || mr.state === 'closed' || mr.has_conflicts) {
      await this.halt(run, 'paused', 'Связанный MR закрыт, конфликтует или больше не совпадает с задачей.', card);
      return;
    }
    if (mr.sha !== run.head && mr.state === 'opened') {
      const remote = await this.runtime.remoteHead(run, this.project.http_url_to_repo, AbortSignal.timeout(15000));
      if (remote === run.head) return; // MR API may lag immediately after push.
      await this.halt(run, 'paused', 'HEAD MR изменился вне текущего запуска.', card);
      return;
    }
    if (mr.state === 'merged' && mr.sha !== run.head) {
      await this.halt(run, 'blocked', 'MR принят на SHA, который не проверялся этим запуском.', card);
      return;
    }
    switch (run.stage) {
      case 'review': await this.review(run, card, mr); break;
      case 'test': await this.test(run, card, mr); break;
      case 'merge': await this.merge(run, card, mr); break;
      case 'deploy': await this.deploy(run, card); break;
    }
  }

  private async review(run: Run, card: Card, mr: MergeRequest) {
    const pipeline = await this.gitlab.mrPipeline(mr.iid, run.head!);
    if (!pipeline && Date.now() > (run.publishedAt ?? Date.now()) + this.config.ciTimeoutMs) {
      await this.halt(run, 'blocked', 'Для актуального SHA не появился MR pipeline.', card);
      return;
    }
    if (pipeline?.status === 'failed' && mr.state === 'opened' && run.mode === 'auto') {
      await this.test(run, card, mr);
      return;
    }
    await this.save(run, transition(run, 'test'), undefined, card,
      'MR сверен с задачей. Проверяю CI для ' + run.head?.slice(0, 12) + '.\nMR: ' + run.mr?.url);
  }

  private async test(run: Run, card: Card, mr: MergeRequest) {
    const pipeline = await this.gitlab.mrPipeline(mr.iid, run.head!);
    if (!pipeline) {
      if (Date.now() > (run.publishedAt ?? Date.now()) + this.config.ciTimeoutMs) {
        await this.halt(run, 'blocked', 'На проверяемом SHA отсутствует MR pipeline.', card);
      }
      return;
    }
    if (pipeline.status === 'success' && run.stage === 'test') {
      await this.save(run, transition({ ...run, pipeline: pipeline.id }, 'merge'), undefined, card,
        'Тестирование успешно. Pipeline #' + pipeline.id + ' · ' + run.head?.slice(0, 12) + '.\n' +
          (run.mode === 'auto' ? 'Сливаю MR и выкатываю.' : 'Дальше слияние и выкладка.'));
    }
    if (pipeline.status === 'failed' && mr.state === 'merged') {
      await this.halt(run, 'blocked', 'MR принят с красным CI. Деплой не подтверждён.', card);
      return;
    }
    if (['canceled', 'skipped'].includes(pipeline.status)) {
      await this.halt(run, 'blocked', 'CI отменён или пропущен. Требуется проверка.', card);
      return;
    }
    if (pipeline.status !== 'failed') return;
    const key = String(pipeline.id) + ':' + pipeline.sha;
    if (run.ciFixOf === key || run.counts.ci >= this.config.maxCiFixes) {
      await this.halt(run, 'blocked', 'Лимит исправлений CI исчерпан или runner ещё не опубликовал новый SHA.', card);
      return;
    }
    const jobs = (await this.gitlab.jobs(pipeline.id)).filter((item) => item.status === 'failed');
    if (!jobs.length || jobs.some((item) => item.failure_reason !== 'script_failure' || item.stage === 'deploy')) {
      await this.halt(run, 'blocked', 'CI завершился ошибкой вне сценария автоматического исправления.', card);
      return;
    }
    const failed = 'GitLab pipeline #' + pipeline.id + ' / ' + pipeline.sha + ': ' +
      jobs.map((item) => redact(item.name, 120) + ' #' + item.id).join(', ');
    const next = this.followup({ ...run, ciFixOf: key }, 'ci_fix', failed + '\n' + await this.failedLogs(jobs));
    await this.save(run, next, undefined, card, 'Тестирование обнаружило ошибки, исправляю. ' + failed);
  }

  /** Deployment files change how production is released, so they need HITL and a runner closed to branches. */
  private async checkDeployFiles(run: Run, paths: string[]) {
    if (!paths.length) return;
    if (run.mode !== 'hitl') {
      throw new Error('Задаче нужны правки файлов деплоя (' + paths.join(', ') + '). Они разрешены только в режиме hitl: напишите «переведи в hitl и повтори».');
    }
    const job = this.config.deployment?.job;
    if (paths.some(ciFile) && job && !await this.gitlab.deployRunnerProtected(this.config.target, job)) {
      throw new Error('Изменены настройки CI, но раннер деплоя доступен любым веткам: новая версия могла бы выполниться на рабочем сервере до вашего согласия. ' +
        'Включите у этого раннера в GitLab настройку «Protected».');
    }
  }

  private async merge(run: Run, card: Card, mr: MergeRequest) {
    if (mr.state !== 'merged') {
      if (run.mode === 'auto' && run.deployFiles?.length) {
        await this.halt(run, 'paused', 'В ветке изменены файлы деплоя (' + run.deployFiles.join(', ') + '). Их выкладывает только режим hitl.', card);
        return;
      }
      const pipeline = await this.gitlab.mrPipeline(mr.iid, run.head!);
      if (!pipeline || pipeline.id !== run.pipeline || pipeline.status !== 'success') {
        await this.halt(run, 'paused', 'Результат актуального CI изменился. Требуется сверка перед merge.', card);
        return;
      }
      if (run.mode === 'hitl' && card.column_id !== columns.deploy) return;
      if (mergePending.has(mr.detailed_merge_status ?? '')) return;
      if (mr.detailed_merge_status !== 'mergeable') {
        await this.halt(run, 'blocked', 'GitLab не разрешает merge: ' + redact(mr.detailed_merge_status ?? 'статус неизвестен', 80) + '.', card);
        return;
      }
      if (!await this.stillAllowed(run)) return;
      try {
        await this.gitlab.accept(mr.iid, run.head!);
      } catch (error) {
        if (transient(error) || !(error instanceof ApiError)) throw error;
        await this.halt(run, 'blocked', 'GitLab отклонил merge (HTTP ' + error.status + ').', card);
      }
      return; // The next poll confirms the merge and its commit.
    }
    const sha = mr.merge_commit_sha ?? mr.squash_commit_sha;
    if (!sha || !shaPattern.test(sha)) {
      await this.halt(run, 'blocked', 'GitLab не вернул коммит слияния.', card);
      return;
    }
    await this.save(run, transition({ ...run, mergeSha: sha, deploySince: Date.now() }, 'deploy'), undefined, card,
      'MR слит. Выкатываю ' + sha.slice(0, 12) + '.');
  }

  /** Re-reads the card right before an irreversible action. */
  private async stillAllowed(run: Run) {
    const live = await this.kaiten.card(run.cardId);
    if (assigned(live, this.config.actorId) && allowedAt(run, live) && !returned(run, live) &&
        revision(live, await this.kaiten.checklist(live)) === run.revision) return true;
    await this.halt(run, 'paused', 'Карточка изменилась перед слиянием или деплоем.', live);
    return false;
  }

  private async deploy(run: Run, card: Card) {
    const profile = this.config.deployment;
    if (!profile) {
      await this.halt(run, 'blocked', 'Для репозитория не настроен деплой. Нужен разрешённый GitLab job.', card);
      return;
    }
    const sha = run.mergeSha;
    if (!sha) throw new Error('Отсутствует SHA принятого MR');
    const pipeline = await this.gitlab.releasePipeline(sha);
    if (!pipeline) {
      if (Date.now() > (run.deploySince ?? Date.now()) + this.config.ciTimeoutMs) {
        await this.halt(run, 'blocked', 'На SHA принятого MR не появился release pipeline.', card);
      }
      return;
    }
    if (run.deployPipeline && run.deployPipeline !== pipeline.id) {
      await this.halt(run, 'paused', 'Появился другой pipeline развёртывания для этого SHA.', card);
      return;
    }
    const jobs = await this.gitlab.jobs(pipeline.id);
    const deploy = jobs.find((item) => item.name === profile.job);
    const verify = profile.verifyJob ? jobs.find((item) => item.name === profile.verifyJob) : deploy;
    if (!deploy || !verify || deploy.stage !== 'deploy') {
      await this.halt(run, 'blocked', 'В release pipeline отсутствует настройка deploy/verify.', card);
      return;
    }
    if (['failed', 'canceled', 'skipped'].includes(deploy.status) || ['failed', 'canceled', 'skipped'].includes(verify.status)) {
      await this.halt(run, 'blocked', 'Деплой или его проверка не прошли.', card);
      return;
    }
    if (deploy.status === 'manual' && (!run.deployRequestedAt || Date.now() - run.deployRequestedAt < 30000)) {
      if (run.deployRequestedAt) return;
      if (!await this.stillAllowed(run)) return;
      const target = await this.gitlab.targetBranch();
      if (!target.protected || target.commit.id !== sha) {
        await this.halt(run, 'blocked', 'Целевая ветка изменилась после merge. Автодеплой устаревшего SHA остановлен.', card);
        return;
      }
      await this.gitlab.assertDeployJob(sha, profile);
      await this.save(run, { ...run, deployPipeline: pipeline.id, deployJob: deploy.id, deployRequestedAt: Date.now() });
      await this.gitlab.play(deploy.id);
      return;
    }
    if (deploy.status === 'manual') {
      await this.halt(run, 'blocked', 'GitLab не подтвердил запуск deploy job. Проверьте pipeline перед повтором.', card);
      return;
    }
    if (deploy.status !== 'success' || verify.status !== 'success') return;
    const records = await this.gitlab.deployments(profile.environment);
    const latest = records.find((item) => item.environment?.name === profile.environment && item.status === 'success');
    if (!latest || latest.sha !== sha || latest.deployable?.id !== deploy.id) {
      await this.halt(run, 'blocked', 'GitLab не подтвердил развёртывание ожидаемого SHA в разрешённой среде.', card);
      return;
    }
    if (profile.url && !await this.runtime.reachable(profile.url)) {
      if (!run.verifySince) await this.save(run, { ...run, verifySince: Date.now() });
      else if (Date.now() - run.verifySince > 300000) {
        await this.halt(run, 'blocked', 'Деплой завершён, но ' + profile.url + ' не отвечает 200 больше 5 минут.', card);
      }
      return;
    }
    await this.save(run, { ...transition(run, 'done'), feedback: undefined }, undefined, card,
      'Деплой и проверка в ' + profile.environment + ' подтверждены. SHA ' + sha.slice(0, 12) +
      ', pipeline #' + pipeline.id + (profile.url ? ', ' + profile.url + ' отвечает 200' : '') + '.\nMR: ' + run.mr?.url +
      '\nДля доработки напишите, что исправить. Задача закроется, когда карточка уйдёт в архив.');
  }

  private async drainOutbox() {
    for (const item of await this.store.notices()) {
      try {
        const run = await this.store.get(item.run_id);
        if (!run) { await this.store.finishNotice(item); continue; }
        const card = await this.kaiten.card(run.cardId);
        if (!onBoard(card)) { await this.store.finishNotice(item); continue; }
        const marker = '[ai:' + item.event_key + ']';
        if (item.payload.message && !(await this.kaiten.comments(card.id))
          .some((entry) => entry.author_id === this.config.actorId && !entry.deleted && entry.text.includes(marker))) {
          await this.kaiten.post(card.id, redact(item.payload.message, 3800) + '\n\n' + marker);
        }
        const move = item.payload.move;
        if (move && run.mode === 'auto' && run.stage === move.stage) {
          const live = await this.kaiten.card(run.cardId);
          if (assigned(live, this.config.actorId) && live.column_id === move.from && live.last_moved_at === move.movedAt) {
            await this.kaiten.move(live.id, live, move.to);
          } else if (onBoard(live) && live.column_id !== move.to && !terminal(run.stage)) {
            await this.halt(run, 'paused', 'Колонка изменена человеком. Напишите «продолжай», когда можно.', live);
          }
        }
        await this.store.finishNotice(item);
      } catch (error) {
        log('outbox_retry', { key: item.event_key, attempt: item.attempts + 1, error: message(error) });
        const retry = transient(error) && item.attempts < 4 ? backoff(item.attempts + 1, error) : undefined;
        if (retry === undefined) {
          const run = await this.store.get(item.run_id);
          if (run && !stopped(run)) await this.halt(run, 'blocked', 'Не удалось синхронизировать Kaiten. Проверьте права и напишите «повтори».');
        }
        await this.store.finishNotice(item, retry);
      }
    }
  }
}