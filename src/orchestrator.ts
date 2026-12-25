import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import type { PoolClient } from 'pg';
import { ApiError, GitLab, Kaiten, matchingMr, type GitProject, type MergeRequest } from './api.js';
import { board, columns, type Config } from './config.js';
import {
  afterPublish, allowedAt, allowedStart, assigned, command, commentAllowed, logExcerpt, nextRound, onBoard, redact, returned,
  revision, terminal, transition, workColumn,
  type Card, type Comment, type Kind, type Run, type Stage,
} from './domain.js';
import { ExecutionError, Runtime } from './runtime.js';
import { Store, type Job, type Notice } from './store.js';

const stop = new Set<Stage>(['paused', 'blocked', 'cancelled', 'done', 'closed']);
const mergePending = new Set(['checking', 'unchecked', 'preparing', 'approvals_syncing', 'ci_still_running']);
const shaPattern = /^[a-f0-9]{40,64}$/;
const stopped = (run: Run) => stop.has(run.stage);
const transient = (error: unknown) => error instanceof ApiError && (error.status === 429 || error.status >= 500);
const backoff = (attempt: number, error: unknown) =>
  Math.max(1000 * Math.min(2 ** attempt, 300) + Math.floor(Math.random() * 500),
    error instanceof ApiError ? error.retryMs ?? 0 : 0);
const message = (error: unknown) => redact(error instanceof Error ? error.message : 'Неизвестная ошибка');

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
  private running = false;
  private ready = false;
  private worker?: { runId: string; abort: AbortController; promise: Promise<void> };
  private loop?: Promise<void>;
  private wake?: () => void;
  private nextPoll = 0;
  private lastPrune = 0;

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
    this.wake?.();
    await this.loop;
    await this.worker?.promise;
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
      if (!active && brief.column_id !== columns.ready && brief.column_id !== columns.work) continue;
      try {
        const card = await this.kaiten.card(brief.id);
        if (!assigned(card, this.config.actorId)) {
          if (active && !stopped(active)) await this.halt(active, 'paused', 'Назначение, доступность или доска карточки изменились.', card);
          continue;
        }
        const checklist = await this.kaiten.checklist(card);
        let run = active;
        const back = Boolean(run && returned(run, card));
        if (run && !back && !stopped(run) && run.revision !== revision(card, checklist)) {
          run = await this.halt(run, 'paused', 'Требования изменились. Проверьте карточку и отправьте /ai resume.', card);
        }
        const comments = await this.kaiten.comments(card.id);
        for (const feedback of comments
          .filter((item) => commentAllowed(item, this.config, run?.cursor ?? 0) && Date.parse(item.created) >= this.installedAt.getTime())
          .sort((a, b) => a.id - b.id)) {
          run = await this.control(card, checklist, feedback, run);
        }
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

  private async control(card: Card, checklist: string, feedback: Comment, current?: Run): Promise<Run | undefined> {
    const cmd = command(feedback.text);
    const additionalAnswer = current?.stage === 'queued' && current.kind === 'clarification';
    const remark = !cmd && Boolean(current && afterPublish(current));
    const answer = !cmd && (current?.stage === 'clarification' || additionalAnswer) &&
      Date.parse(feedback.created) >= (current?.questionAt ?? 0);
    const text = feedback.text.trim();
    if (!cmd && (!text || text.startsWith('/') || (!remark && !answer))) return current;
    let interrupt = false;
    const result = await this.store.tx(async (db) => {
      if (!await this.store.command(db, feedback.id, card.id)) return current;
      if (cmd?.name === 'start' && (!current || terminal(current.stage))) {
        if (!allowedStart(card, cmd.mode, this.config, feedback.author_id)) return current;
        const id = randomUUID();
        const run: Run = {
          id, cardId: card.id, mode: cmd.mode, stage: 'queued', version: 0,
          revision: revision(card, checklist), context: this.context(card, checklist),
          authorizedBy: feedback.author_id, cursor: feedback.id, branch: 'ai/kaiten-' + card.id + '-' + id.slice(0, 8),
          kind: 'initial', counts: { executions: 0, ci: 0, review: 0, usd: 0 },
        };
        if (!await this.store.insert(db, run)) return current;
        await this.store.notify(db, run, 'start', { message: 'Задача принята. Режим ' + run.mode + '.' });
        return run;
      }
      if (!current || terminal(current.stage)) return current;
      let next: Run = { ...current, cursor: feedback.id };
      let report: string | undefined;
      switch (cmd?.name) {
        case 'status':
          report = 'Режим ' + current.mode + ', этап ' + current.stage + ', запусков ' + current.counts.executions +
            (current.mr ? '\nMR: ' + current.mr.url : '') + (current.error ? '\n' + current.error : '');
          break;
        case 'pause':
        case 'cancel': {
          next = this.haltState(next, cmd.name === 'pause' ? 'paused' : 'cancelled', 'Команда пользователя.');
          await this.store.invalidate(db, next.id);
          interrupt = true;
          report = cmd.name === 'pause' ? 'Работа приостановлена.' : 'Запуск отменён.';
          break;
        }
        case 'resume':
        case 'retry':
          if (current.stage === (cmd.name === 'resume' ? 'paused' : 'blocked') && current.resumeStage) {
            next = {
              ...transition(next, current.resumeStage), revision: revision(card, checklist),
              context: this.context(card, checklist), error: undefined, resumeStage: undefined,
            };
            if (current.revision !== next.revision) {
              if (next.pendingSha || next.stage === 'deploy' || next.stage === 'done') {
                next = { ...current, cursor: feedback.id };
                report = 'Требования изменились после фиксации SHA. Верните карточку в «В работе» после завершения этапа или отмените запуск.';
                break;
              }
              next.execution = undefined;
              next.agentResult = undefined;
              if (['review', 'test', 'merge'].includes(next.stage)) {
                if (next.counts.review >= this.config.maxReviewFixes) {
                  next = { ...current, cursor: feedback.id };
                  report = 'Требования изменились после исчерпания лимита исправлений. Нужен новый запуск.';
                  break;
                }
                next = this.followup(next, 'review_fix', 'Требования карточки обновились. Проверь новую редакцию.');
              }
            }
            report = 'Работа возобновлена.';
          } else report = 'Команда недоступна на текущем этапе.';
          break;
        case 'fix':
          if (!current.mr || !['review', 'test', 'merge', 'done'].includes(current.stage)) {
            report = 'Исправление доступно после открытия MR и вне деплоя.';
          } else if ((await this.gitlab.mr(current.mr.iid)).state !== 'opened') {
            next = nextRound({ ...next, revision: revision(card, checklist), context: this.context(card, checklist) }, true, cmd.text);
            report = 'Замечание принято, начинаю круг ' + next.round + ' в новой ветке.' +
              (next.mode === 'hitl' ? ' Перенесите карточку в «В работе».' : '');
          } else if (current.counts.review >= this.config.maxReviewFixes) {
            next = this.haltState(next, 'blocked', 'Лимит исправлений по ревью исчерпан.');
            report = next.error;
          } else {
            next = this.followup(next, 'review_fix', cmd.text);
            report = 'Замечание принято, продолжу в той же сессии.';
          }
          break;
        case undefined:
          if (remark) {
            next.remarks = redact((current.remarks ? current.remarks + '\n' : '') + text, 5000);
            if (current.stage === 'done') report = 'Замечание записал. Чтобы начать доработку, верните карточку в «В работе».';
          } else if (additionalAnswer) next.feedback = redact((current.feedback ?? '') + '\n' + feedback.text, 5000);
          else {
            next = this.followup(next, 'clarification', feedback.text);
            report = 'Ответ принят, продолжу в той же сессии.';
          }
          break;
        case 'start':
          report = current.stage === 'done'
            ? 'Задача выполнена. Для доработки верните карточку в «В работе» или отправьте /ai fix с замечанием.'
            : 'Карточка уже привязана к активной сессии.';
          break;
      }
      const updated = cmd?.name === 'status' || cmd?.name === 'start' ? current : await this.store.write(db, current, next);
      if (report) await this.store.notify(db, updated, 'comment-' + feedback.id, { message: report });
      return updated;
    });
    if (interrupt) this.interrupt(current?.id);
    return result;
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
      message: messageText,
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
      await this.halt(live, 'paused', 'Карточка изменилась после начала работы. Требуется /ai resume.', card);
      throw new Error('Отозваны условия исполнения');
    }
    if (live.stage === 'work' && (live.mode === 'auto' ? card.column_id !== columns.work :
        !allowedAt({ ...live, stage: 'queued' }, card))) {
      await this.halt(live, 'paused', 'Карточку перенесли во время разработки. Проверьте этап и отправьте /ai resume.', card);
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
      if (!this.running) return;
      const run = await this.store.get(job.run_id);
      if (!run || stopped(run)) await this.store.finish(job);
      else if (transient(error) && job.attempts < 5) await this.store.finish(job, backoff(job.attempts, error));
      else {
        let card: Card | undefined;
        try { card = await this.kaiten.card(run.cardId); } catch { /* persist stop locally */ }
        await this.halt(run, 'blocked', message(error) + ' · /ai retry после устранения причины.', card);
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
      let budget = run.execution?.budget ?? 0;
      if (!result) {
        const start = run.roundStart ?? { executions: 0, usd: 0 };
        budget = Math.min(this.config.maxExecutionUsd, this.config.maxRunUsd - (run.counts.usd - start.usd));
        if (budget <= 0 || run.counts.executions - start.executions >= this.config.maxExecutions) throw new Error('Лимит запусков или расхода Claude Code исчерпан');
        const number = run.counts.executions + 1;
        run = await this.save(run, {
          ...run, execution: { number, budget }, counts: { ...run.counts, executions: number, usd: run.counts.usd + budget },
        }, job, undefined, undefined, async (db, updated) => {
          await db.query("UPDATE agent_executions SET ended_at=now(), outcome='interrupted' WHERE run_id=$1 AND ended_at IS NULL", [updated.id]);
          await db.query('INSERT INTO agent_executions (run_id, number, reserved_usd) VALUES ($1,$2,$3)', [updated.id, number, budget]);
        });
        result = await this.runtime.develop(run, budget, signal);
      }
      current = await this.verify(run, job, signal);
      run = current.live;
      const settled = {
        ...run, sessionStarted: true, execution: undefined,
        counts: { ...run.counts, usd: Math.max(0, run.counts.usd - budget + result.usd) },
      };
      const record = (db: PoolClient, updated: Run) => db.query(
        'UPDATE agent_executions SET ended_at=now(), outcome=$3, actual_usd=$4 WHERE run_id=$1 AND number=$2',
        [updated.id, updated.counts.executions, result.outcome, result.usd]);
      if (result.outcome === 'needs_clarification') {
        await this.save(run, transition({ ...settled, questionAt: Date.now() }, 'clarification'), job, current.card,
          'Нужно уточнение. Ответьте комментарием в этой карточке.\n' + (result.questions ?? []).map((q) => '- ' + redact(q, 400)).join('\n'), record);
        return;
      }
      if (result.outcome !== 'implemented') {
        const why = (result.outcome === 'no_changes' ? 'Изменений нет. ' : 'Claude Code остановился. ') + redact(result.summary);
        await this.save(run, this.haltState(settled, 'blocked', why), job, current.card, why, record);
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
      run = await this.save(run, { ...run, pendingSha: sha }, job);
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
      (run.initialChecks === 'failed' ? ' На базовой ревизии часть проверок падала.' : '') + '\nMR: ' + mrUrl.href);
  }

  private async advance(run: Run, card: Card) {
    if (!allowedAt(run, card)) return;
    if (run.stage === 'queued') {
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
        await this.halt(run, 'paused', 'Колонка изменилась вне запланированного перехода. Проверьте статус и отправьте /ai resume.', card);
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
          (run.mode === 'auto' ? 'Сливаю MR и выкатываю.' : 'Перенесите карточку в «Деплой», и я солью MR и выкачу.'));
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
    const logs = await Promise.all(jobs.slice(0, 3).map(async (item) =>
      item.name + ':\n' + logExcerpt(await this.gitlab.trace(item.id), 4000)));
    const next = this.followup({ ...run, ciFixOf: key }, 'ci_fix', failed + '\n' + logs.join('\n'));
    await this.save(run, next, undefined, card, 'Тестирование обнаружило ошибки, исправляю. ' + failed);
  }

  private async merge(run: Run, card: Card, mr: MergeRequest) {
    if (mr.state !== 'merged') {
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
      '\nДля доработки верните карточку в «В работе». Задача закроется, когда карточка уйдёт в архив.');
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
            await this.halt(run, 'paused', 'Колонка изменена человеком. Сверьте статус и отправьте /ai resume.', live);
          }
        }
        await this.store.finishNotice(item);
      } catch (error) {
        log('outbox_retry', { key: item.event_key, attempt: item.attempts + 1, error: message(error) });
        const retry = transient(error) && item.attempts < 4 ? backoff(item.attempts + 1, error) : undefined;
        if (retry === undefined) {
          const run = await this.store.get(item.run_id);
          if (run && !stopped(run)) await this.halt(run, 'blocked', 'Не удалось синхронизировать Kaiten. Проверьте права и отправьте /ai retry.');
        }
        await this.store.finishNotice(item, retry);
      }
    }
  }
}