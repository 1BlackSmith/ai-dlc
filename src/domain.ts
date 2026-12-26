import { createHash } from 'node:crypto';
import { board, columns, type Config } from './config.js';

export type Mode = 'auto' | 'hitl';
export type Stage = 'queued' | 'work' | 'clarification' | 'review' | 'test' | 'merge' | 'deploy' | 'done' | 'paused' | 'blocked' | 'cancelled' | 'closed';
export type Kind = 'initial' | 'clarification' | 'ci_fix' | 'review_fix' | 'rework';
export type Command = { name: 'start'; mode: Mode } | { name: 'fix'; text: string } |
  { name: 'pause' | 'resume' | 'retry' | 'status' | 'cancel' };
export interface Card {
  id: number;
  board_id: number;
  column_id: number;
  lane_id: number;
  title: string;
  description?: string | null;
  condition: number;
  blocked: boolean;
  responsible_id?: number | null;
  version?: number;
  last_moved_at?: string | null;
  column_changed_at?: string | null;
  members?: Array<{ id: number; type: number }>;
  uid?: string;
  asap?: boolean;
  due_date?: string | null;
  size_text?: string | null;
  comment_last_added_at?: string | null;
  tags?: Array<{ id: number; name: string }>;
  files?: CardFile[];
}

export interface CardFile { id: number | string; name: string; url: string; type: number; size?: number | string | null; deleted?: boolean }

export interface Comment {
  id: number;
  uid?: string;
  author_id: number;
  text: string;
  created: string;
  type?: number;
  deleted?: string | boolean | null;
}

export interface Run {
  id: string;
  cardId: number;
  stage: Stage;
  mode: Mode;
  revision: string;
  authorizedBy: number;
  version: number;
  context: string;
  branch: string;
  counts: { executions: number; ci: number; review: number; usd: number };
  kind: Kind;
  feedback?: string;
  cursor?: number;
  questionAt?: number;
  sessionStarted?: boolean;
  execution?: { number: number };
  limits?: Limit[];
  workspaceReady?: boolean;
  initialChecks?: 'passed' | 'failed';
  agentResult?: { summary: string; checked?: boolean };
  /** CI, Dockerfile and Compose files changed by this branch. Only HITL may merge them. */
  deployFiles?: string[];
  base?: string;
  pendingSha?: string;
  head?: string;
  mr?: { iid: number; url: string };
  publishedAt?: number;
  pipeline?: number;
  ciFailure?: string;
  ciFixOf?: string;
  mergeSha?: string;
  deploySince?: number;
  deployPipeline?: number;
  deployJob?: number;
  deployRequestedAt?: number;
  verifySince?: number;
  workSince?: string;
  remarks?: string;
  round?: number;
  resumeStage?: Stage;
  error?: string;
}

/** A usage window of the Claude subscription, as the CLI reports it. */
export interface Limit { window: string; used: number; resetsAt: number }

const windows: Record<string, string> = { five_hour: '5 часов', seven_day: 'неделя' };

export function limitsText(limits: Limit[] | undefined, timeZone: string): string {
  if (!limits?.length) return '';
  const date = new Intl.DateTimeFormat('ru', { timeZone, day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit', timeZoneName: 'short' });
  return '\nОстаток лимитов Claude: ' + limits.map(({ window, used, resetsAt }) =>
    (windows[window] ?? window) + ' ' + Math.max(0, Math.round((1 - used) * 100)) + '% (обновится ' + date.format(resetsAt * 1000) + ')').join(', ') + '.';
}

export const terminal = (stage: Stage) => stage === 'closed' || stage === 'cancelled';

export function command(text: string): Command | undefined {
  const value = text.trim();
  if (value === '/ai start' || value === '/ai start hitl') return { name: 'start', mode: 'hitl' };
  if (value === '/ai start auto') return { name: 'start', mode: 'auto' };
  for (const name of ['pause', 'resume', 'retry', 'status', 'cancel'] as const) {
    if (value === '/ai ' + name) return { name };
  }
  if (value.startsWith('/ai fix ') && value.slice(8).trim()) {
    return { name: 'fix', text: value.slice(8).trim().slice(0, 5000) };
  }
  return undefined;
}

export function onBoard(card: Pick<Card, 'board_id' | 'condition'>): boolean {
  return card.board_id === board.id && card.condition === 1;
}

/** The agent is responsible for the card, blocked or not. */
export function mine(card: Card, actorId: number): boolean {
  const responsible = card.responsible_id === undefined ? card.members?.find((item) => item.type === 2)?.id : card.responsible_id;
  return onBoard(card) && responsible === actorId;
}

export function assigned(card: Card, actorId: number): boolean {
  return mine(card, actorId) && card.blocked === false;
}

export function allowedStart(card: Card, mode: Mode, config: Pick<Config, 'actorId' | 'authorized'>, author: number): boolean {
  return assigned(card, config.actorId) && config.authorized.has(author) &&
    (card.column_id === columns.ready || (mode === 'hitl' && card.column_id === columns.work));
}

export function revision(card: Card, checklist = ''): string {
  return createHash('sha256').update(JSON.stringify([card.title, card.description ?? '', checklist])).digest('hex');
}

const transitions: Record<Stage, Stage[]> = {
  queued: ['work'],
  work: ['clarification', 'review', 'queued'],
  clarification: ['queued'],
  review: ['test', 'queued'],
  test: ['merge', 'queued'],
  merge: ['deploy', 'queued'],
  deploy: ['done'],
  done: ['queued'],
  closed: [],
  cancelled: [],
  paused: [],
  blocked: [],
};

export function transition(run: Run, stage: Stage): Run {
  if (run.stage === stage) return run;
  const stopped = run.stage === 'paused' || run.stage === 'blocked';
  const stopping = stage === 'paused' || stage === 'blocked' || stage === 'cancelled';
  if (terminal(run.stage) || (!transitions[run.stage].includes(stage) && !stopping &&
      !(stopped && stage === run.resumeStage))) {
    throw new Error('Invalid stage transition ' + run.stage + ' → ' + stage);
  }
  return { ...run, stage, version: run.version + 1 };
}

const published = new Set<Stage>(['review', 'test', 'merge', 'deploy', 'done']);

export function afterPublish(run: Run): boolean {
  const stage = run.stage === 'paused' || run.stage === 'blocked' ? run.resumeStage : run.stage;
  return Boolean(run.mr) && stage !== undefined && published.has(stage);
}

/** A person moved the card back after publication; staying in the original work column does not count. */
export function returned(run: Run, card: Card): boolean {
  return afterPublish(run) && (card.column_id === columns.work || card.column_id === columns.ready) &&
    Boolean(card.column_changed_at) && card.column_changed_at !== run.workSince;
}

/** Starts another full pass in the same Claude session. A merged or closed MR needs a new branch. */
export function nextRound(run: Run, fresh: boolean, note?: string): Run {
  const round = (run.round ?? 1) + 1;
  const next: Run = {
    ...run, stage: 'queued', kind: 'rework', round, remarks: undefined,
    feedback: redact([run.remarks, note].filter(Boolean).join('\n') ||
      'Карточку вернули на доработку. Сверь результат с требованиями карточки.', 5000),
    counts: { ...run.counts, ci: 0, review: 0 },
    execution: undefined, agentResult: undefined, pendingSha: undefined, publishedAt: undefined, pipeline: undefined,
    ciFixOf: undefined, mergeSha: undefined, deploySince: undefined, deployPipeline: undefined, deployJob: undefined,
    deployRequestedAt: undefined, verifySince: undefined, resumeStage: undefined, error: undefined,
  };
  if (!fresh) return next;
  return {
    ...next, branch: 'ai/kaiten-' + run.cardId + '-' + run.id.slice(0, 8) + '-r' + round,
    mr: undefined, head: undefined, base: undefined, deployFiles: undefined, workspaceReady: undefined, initialChecks: undefined,
  };
}

export function logExcerpt(log: string, limit: number): string {
  const text = log.replace(/^\d{4}-\d\d-\d\dT[\d:.]+Z \d\d[EO]\+? ?/gm, '').replace(/\u001b\[[0-9;]*[A-Za-z]/g, '').replace(/section_(?:start|end):\S*/g, '');
  const summary = text.lastIndexOf('Summary of all failing tests');
  return summary < 0 ? text.slice(-limit) : text.slice(summary, summary + limit);
}

export function workColumn(stage: Stage): number | undefined {
  switch (stage) {
    case 'work': return columns.work;
    case 'review': return columns.review;
    case 'test': return columns.test;
    case 'deploy': return columns.deploy;
    case 'done': return columns.done;
    default: return undefined;
  }
}

export function allowedAt(run: Run, card: Card): boolean {
  if (run.mode === 'auto') return true;
  switch (run.stage) {
    case 'queued': return card.column_id === columns.work || (
      card.column_id === columns.test && run.kind === 'ci_fix') ||
      (card.column_id === columns.review && run.kind === 'review_fix');
    case 'review': return card.column_id === columns.review;
    case 'test': return card.column_id === columns.test;
    case 'merge': return card.column_id === columns.test || card.column_id === columns.deploy;
    case 'deploy': return card.column_id === columns.deploy;
    default: return true;
  }
}

export function commentAllowed(
  value: Comment, config: Pick<Config, 'actorId' | 'authorized' | 'allowSharedKaitenActor'>, cursor: number,
): boolean {
  if (value.deleted || (value.type !== undefined && value.type !== 1) || !Number.isSafeInteger(value.id) ||
      value.id <= cursor || !config.authorized.has(value.author_id) || typeof value.text !== 'string') return false;
  if (value.author_id !== config.actorId) return true;
  return config.allowSharedKaitenActor === true && !byAgent(value.text);
}

/** Kaiten accepts at most 4096 characters per comment. Long text is split between paragraphs or lines. */
export function commentParts(text: string, limit = 3900): string[] {
  const parts: string[] = [];
  let rest = text.trim();
  while (rest.length > limit) {
    const head = rest.slice(0, limit);
    const cut = [head.lastIndexOf('\n\n'), head.lastIndexOf('\n'), head.lastIndexOf(' ')].find((index) => index > limit / 2) ?? limit;
    parts.push(rest.slice(0, cut).trimEnd());
    rest = rest.slice(cut).trimStart();
  }
  return [...parts, rest];
}

export const byAgent = (text: string) => /\[ai:[a-f0-9]{8}-[a-z0-9-]+\]\s*$/i.test(text);

/** The column a person has to choose before a HITL run continues. */
export function awaitedColumn(run: Run, card: Card): number | undefined {
  if (run.mode !== 'hitl') return undefined;
  if (run.stage === 'merge') return card.column_id === columns.deploy ? undefined : columns.deploy;
  if (allowedAt(run, card)) return undefined;
  return run.stage === 'queued' ? columns.work : workColumn(run.stage);
}

export function redact(value: string, limit = 1600): string {
  return value.replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, ' ')
    .replace(/(?:glpat-[\w-]+|sk-ant-[\w-]+|Bearer\s+[\w.+/=-]+|https?:\/\/[^\s/]+:[^\s/]+@[^\s]+)/gi, '[скрыто]')
    .slice(0, limit);
}