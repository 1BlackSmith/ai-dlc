import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { confirmed, parseAnswer, safeFile } from '../src/chat.js';
import { ApiError, Kaiten, matchingMr } from '../src/api.js';
import { board, columns, configureBoard, type Config } from '../src/config.js';
import { allowedAt, allowedStart, assigned, command, commentAllowed, limitsText, logExcerpt, nextRound, redact, returned, revision, transition, type Card, type Run } from '../src/domain.js';
import { changesFromStatus, claudeFailure, execute, ExecutionError, parseResult, readable, Runtime } from '../src/runtime.js';
import { NativeClaude, sandboxProfile } from '../src/native-claude.js';

configureBoard({ id: 10, spaceId: 1, columns: { ready: 11, work: 12, review: 13, test: 14, deploy: 15, done: 16 } });
const session = '8b9bf1aa-162c-4a6e-8aa8-c40a2565599f';
const card: Card = { id: 33, board_id: board.id, column_id: columns.ready, lane_id: 77, title: 'Task', condition: 1,
  blocked: false, members: [{ id: 900, type: 2 }] };
const auth = { actorId: 900, authorized: new Set([901]) };
const run: Run = { id: session, cardId: 33, stage: 'queued', mode: 'hitl', authorizedBy: 901, version: 0,
  revision: revision(card), context: card.title, branch: 'ai/kaiten-33-8b9bf1aa', kind: 'initial',
  counts: { executions: 0, ci: 0, review: 0, usd: 0 } };

test('start is constrained to the board, current responsible, ready status and authorized comment', () => {
  assert.equal(allowedStart(card, 'auto', auth, 901), true);
  assert.equal(allowedStart({ ...card, board_id: board.id + 1 }, 'auto', auth, 901), false);
  assert.equal(allowedStart({ ...card, condition: 2 }, 'auto', auth, 901), false);
  assert.equal(allowedStart({ ...card, blocked: true }, 'auto', auth, 901), false);
  assert.equal(allowedStart(card, 'auto', auth, 900), false);
  assert.equal(assigned({ ...card, members: [{ id: 900, type: 1 }] }, 900), false);
  assert.equal(allowedStart({ ...card, column_id: columns.work }, 'auto', auth, 901), false);
  assert.equal(allowedStart({ ...card, column_id: columns.work }, 'hitl', auth, 901), true);
});

const failed = (result: string) => JSON.stringify({ type: 'system' }) + '\n' + JSON.stringify({ type: 'result', is_error: true, result }) + '\n';

test('a failed Claude turn reports its real reason and says whether waiting helps', () => {
  const expired = claudeFailure(failed('Failed to authenticate. API Error: 401 OAuth access token has expired.'));
  assert.deepEqual([expired.kind, expired.temporary], ['login', true]);
  assert.equal(claudeFailure(failed("You've hit your session limit · resets 8pm")).kind, 'limit');
  assert.equal(claudeFailure(failed('API Error: 529 Overloaded')).kind, 'service');
  const other = claudeFailure(failed('Prompt is too long'));
  assert.equal(other.temporary, false);
  assert.match(other.message, /Prompt is too long/);
  assert.equal(claudeFailure('not json').kind, 'other');
});

test('an expired sign-in is renewed and the same turn is repeated once', async () => {
  const runtime = new Runtime({ claudeExecutable: '/bin/echo', data: '/tmp' } as unknown as Config);
  let renewed = 0;
  let turns = 0;
  const signal = new AbortController().signal;
  const stub = (failures: number, text: string) => {
    renewed = turns = 0;
    Object.assign(runtime, {
      keepLogin: async (force = false) => { if (force) renewed++; },
      sandboxTurn: async () => { if (turns++ < failures) throw new ExecutionError('claude', 1, failed(text)); return 'done'; },
    });
    return runtime['claudeTurn'](session, 'x', { schema: {}, tools: '', system: '', signal, timeoutMs: 1000 });
  };
  assert.equal(await stub(1, 'API Error: 401'), 'done');
  assert.deepEqual([renewed, turns], [1, 2]);
  await assert.rejects(stub(5, 'API Error: 401'), { kind: 'login' });
  assert.deepEqual([renewed, turns], [1, 2]);
  await assert.rejects(stub(5, 'session limit reached'), { kind: 'limit' });
  assert.deepEqual([renewed, turns], [0, 1]);
});

test('the sign-in is renewed only shortly before it expires', async () => {
  const runtime = new Runtime({ claudeExecutable: '/usr/bin/true', data: '/tmp' } as unknown as Config);
  let left = 3600000;
  let calls = 0;
  Object.assign(runtime['claude'], { loginLeft: async () => left, loginTurn: () => { calls++; return ['/usr/bin/true']; } } satisfies Partial<NativeClaude>);
  await runtime.keepLogin();
  assert.equal(calls, 0);
  left = 60000;
  await Promise.all([runtime.keepLogin(), runtime.keepLogin()]);
  await runtime.keepLogin();
  assert.equal(calls, 1);
});

test('deployment settings are readable, secrets are not', () => {
  for (const path of ['src/a.ts', '.gitlab-ci.yml', '.gitlab/ci/deploy.yml', 'docker-compose.hermes.yml', 'apps/web/Dockerfile']) assert.equal(readable(path), true, path);
  for (const path of ['.env', '.env.example', 'certs/server.key', '.npmrc', '.git/config', '.claude/settings.json', '.env.docker-compose.key']) assert.equal(readable(path), false, path);
});

test('a workspace made before the update does not delete deployment files, and their changes are listed', async () => {
  const data = await mkdtemp(join(tmpdir(), 'ai-dlc-'));
  try {
    const signal = new AbortController().signal;
    const runtime = new Runtime({ claudeExecutable: '/usr/bin/true', data } as unknown as Config);
    const repo = join(data, run.id, 'repo');
    const workspace = join(data, run.id, 'workspace');
    await mkdir(repo, { recursive: true });
    await mkdir(workspace);
    await writeFile(join(repo, '.gitlab-ci.yml'), 'a: 1\n');
    await writeFile(join(repo, 'a.ts'), '1\n');
    const git = (...args: string[]) => execute(['git', '-c', 'user.name=t', '-c', 'user.email=t@localhost', ...args], { cwd: repo });
    await git('init', '-q');
    await git('add', '--all');
    await git('commit', '-qm', 'base');
    const base = (await git('rev-parse', 'HEAD')).trim();
    await writeFile(join(workspace, 'a.ts'), '2\n');
    const first = (await runtime.prepareCommit({ ...run, base }, signal))!;
    assert.deepEqual(await runtime.deployChanges({ ...run, base }, first, signal), []);
    assert.match(await git('ls-files'), /\.gitlab-ci\.yml/);
    await writeFile(join(workspace, '.gitlab-ci.yml'), 'a: 2\n');
    const second = (await runtime.prepareCommit({ ...run, base, head: first }, signal))!;
    assert.deepEqual(await runtime.deployChanges({ ...run, base }, second, signal), ['.gitlab-ci.yml']);
  } finally {
    await rm(data, { recursive: true, force: true });
  }
});

test('commands are explicit and ignore bot, system, deleted and older comments', () => {
  const value = { id: 4, author_id: 901, text: '/ai start auto', created: '2026-12-24T12:30:00Z' };
  assert.deepEqual(command(value.text), { name: 'start', mode: 'auto' });
  assert.deepEqual(command('/ai start'), { name: 'start', mode: 'hitl' });
  assert.deepEqual(command('/ai fix уточнить сценарий'), { name: 'fix', text: 'уточнить сценарий' });
  assert.equal(command('Пожалуйста, /ai start'), undefined);
  for (const comment of [{ ...value, type: 2 }, { ...value, deleted: true }, { ...value, author_id: 900 }]) {
    assert.equal(commentAllowed(comment, auth, 0), false);
  }
  assert.equal(commentAllowed(value, auth, 4), false);
  assert.equal(commentAllowed(value, auth, 3), true);
});

test('shared Kaiten account accepts manual input and ignores the agent notices', () => {
  const config = { actorId: 900, authorized: new Set([900]), allowSharedKaitenActor: true };
  const manual = { id: 8, author_id: 900, text: '/ai start hitl', created: '2026-12-24T12:30:00Z' };
  const notice = { ...manual, text: 'Нужно уточнение.\n\n[ai:8b9bf1aa-clarification-5]\n' };
  assert.equal(commentAllowed(manual, config, 0), true);
  assert.equal(commentAllowed({ ...manual, text: 'Ожидается ответ 422' }, config, 0), true);
  assert.equal(commentAllowed(manual, { ...config, allowSharedKaitenActor: false }, 0), false);
  assert.equal(commentAllowed(notice, config, 0), false);
  assert.equal(commentAllowed({ ...manual, author_id: 92 }, config, 0), false);
});

test('HITL gates work, review, testing and deploy by column', () => {
  assert.equal(allowedAt(run, card), false);
  assert.equal(allowedAt(run, { ...card, column_id: columns.work }), true);
  assert.equal(allowedAt({ ...run, mode: 'auto' }, card), true);
  assert.equal(allowedAt({ ...run, stage: 'review' }, { ...card, column_id: columns.test }), false);
  assert.equal(allowedAt({ ...run, stage: 'deploy' }, { ...card, column_id: columns.deploy }), true);
  assert.equal(allowedAt({ ...run, kind: 'ci_fix' }, { ...card, column_id: columns.test }), true);
  assert.throws(() => transition(run, 'done'));
  assert.throws(() => transition({ ...run, stage: 'closed' }, 'queued'));
  assert.equal(transition(run, 'work').stage, 'work');
  assert.notEqual(revision(card, 'criteria A'), revision(card, 'criteria B'));
  assert.equal(revision(card), revision({ ...card, column_id: columns.test }));
});

test('a published card moved back starts a new round, a card left in its work column does not', () => {
  const mr = { iid: 4, url: 'https://gitlab.example/mr/4' };
  const merged: Run = { ...run, stage: 'done', mr, head: 'a'.repeat(40), workSince: 't1', remarks: 'Ещё один случай',
    counts: { executions: 3, ci: 2, review: 1, usd: 4 } };
  const work = { ...card, column_id: columns.work, column_changed_at: 't1' };
  assert.equal(returned(merged, work), false);
  assert.equal(returned(merged, { ...work, column_changed_at: 't2' }), true);
  assert.equal(returned(merged, { ...work, column_id: columns.done, column_changed_at: 't2' }), false);
  assert.equal(returned({ ...merged, stage: 'paused', resumeStage: 'queued' }, { ...work, column_changed_at: 't2' }), false);
  assert.equal(returned({ ...merged, stage: 'blocked', resumeStage: 'deploy' }, { ...work, column_changed_at: 't2' }), true);
  const fresh = nextRound(merged, true, 'Проверить пустой ввод');
  assert.equal(fresh.id, run.id);
  assert.equal(fresh.branch, 'ai/kaiten-33-8b9bf1aa-r2');
  assert.equal(fresh.mr, undefined);
  assert.equal(fresh.head, undefined);
  assert.equal(fresh.feedback, 'Ещё один случай\nПроверить пустой ввод');
  assert.deepEqual(fresh.counts, { executions: 3, ci: 0, review: 0, usd: 4 });
  const same = nextRound({ ...merged, stage: 'review' }, false);
  assert.equal(same.branch, run.branch);
  assert.deepEqual(same.mr, mr);
});

test('CI log excerpt prefers the failure summary and drops terminal codes', () => {
  assert.equal(logExcerpt('a'.repeat(50) + '\u001b[31mfail\u001b[0m', 4), 'fail');
  assert.equal(logExcerpt('2026-12-24T15:53:46.631049Z 01E FAIL a\n2026-12-24T15:53:46.633216Z 01O ok', 99), 'FAIL a\nok');
  assert.equal(logExcerpt('x\nSummary of all failing tests\nFAIL a.spec.ts\n' + 'z'.repeat(99), 43), 'Summary of all failing tests\nFAIL a.spec.ts');
});

test('CLI result must be structured, successful and identify the expected session', () => {
  const value = { type: 'result', subtype: 'success', session_id: session, total_cost_usd: 0.05, structured_output: {
    outcome: 'needs_clarification', summary: 'Вопрос', questions: ['Что проверить?'], assumptions: [], reportedChecks: [],
  } };
  const output = JSON.stringify(value);
  assert.equal(parseResult(output, session).outcome, 'needs_clarification');
  const limits = parseResult([JSON.stringify({ type: 'rate_limit_event', rate_limit_info: { unifiedWindows: {
    five_hour: { utilization: 0.39, resetsAt: 1798201800 }, seven_day: { utilization: 0.04, resetsAt: 1798786800 } } } }), output].join('\n'), session).limits;
  const text = limitsText(limits, 'UTC');
  assert.match(text, /5 часов 61% \(обновится 25\.12.*12:30.*, неделя 96% \(обновится/);
  assert.equal(limitsText(parseResult(output, session).limits, 'UTC'), '');
  assert.throws(() => parseResult(output, 'another'));
  assert.throws(() => parseResult(JSON.stringify({ ...value, is_error: true }), session));
  assert.throws(() => parseResult(JSON.stringify({ ...value, structured_output: { ...value.structured_output, questions: [] } }), session));
});

test('publish policy rejects protected paths, while retaining ordinary source changes', () => {
  assert.deepEqual(changesFromStatus(' M src/work.ts\0?? test/check.test.ts\0'), ['src/work.ts', 'test/check.test.ts']);
  assert.deepEqual(changesFromStatus(' M .gitlab-ci.yml\0'), ['.gitlab-ci.yml']);
  for (const path of ['.env', '.claude/settings.json', 'AGENTS.md', '../private', 'token.pem']) {
    assert.throws(() => changesFromStatus('?? ' + path + '\0'));
  }
  assert.equal(redact('glpat-example-123 sk-ant-oat01-test Bearer token123'), '[скрыто] [скрыто] [скрыто]');
});

test('subprocess runner enforces deadline without logging child output', async () => {
  await assert.rejects(execute([process.execPath, '-e', 'setTimeout(()=>{}, 10000)'], { timeoutMs: 50 }), /timeout/i);
});

test('REST client scopes pagination to the board and honors Retry-After', async (t) => {
  const paths: string[] = [];
  t.mock.method(global, 'fetch', async (url: string) => {
    paths.push(url);
    if (paths.length === 1) return new Response('[]', { status: 429, headers: { 'Retry-After': '30' } });
    return Response.json([card, { ...card, board_id: 123 }]);
  });
  const kaiten = new Kaiten({ kaitenUrl: 'https://test.kaiten.ru/api/latest', kaitenToken: 'fixture' } as Config);
  await assert.rejects(kaiten.list(), (error) => error instanceof ApiError && error.status === 429 && error.retryMs === 30000);
  assert.deepEqual(await kaiten.list(), [card]);
  assert.deepEqual(paths, Array(2).fill('https://test.kaiten.ru/api/latest/cards?condition=1&board_id=10&relations=none&limit=100&offset=0'));
});

test('MR must belong to the expected project, branch and target', () => {
  const mr = { iid: 1, source_project_id: 100, target_project_id: 100, source_branch: run.branch,
    target_branch: 'main', state: 'opened', web_url: 'https://gitlab.example/repo/merge_requests/1', sha: 'a'.repeat(40) };
  assert.equal(matchingMr(mr, run.branch, { projectId: 100, target: 'main' }), true);
  assert.equal(matchingMr({ ...mr, source_project_id: 1 }, run.branch, { projectId: 100, target: 'main' }), false);
});

test('sandbox exposes only metadata of the folders above the workspace', () => {
  const profile = sandboxProfile('/bin/claude', '/u/me/cred', '/u/me/private/native', '/u/me/private/native/projects',
    '/u/me/private/native/projects/run', '/u/me/private/runs/1/workspace', '/u/me/private/runs/1/tmp', '/u/me/private/runs/1/settings');
  const lines = profile.split('\n');
  assert.ok(lines.includes('(allow file-read-metadata (literal "/u/me/private/runs/1") (literal "/u/me/private/runs") ' +
    '(literal "/u/me/private") (literal "/u/me") (literal "/u"))'));
  const writable = lines.filter((line) => line.startsWith('(allow file-write*')).join();
  assert.equal(writable, '(allow file-write* (subpath "/u/me/private/native") (subpath "/u/me/private/runs/1/workspace") (subpath "/u/me/private/runs/1/tmp"))');
});

test('answers are validated and risky actions need the matching words', () => {
  const answer = { reply: 'Да', code: '', actions: [], files: [] };
  assert.equal(parseAnswer(answer).reply, 'Да');
  for (const bad of [{ ...answer, reply: '' }, { ...answer, files: ['../x'] }, { ...answer, actions: [{ type: 'delete', value: '' }] }]) {
    assert.throws(() => parseAnswer(bad));
  }
  assert.equal(safeFile('Отчёт за год.xlsx'), true);
  assert.equal(safeFile('.env'), false);
  assert.equal(confirmed({ type: 'start', value: 'auto' }, 'Доведи сам до конца'), true);
  assert.equal(confirmed({ type: 'start', value: 'auto' }, 'Самое важное?'), false);
  assert.equal(confirmed({ type: 'move', value: 'Деплой' }, 'Выкатывай', columns.deploy), true);
  assert.equal(confirmed({ type: 'move', value: 'Деплой' }, 'Что думаешь?', columns.deploy), false);
  assert.equal(confirmed({ type: 'move', value: 'Ревью' }, 'Проверь', columns.review), true);
});