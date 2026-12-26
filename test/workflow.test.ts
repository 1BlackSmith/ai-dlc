import assert from 'node:assert/strict';
import test from 'node:test';
import { randomUUID } from 'node:crypto';
import { ApiError, GitLab, Kaiten, type MergeRequest } from '../src/api.js';
import { board, columns, configureBoard, type Config } from '../src/config.js';
import { revision, type Card, type Comment, type Run } from '../src/domain.js';
import { Orchestrator } from '../src/orchestrator.js';
import type { Action, Answer } from '../src/chat.js';
import { ClaudeError, Runtime } from '../src/runtime.js';
import { Store } from '../src/store.js';

configureBoard({ id: 10, spaceId: 1, columns: { ready: 11, work: 12, review: 13, test: 14, deploy: 15, done: 16 } });
const database = process.env.AGENT_TEST_DATABASE;
if (database && new URL(database).pathname !== '/agent_test') {
  throw new Error('Integration tests require a separate agent_test database');
}
const auth = { actorId: 92, authorized: new Set([92]), allowSharedKaitenActor: true };
const sha = 'a'.repeat(40);
const mergeSha = 'b'.repeat(40);
const example: Card = { id: 99, board_id: board.id, column_id: columns.ready, lane_id: 1, condition: 1,
  title: 'Добавить проверку', blocked: false, responsible_id: 92, last_moved_at: '2026-12-24T12:00:00Z' };
const layout = { columns: [['Бэклог', 9], ['Согласовано', 11], ['В работе', 12], ['Ревью', 13], ['Тестирование', 14], ['Деплой', 15], ['Готово', 16]]
  .map(([title, id]) => ({ id: id as number, title: title as string })), lanes: [{ id: 1, title: 'Обычная' }] };
const url = 'https://gitlab.example/team/project/-/merge_requests/1';

test('PostgreSQL fences an old worker and deduplicates runs, jobs, commands and notifications', { skip: !database }, async () => {
  const store = new Store(database!);
  await store.open();
  try {
    const run: Run = { id: randomUUID(), cardId: 555, stage: 'queued', mode: 'auto', revision: '1', authorizedBy: 95, context: '',
      version: 0, branch: 'ai/kaiten-555-test', counts: { executions: 0, ci: 0, review: 0, usd: 0 }, kind: 'initial' };
    await store.pool.query('TRUNCATE agent_runs, agent_commands, agent_chats RESTART IDENTITY CASCADE');
    const inserted = await Promise.all(Array.from({ length: 10 }, () => store.tx((db) => store.insert(db, run))));
    assert.equal(inserted.filter(Boolean).length, 1);
    await Promise.all(Array.from({ length: 10 }, () => store.tx(async (db) => {
      await store.command(db, 44, run.cardId);
      await store.enqueue(db, run, 'initial');
      await store.notify(db, run, 'start', { message: 'start' });
    })));
    assert.equal((await store.notices()).length, 1);
    assert.equal((await store.pool.query('SELECT comment_id FROM agent_commands')).rowCount, 1);
    const claims = await Promise.all(Array.from({ length: 8 }, () => store.claim()));
    const jobs = claims.filter((job) => job !== undefined);
    assert.equal(jobs.length, 1);
    const original = jobs[0]!;
    await store.fence(original);
    await store.recover();
    const newJob = (await store.claim())!;
    assert.equal(newJob.id, original.id);
    assert.equal(newJob.generation, original.generation + 1);
    await assert.rejects(store.fence(original), /lease lost/);
    await store.finish(newJob);
    assert.equal(await store.claim(), undefined);
  } finally {
    await store.close();
  }
});

test('auto mode merges, deploys, accepts rework in the same session and closes on archive', { skip: !database }, async () => {
  const config = { ...auth, databaseUrl: database!, kaitenUrl: 'https://example.kaiten.ru/api/latest',
    gitlabUrl: 'https://gitlab.example', target: 'main', projectId: 1, timeZone: 'UTC',
    maxCiFixes: 2, maxReviewFixes: 3, ciTimeoutMs: 10000, checks: [], setup: [],
    deployment: { environment: 'production', job: 'deploy', url: 'https://app.example/' },
  } as unknown as Config;
  const store = new Store(database!);
  await store.open();
  try {
    await store.pool.query('TRUNCATE agent_runs, agent_commands, agent_chats RESTART IDENTITY CASCADE');
    let card = { ...example };
    let created: MergeRequest | undefined;
    let comments: Comment[] = [];
    let pushes = 0;
    let stageReady = false;
    let siteReady = false;
    let accepted = 0;
    let moves = 0;
    const place = (column_id: number) => {
      moves++;
      card = { ...card, column_id, column_changed_at: 'c' + moves, last_moved_at: 'm' + moves };
      return card;
    };
    const sessions: string[] = [];
    const questions: string[] = [];
    const post = (text: string, author = 92, id = comments.length + 1) => {
      comments = [...comments, { id, text, author_id: author, created: new Date().toISOString() }];
    };
    const kaiten = Object.assign(new Kaiten(config), {
      list: async () => card.condition === 1 ? [card] : [], card: async () => card, checklist: async () => '[]', comments: async () => comments,
      layout: async () => layout,
      move: async (_id: number, _current: Card, column_id: number) => place(column_id),
      post: async (_id: number, text: string) => { post(text, 92); return comments.at(-1); },
    });
    const gitlab = Object.assign(new GitLab(config), {
      findMr: async (source: string) => created?.source_branch === source ? [created] : [],
      createMr: async (source: string, _title: string, description: string) => {
        created = { iid: (created?.iid ?? 0) + 1, detailed_merge_status: 'mergeable', state: 'opened', source_branch: source, target_branch: 'main', source_project_id: 1,
          target_project_id: 1, web_url: url, description, sha };
        return created;
      },
      mr: async () => created!,
      accept: async (_iid: number, actual: string) => {
        assert.equal(actual, sha);
        accepted++;
        created = { ...created!, state: 'merged', merge_commit_sha: mergeSha };
        return created;
      },
      mrPipeline: async () => ({ id: 22, sha, status: 'success', ref: created?.source_branch }),
      releasePipeline: async () => ({ id: 50, sha: mergeSha, status: 'running', ref: 'main' }),
      jobs: async () => [
        { id: 51, name: 'deploy', status: stageReady ? 'success' : 'manual', stage: 'deploy' },
      ],
      targetBranch: async () => ({ name: 'main', protected: true, commit: { id: mergeSha } }),
      assertDeployJob: async (actual: string) => assert.equal(actual, mergeSha),
      play: async (id: number) => { assert.equal(id, 51); stageReady = true; },
      deployments: async () => [{ status: 'success', sha: mergeSha, environment: { name: 'production' }, deployable: { id: 51 } }],
    });
    const runtime = Object.assign(new Runtime({ ...config, data: '/tmp' }), {
      initialize: async () => 'c'.repeat(40),
      checks: async () => assert.fail('tests run only in the GitLab pipeline'),
      reachable: async () => siteReady,
      develop: async (run: Run) => {
        sessions.push(run.id);
        return sessions.length === 1
          ? { outcome: 'needs_clarification', summary: 'Вопрос', questions: ['Какой сценарий?'], usd: 0.1 }
          : { outcome: 'implemented', summary: run.feedback, usd: 0.2 };
      },
      answer: async (_id: string, question: { comment: string }) => {
        questions.push(question.comment);
        return { reply: '', code: '', actions: [{ type: 'task', value: '' }], files: [], usd: 0.1 };
      },
      forget: async () => undefined,
      prepareCommit: async () => sha, deployChanges: async () => [],
      remoteHead: async (run: Run) => pushes && !run.branch.endsWith('-r2') ? sha : undefined,
      push: async () => {
        if (pushes) return;
        pushes++;
        throw new ApiError('GitLab', 503);
      },
    });
    const app = new Orchestrator(config, { store, kaiten, gitlab, runtime });
    app['installedAt'] = app['chatSince'] = new Date(Date.now() - 1000);
    app['project'] = { id: 1, http_url_to_repo: 'https://gitlab.example/team/project.git', web_url: url, archived: false };
    app['running'] = true;
    const stage = async () => (await store.latest(card.id))?.stage;
    const flush = async () => { for (let i = 0; i < 8; i++) await app['drainOutbox'](); };
    const talk = async () => { await app['converse'](); await app['talk']?.promise; await app['converse'](); };
    const process = async () => app['processJob']((await store.claim())!, new AbortController());
    post('/ai start auto', 777);
    await app['scan']();
    assert.equal(await stage(), undefined);
    post('/ai start auto');
    await app['scan']();
    await flush();
    await app['scan']();
    await app['scan']();
    await process();
    await flush();
    assert.equal(await stage(), 'clarification');
    assert.equal(await store.claim(), undefined);
    assert.equal(card.column_id, columns.work);
    await app['scan']();
    assert.equal(await stage(), 'clarification');
    post('Сценарий с повторным запросом.');
    await app['scan']();
    await talk();
    assert.match(comments.at(-1)!.text, /Ответ принят[^]*-reply\]$/);
    await app['scan']();
    assert.equal(questions.length, 1, 'the agent must not answer itself');
    await process();
    assert.equal((await store.latest(card.id))?.pendingSha, sha);
    await store.pool.query("UPDATE agent_jobs SET available_at=now() WHERE status='pending'");
    await process();
    await flush();
    assert.equal(await stage(), 'review');
    assert.equal(pushes, 1);
    assert.equal(new Set(sessions).size, 1);
    assert.equal(sessions.length, 2);
    await app['scan']();
    await flush();
    assert.equal(card.column_id, columns.test);
    await app['scan']();
    assert.equal(await stage(), 'merge');
    assert.equal(stageReady, false);
    await app['scan']();
    assert.equal(accepted, 1);
    await app['scan']();
    await flush();
    assert.equal(card.column_id, columns.deploy);
    await app['scan']();
    assert.equal(stageReady, true);
    await app['scan']();
    assert.equal(await stage(), 'deploy', 'the site must answer before the card is done');
    siteReady = true;
    await app['scan']();
    await flush();
    assert.equal(await stage(), 'done');
    assert.equal(card.column_id, columns.done);
    assert.equal(accepted, 1);
    assert.ok(comments.some((entry) => entry.text.includes('проверка в production')));

    post('Добавь пустой ввод.');
    await app['scan']();
    await talk();
    assert.equal(await stage(), 'queued', 'a plain remark starts the next round');
    await app['scan']();
    await flush();
    assert.equal(card.column_id, columns.work);
    await app['scan']();
    const second = (await store.latest(card.id))!;
    assert.equal(second.round, 2);
    assert.match(second.feedback ?? '', /пустой ввод/);
    await process();
    await flush();
    const reopened = (await store.latest(card.id))!;
    assert.equal(reopened.stage, 'review');
    assert.equal(reopened.mr?.iid, 2);
    assert.ok(reopened.branch.endsWith('-r2'));
    assert.equal(sessions.length, 3);
    assert.equal(new Set(sessions).size, 1);
    assert.equal((await store.pool.query('SELECT * FROM agent_executions')).rowCount, 3);
    card = { ...card, condition: 2 };
    await app['scan']();
    assert.equal(await stage(), 'closed');
    assert.equal((await store.active()).length, 0);
  } finally {
    await store.close();
  }
});

test('HITL merges only after the developer moves the card to deployment', async () => {
  const run = { id: randomUUID(), cardId: 99, stage: 'merge', mode: 'hitl', head: sha, pipeline: 22, mr: { iid: 1, url },
    revision: revision(example, '[]') } as Run;
  const mr = { iid: 1, state: 'opened', detailed_merge_status: 'mergeable' } as MergeRequest;
  let live: Card = { ...example, column_id: columns.test };
  let accepted = 0;
  const config = { ...auth, databaseUrl: 'postgres://unused', kaitenUrl: '', gitlabUrl: '', data: '/tmp' } as unknown as Config;
  const app = new Orchestrator(config, {
    kaiten: Object.assign(new Kaiten(config), { card: async () => live, checklist: async () => '[]' }),
    gitlab: Object.assign(new GitLab(config), {
      mrPipeline: async () => ({ id: 22, sha, status: 'success', ref: 'x' }), accept: async () => { accepted++; return mr; },
    }),
  });
  await app['merge'](run, live, mr);
  assert.equal(accepted, 0);
  live = { ...live, column_id: columns.deploy };
  await app['merge'](run, live, mr);
  assert.equal(accepted, 1);

  // Deployment files are never merged automatically and never published to an open deployment runner.
  let halted = '';
  let isProtected = false;
  Object.assign(app, { halt: async (_run: Run, _stage: string, why: string) => { halted = why; } });
  await app['merge']({ ...run, mode: 'auto', deployFiles: ['.gitlab-ci.yml'] }, live, mr);
  assert.equal(accepted, 1);
  assert.match(halted, /\.gitlab-ci\.yml/);
  Object.assign(app.config, { target: 'main', deployment: { environment: 'production', job: 'deploy' } });
  Object.assign(app.gitlab, { deployRunnerProtected: async () => isProtected });
  await assert.rejects(app['checkDeployFiles']({ ...run, mode: 'auto' }, ['Dockerfile']), /hitl/);
  await assert.rejects(app['checkDeployFiles'](run, ['.gitlab-ci.yml']), /Protected/);
  await app['checkDeployFiles'](run, ['Dockerfile']);
  isProtected = true;
  await app['checkDeployFiles'](run, ['.gitlab-ci.yml']);
  await app.store.pool.end();
});

test('plain comments are answered at any stage and move, edit and drive the card in HITL', { skip: !database }, async () => {
  const config = { ...auth, databaseUrl: database!, kaitenUrl: 'https://example.kaiten.ru', gitlabUrl: 'https://gitlab.example',
    target: 'main', projectId: 1, timeZone: 'UTC', dataFiles: [], maxReviewFixes: 3 } as unknown as Config;
  const store = new Store(database!);
  await store.open();
  try {
    await store.pool.query('TRUNCATE agent_runs, agent_commands, agent_chats RESTART IDENTITY CASCADE');
    let card: Card = { ...example, column_id: 9, description: 'Старое' };
    let comments: Comment[] = [];
    const attached: string[] = [];
    const say = (text: string) => {
      const created = new Date().toISOString();
      comments = [...comments, { id: comments.length + 1, text, author_id: 92, created }];
      card = { ...card, comment_last_added_at: created + comments.length };
    };
    let failures = 0;
    let outage: Error | undefined;
    let next: Partial<Answer> = {};
    const kaiten = Object.assign(new Kaiten(config), {
      list: async () => card.condition === 1 ? [card] : [], card: async () => card, checklist: async () => '[]', comments: async () => comments,
      layout: async () => layout,
      move: async (_id: number, _card: Card, column_id: number) => (card = { ...card, column_id, column_changed_at: String(comments.length) }),
      update: async (_id: number, fields: object) => {
        if (failures-- > 0) throw new ApiError('Kaiten', 503);
        return (card = { ...card, ...fields });
      },
      attach: async (_card: Card, comment: Comment, name: string) => {
        assert.match(comment.text, /-reply/);
        attached.push(name);
      },
      post: async (_id: number, text: string) => { say(text); return comments.at(-1); },
    });
    const runtime = Object.assign(new Runtime({ ...config, data: '/tmp' }), {
      answer: async () => {
        if (outage) throw outage;
        return { reply: '', code: '', actions: [], files: [], usd: 0, ...next };
      },
      product: async () => new Uint8Array([1]), forget: async () => undefined,
    });
    const app = new Orchestrator(config, { store, kaiten, runtime });
    app['installedAt'] = app['chatSince'] = new Date(Date.now() - 1000);
    app['project'] = { id: 1, http_url_to_repo: 'https://gitlab.example/x.git', web_url: '', archived: false };
    app['running'] = true;
    const ask = async (text: string, answer: Partial<Answer>) => {
      next = answer;
      say(text);
      const count = comments.length;
      await app['scan']();
      await app['converse']();
      await app['talk']?.promise;
      for (let i = 0; i < 3; i++) {
        await store.pool.query("UPDATE agent_chats SET available_at=now() WHERE status='ready'");
        await app['converse']();
      }
      return comments.slice(count).filter((item) => item.text.includes('-reply]')).map((item) => item.text).join('\n');
    };
    const act = (type: Action['type'], value = ''): Partial<Answer> => ({ actions: [{ type, value }] });
    const run = async () => (await store.latest(card.id))!;

    // A card in the backlog without a run still gets an answer and a file.
    assert.match(await ask('Покажи отчёт', { reply: 'Проверено 18 вопросов', files: ['отчёт.xlsx'] }), /18 вопросов/);
    assert.deepEqual(attached, ['отчёт.xlsx']);
    assert.equal(await store.latest(card.id), undefined);

    // Kaiten rejects comments over 4096 characters.
    const long = comments.length;
    await ask('Подробно', { reply: 'Строка отчёта.\n'.repeat(500) });
    assert.equal(comments.slice(long + 1).length, 2);
    assert.ok(comments.every((item) => item.text.length <= 4096));

    failures = 1;
    assert.match(await ask('Срок до пятницы', act('due_date', '2026-12-26')), /26\.12\.2026/);
    assert.equal(card.due_date, '2026-12-26');

    // An outage of Claude keeps the request: it is answered later without a new comment.
    outage = new ClaudeError('истёк вход в Claude', 'login');
    assert.equal(await ask('Подготовь спецификацию', { reply: 'Спецификация готова' }), '');
    assert.match(comments.at(-1)!.text, /истёк вход[^]*повторю сам/);
    outage = undefined;
    await store.pool.query("UPDATE agent_chats SET available_at=now() WHERE status='pending'");
    for (let i = 0; i < 2; i++) {
      await app['converse']();
      await app['talk']?.promise;
    }
    assert.match(comments.at(-1)!.text, /Спецификация готова/);

    // Text read from the web or the card cannot start production work without the person's own words.
    assert.match(await ask('Что скажешь о задаче?', act('start', 'auto')), /Не стал/);
    assert.match(await ask('Как дела?', act('move', 'Деплой')), /Не стал/);
    assert.equal(card.column_id, 9);
    assert.equal(await store.latest(card.id), undefined);

    assert.match(await ask('Начинай', act('start', 'hitl')), /В работе/);
    assert.equal((await run()).stage, 'queued');
    assert.equal(card.column_id, columns.work);
    // Development does not start while a comment has no answer yet.
    assert.equal(await store.talking(card.id), false);
    say('Сначала спецификация');
    await app['scan']();
    assert.equal(await store.talking(card.id), true);
    assert.equal(await store.claim(), undefined);
    next = act('pause');
    await app['converse']();
    await app['talk']?.promise;
    await app['converse']();
    assert.equal((await run()).stage, 'paused');
    await ask('Согласовано, делай', act('resume'));
    assert.equal((await run()).stage, 'queued');
    await ask('Учти пустой ввод', act('task'));
    assert.match((await run()).feedback ?? '', /пустой ввод/);

    // Editing requirements on request keeps the run going.
    await ask('Обнови описание', act('description', 'Новое'));
    await app['scan']();
    assert.equal((await run()).stage, 'queued');
    assert.match((await run()).context, /Новое/);

    // A note during coding stops the current turn and queues the same session.
    const job = (await store.claim())!;
    await store.tx(async (db) => store.write(db, await run(), { ...await run(), stage: 'work' }));
    const abort = new AbortController();
    app['worker'] = { runId: (await run()).id, abort, promise: Promise.resolve() };
    await ask('И ещё длинный ввод', act('task'));
    assert.equal(abort.signal.aborted, true);
    assert.equal(await store.owns(job), false);
    assert.equal((await run()).stage, 'queued');
    assert.match((await run()).feedback ?? '', /пустой ввод[^]*длинный ввод/);
    app['worker'] = undefined;

    await ask('Подожди', act('pause'));
    assert.equal((await run()).stage, 'paused');
    await ask('Давай дальше', act('resume'));
    assert.equal((await run()).stage, 'queued');
    await ask('Дальше сам', act('start', 'auto'));
    assert.equal((await run()).mode, 'auto');
    await ask('Выкатывай', act('move', 'Деплой'));
    assert.equal(card.column_id, columns.deploy);
  } finally {
    await store.close();
  }
});