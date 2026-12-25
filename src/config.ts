import { readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { isAbsolute, join, resolve } from 'node:path';

/** The only board the service may touch. Filled once from the private configuration. */
export const board = { id: 0, spaceId: 0 };
export const columns = { ready: 0, work: 0, review: 0, test: 0, deploy: 0, done: 0 };

export function configureBoard(value: any) {
  board.id = integer(value?.id, 'board.id');
  board.spaceId = integer(value?.spaceId, 'board.spaceId');
  for (const name of Object.keys(columns) as Array<keyof typeof columns>) {
    columns[name] = integer(value?.columns?.[name], 'board.columns.' + name);
  }
  if (new Set(Object.values(columns)).size !== Object.keys(columns).length) throw new Error('Board columns must be different');
}

export type Argv = [string, ...string[]];
export interface Deployment {
  environment: string;
  job: string;
  verifyJob?: string;
  url?: string;
}
export interface Config {
  databaseUrl: string;
  kaitenUrl: string;
  kaitenToken: string;
  gitlabUrl: string;
  gitlabToken: string;
  actorId: number;
  allowSharedKaitenActor?: boolean;
  authorized: Set<number>;
  projectId: number;
  target: string;
  data: string;
  checksImage: string;
  checks: Argv[];
  setup: Argv[];
  deployment?: Deployment;
  claudeExecutable: string;
  model?: string;
  pollMs: number;
  timeoutMs: number;
  maxCiFixes: number;
  maxReviewFixes: number;
  timeZone: string;
  analysisImage?: string;
  dataFiles: string[];
  ciTimeoutMs: number;
  port: number;
}

function string(value: unknown, name: string): string {
  if (typeof value !== 'string' || !value.trim()) throw new Error('Invalid configuration: ' + name);
  return value;
}

function integer(value: unknown, name: string, min = 1, max = Number.MAX_SAFE_INTEGER): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min || value > max) {
    throw new Error('Invalid configuration: ' + name);
  }
  return value;
}

function https(value: unknown, name: string): string {
  const url = new URL(string(value, name));
  if (url.protocol !== 'https:' || url.username || url.password || url.search || url.hash) {
    throw new Error('HTTPS URL required: ' + name);
  }
  return url.href.replace(/\/$/, '');
}

function profile(value: unknown, name: string): Argv[] {
  if (!Array.isArray(value)) throw new Error('Invalid command profile: ' + name);
  return value.map((row) => {
    if (!Array.isArray(row) || !row.length || !row.every((part) => typeof part === 'string' && part.length && !part.includes('\0'))) {
      throw new Error('Invalid argv in ' + name);
    }
    return row as Argv;
  });
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  const config = JSON.parse(readFileSync(env.CONFIG_FILE ?? 'config.json', 'utf8'));
  configureBoard(config.board);
  const configPath = (key: string) => {
    const value = string(env[key], key);
    if (!isAbsolute(value)) throw new Error('Absolute path required: ' + key);
    return resolve(value);
  };
  const target = string(config.target, 'target');
  if (!/^[A-Za-z0-9][A-Za-z0-9_/-]*$/.test(target) || target.split('/').some((part) => !part)) {
    throw new Error('Invalid Git target branch');
  }
  if (!Array.isArray(config.authorizedUserIds) || !config.authorizedUserIds.length) {
    throw new Error('Configure at least one authorized Kaiten author');
  }
  const actorId = integer(config.actorId, 'actorId');
  const authorized = new Set<number>(config.authorizedUserIds.map((id: unknown) => integer(id, 'authorizedUserIds')));
  const allowSharedKaitenActor = config.allowSharedKaitenActor === true;
  if (authorized.has(actorId) && !allowSharedKaitenActor) throw new Error('Use a dedicated Kaiten bot account');
  if (allowSharedKaitenActor && (authorized.size !== 1 || !authorized.has(actorId))) {
    throw new Error('Shared Kaiten account mode requires a single author matching the API user');
  }
  let deployment: Deployment | undefined;
  if (config.deployment != null) {
    const environment = string(config.deployment.environment, 'deployment.environment');
    if (!/^(production|staging|test|review)([-/][a-z0-9-]+)?$/.test(environment)) {
      throw new Error('Invalid deployment environment');
    }
    const job = string(config.deployment.job, 'deployment.job');
    const verifyJob = config.deployment.verifyJob == null ? undefined : string(config.deployment.verifyJob, 'deployment.verifyJob');
    const url = config.deployment.url == null ? undefined : https(config.deployment.url, 'deployment.url') + (String(config.deployment.url).endsWith('/') ? '/' : '');
    if (job === verifyJob) throw new Error('Deployment and verification must be different CI jobs');
    deployment = { environment, job, verifyJob, url };
  }
  const dataFiles = (Array.isArray(config.dataFiles ?? []) ? config.dataFiles ?? [] : [undefined]).map((value: unknown) => {
    const path = string(value, 'dataFiles');
    if (!isAbsolute(path)) throw new Error('Absolute path required: dataFiles');
    return resolve(path);
  });
  return {
    databaseUrl: string(env.DATABASE_URL, 'DATABASE_URL'),
    kaitenUrl: https(env.KAITEN_BASE_URL, 'KAITEN_BASE_URL'),
    kaitenToken: string(env.KAITEN_API_TOKEN, 'KAITEN_API_TOKEN'),
    gitlabUrl: https(env.GITLAB_BASE_URL, 'GITLAB_BASE_URL'),
    gitlabToken: string(env.GITLAB_API_TOKEN, 'GITLAB_API_TOKEN'),
    actorId,
    allowSharedKaitenActor,
    authorized,
    projectId: integer(config.projectId, 'projectId'),
    target,
    data: configPath('WORKSPACES_ROOT'),
    claudeExecutable: env.CLAUDE_BIN === undefined ? join(homedir(), '.local/bin/claude') : configPath('CLAUDE_BIN'),
    checksImage: string(config.checksImage, 'checksImage'),
    checks: profile(config.requiredChecks ?? [], 'requiredChecks'),
    setup: profile(config.setupCommands ?? [], 'setupCommands'),
    deployment,
    model: env.CLAUDE_MODEL,
    pollMs: integer(config.pollSeconds ?? 30, 'pollSeconds', 10, 300) * 1000,
    timeoutMs: integer(config.executionMinutes ?? 30, 'executionMinutes', 1, 60) * 60000,
    maxCiFixes: integer(config.maxCiFixes ?? 2, 'maxCiFixes', 0, 5),
    maxReviewFixes: integer(config.maxReviewFixes ?? 3, 'maxReviewFixes', 0, 5),
    timeZone: new Intl.DateTimeFormat('ru', { timeZone: config.timeZone ?? 'UTC' }).resolvedOptions().timeZone,
    analysisImage: config.analysisImage == null ? undefined : string(config.analysisImage, 'analysisImage'),
    dataFiles,
    ciTimeoutMs: integer(config.ciStartupMinutes ?? 15, 'ciStartupMinutes', 1, 60) * 60000,
    port: integer(Number(env.PORT ?? 3390), 'PORT', 1024, 65535),
  };
}