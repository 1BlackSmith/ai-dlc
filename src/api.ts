import { parse } from 'yaml';
import { board, type Config, type Deployment as DeploymentProfile } from './config.js';
import { onBoard, type Card, type CardFile, type Comment } from './domain.js';

export class ApiError extends Error {
  constructor(readonly service: string, readonly status: number, readonly retryMs?: number) {
    super(service + ' HTTP ' + status);
  }
}

async function request<T>(service: string, base: string, headers: HeadersInit, path: string, method = 'GET', body?: object,
  read: (response: Response) => Promise<unknown> = (response) => response.json()): Promise<T> {
  const form = body instanceof FormData;
  let response: Response;
  try {
    response = await fetch(base + path, {
      method,
      redirect: 'error',
      headers: { ...headers, Accept: 'application/json', ...(form ? {} : { 'Content-Type': 'application/json' }) },
      body: form ? body : body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(form ? 120000 : 15000),
    });
  } catch {
    throw new ApiError(service, 503);
  }
  if (!response.ok) {
    const retry = response.headers.get('retry-after');
    const ms = retry == null ? undefined : /^\d+$/.test(retry) ? Number(retry) * 1000 : Date.parse(retry) - Date.now();
    throw new ApiError(service, response.status, ms !== undefined && Number.isFinite(ms) ? Math.max(0, ms) : undefined);
  }
  if (response.status === 204) return undefined as T;
  return read(response) as Promise<T>;
}

async function pages<T>(load: (page: number) => Promise<T[]>, maxPages = 50): Promise<T[]> {
  const output: T[] = [];
  for (let page = 0; page < maxPages; page++) {
    const response = await load(page);
    if (!Array.isArray(response)) throw new Error('Unexpected paginated API response');
    output.push(...response);
    if (response.length < 100) return output;
  }
  throw new Error('API pagination limit exceeded');
}

export class Kaiten {
  constructor(private readonly config: Config) {}

  private call<T>(path: string, method?: string, body?: object) {
    return request<T>('Kaiten', this.config.kaitenUrl, { Authorization: 'Bearer ' + this.config.kaitenToken }, path, method, body);
  }

  async assertAccess() {
    const user = await this.call<{ id: number }>('/users/current');
    if (user.id !== this.config.actorId) throw new Error('Kaiten token belongs to a different user');
    const boards = await this.call<Array<{ id: number }>>('/spaces/' + board.spaceId + '/boards');
    if (!boards.some((item) => item.id === board.id)) throw new Error('Configured Kaiten board was not found');
  }

  async list() {
    const values = await pages((page) => this.call<Card[]>('/cards?condition=1&board_id=' + board.id + '&relations=none&limit=100&offset=' + page * 100));
    return values.filter(onBoard);
  }

  card(id: number) {
    return this.call<Card>('/cards/' + id);
  }

  comments(id: number) {
    // The current REST resource returns the card's complete comment array.
    return this.call<Comment[]>('/cards/' + id + '/comments');
  }

  async checklist(card: Card): Promise<string> {
    const values = [];
    // Kaiten stops embedding checklists into the card in 2027.
    for (const entry of await this.call<Array<{ id: number; name?: string }>>('/cards/' + card.id + '/checklists')) {
      if (!Number.isSafeInteger(entry.id)) continue;
      const data = await this.call<{ name?: string; items?: Array<{ text?: string }> }>('/cards/' + card.id + '/checklists/' + entry.id);
      values.push([data.name ?? entry.name ?? '', (data.items ?? []).map((item) => item.text ?? '')]);
    }
    return JSON.stringify(values);
  }

  post(id: number, text: string) {
    return this.call<Comment>('/cards/' + id + '/comments', 'POST', { text, format: 'markdown' });
  }

  move(id: number, card: Card, column: number) {
    // Keep board_id out of the PATCH: an intervening move cannot pull a card back from another board.
    return this.call<Card>('/cards/' + id, 'PATCH', { column_id: column, lane_id: card.lane_id });
  }

  layout() {
    return this.call<{ columns: Array<{ id: number; title: string }>; lanes: Array<{ id: number; title: string }> }>('/boards/' + board.id);
  }

  update(id: number, fields: Partial<Record<'title' | 'description' | 'size_text' | 'due_date' | 'due_date_time_present' | 'asap' | 'lane_id' | 'blocked' | 'condition', unknown>>) {
    return this.call<Card>('/cards/' + id, 'PATCH', fields);
  }

  block(id: number, reason: string) {
    return this.call('/cards/' + id + '/blockers', 'POST', { reason });
  }

  addTag(id: number, name: string) {
    return this.call('/cards/' + id + '/tags', 'POST', { name });
  }

  async removeTag(card: Card, name: string) {
    const tag = card.tags?.find((item) => item.name.toLowerCase() === name.toLowerCase());
    if (!tag) return false;
    await this.call('/cards/' + card.id + '/tags/' + tag.id, 'DELETE');
    return true;
  }

  /** Restricted files open only through a short-lived signed address, never through a public link. */
  attach(card: Card, comment: Comment, name: string, content: Uint8Array<ArrayBuffer>) {
    if (!card.uid || !comment.uid) throw new Error('Kaiten не вернул UID комментария');
    const form = new FormData();
    form.append('file', new Blob([content]), name);
    return this.call('/cards/' + card.uid + '/comments/' + comment.uid + '/files', 'POST', form);
  }

  async download(card: Card, file: CardFile, maxBytes: number): Promise<Uint8Array> {
    // A restricted file belongs to the card or to one of its comments; its API path says which.
    const path = /^\/api\/(?:v1|latest)(\/cards\/[\w/-]+)$/.exec(file.url)?.[1] ?? '/cards/' + card.uid + '/files/' + file.id;
    const address = file.type === 11 ? (await this.call<{ url: string }>(path)).url : file.url;
    if (new URL(address).protocol !== 'https:') throw new Error('Вложение доступно не по HTTPS');
    const response = await fetch(address, { signal: AbortSignal.timeout(120000) });
    if (!response.ok || !response.body) throw new ApiError('Kaiten files', response.status);
    const chunks: Uint8Array[] = [];
    let size = 0;
    for await (const chunk of response.body as unknown as AsyncIterable<Uint8Array>) {
      size += chunk.length;
      if (size > maxBytes) throw new Error('Вложение слишком большое');
      chunks.push(chunk);
    }
    return Buffer.concat(chunks);
  }
}

export interface MergeRequest {
  iid: number;
  state: string;
  source_branch: string;
  target_branch: string;
  source_project_id: number;
  target_project_id: number;
  web_url: string;
  description?: string;
  sha: string;
  merge_commit_sha?: string | null;
  squash_commit_sha?: string | null;
  detailed_merge_status?: string;
  has_conflicts?: boolean;
}

export interface Pipeline { id: number; sha: string; status: string; ref: string; source?: string }
export interface CiJob { id: number; name: string; status: string; failure_reason?: string; web_url?: string; stage?: string }
export interface GitProject { id: number; http_url_to_repo: string; web_url: string; archived: boolean }
type Deployment = {
  status: string; sha: string; environment?: { name: string }; deployable?: { id: number };
};

export class GitLab {
  private readonly base: string;
  private readonly project: string;

  constructor(private readonly config: Config) {
    this.base = config.gitlabUrl + '/api/v4';
    this.project = '/projects/' + config.projectId;
  }

  private call<T>(path: string, method?: string, body?: object) {
    return request<T>('GitLab', this.base, { 'PRIVATE-TOKEN': this.config.gitlabToken }, path, method, body);
  }

  async projectInfo(): Promise<GitProject> {
    const value = await this.call<GitProject>(this.project);
    const clone = new URL(value.http_url_to_repo);
    if (value.id !== this.config.projectId || value.archived || clone.origin !== new URL(this.config.gitlabUrl).origin ||
        clone.protocol !== 'https:' || clone.username || clone.password || clone.search || clone.hash || !clone.pathname.endsWith('.git')) {
      throw new Error('GitLab project or HTTPS clone URL mismatch');
    }
    const branch = await this.targetBranch();
    if (branch.name !== this.config.target || !branch.protected) throw new Error('GitLab target branch must be protected');
    return value;
  }

  targetBranch() {
    return this.call<{ name: string; protected: boolean; commit: { id: string } }>(
      this.project + '/repository/branches/' + encodeURIComponent(this.config.target));
  }

  mr(iid: number) {
    return this.call<MergeRequest>(this.project + '/merge_requests/' + iid);
  }

  async findMr(source: string) {
    return this.call<MergeRequest[]>(this.project + '/merge_requests?source_branch=' + encodeURIComponent(source) +
      '&target_branch=' + encodeURIComponent(this.config.target) + '&scope=all&per_page=100');
  }

  createMr(source: string, title: string, description: string) {
    return this.call<MergeRequest>(this.project + '/merge_requests', 'POST', {
      source_branch: source, target_branch: this.config.target, title, description, remove_source_branch: false,
    });
  }

  /** GitLab rejects the merge with 409 if the branch is no longer at the verified SHA. */
  accept(iid: number, sha: string) {
    return this.call<MergeRequest>(this.project + '/merge_requests/' + iid + '/merge', 'PUT', {
      sha, should_remove_source_branch: false,
    });
  }

  trace(job: number) {
    return request<string>('GitLab', this.base, { 'PRIVATE-TOKEN': this.config.gitlabToken },
      this.project + '/jobs/' + job + '/trace', 'GET', undefined, (response) => response.text());
  }

  async mrPipeline(iid: number, sha: string) {
    const pipelines = await this.call<Pipeline[]>(this.project + '/merge_requests/' + iid + '/pipelines?per_page=100');
    return pipelines.filter((item) => item.sha === sha).sort((a, b) => b.id - a.id)[0];
  }

  async releasePipeline(sha: string) {
    const pipelines = await this.call<Pipeline[]>(this.project + '/pipelines?sha=' + encodeURIComponent(sha) +
      '&ref=' + encodeURIComponent(this.config.target) + '&per_page=100');
    return pipelines.filter((item) => item.sha === sha && item.ref === this.config.target && item.source === 'push')
      .sort((a, b) => b.id - a.id)[0];
  }

  jobs(id: number) {
    return pages((page) => this.call<CiJob[]>(this.project + '/pipelines/' + id + '/jobs?per_page=100&page=' + (page + 1)));
  }

  /** True if branch pipelines cannot use the runners that deploy. */
  async deployRunnerProtected(branch: string, job: string): Promise<boolean> {
    const lint = await this.call<{ valid: boolean; merged_yaml?: string }>(this.project + '/ci/lint?content_ref=' + encodeURIComponent(branch));
    const tags: unknown = lint.valid && lint.merged_yaml ? parse(lint.merged_yaml)?.[job]?.tags : undefined;
    if (!Array.isArray(tags) || !tags.length) return false;
    const runners = await pages((page) => this.call<Array<{ id: number }>>(this.project + '/runners?per_page=100&page=' + (page + 1)));
    const details = await Promise.all(runners.map((item) => this.call<{ tag_list: string[]; access_level: string }>('/runners/' + item.id)));
    const deploying = details.filter((item) => tags.every((tag) => item.tag_list.includes(tag)));
    return deploying.length > 0 && deploying.every((item) => item.access_level === 'ref_protected');
  }

  async assertDeployJob(sha: string, profile: DeploymentProfile) {
    const response = await this.call<{ valid: boolean; merged_yaml?: string }>(
      this.project + '/ci/lint?content_ref=' + encodeURIComponent(sha));
    const config = response.valid && response.merged_yaml ? parse(response.merged_yaml) : null;
    const job = config?.[profile.job];
    const environment = typeof job?.environment === 'string' ? job.environment : job?.environment?.name;
    if (job?.stage !== 'deploy' || environment !== profile.environment || (profile.verifyJob && !config?.[profile.verifyJob])) {
      throw new Error('CI-конфигурация SHA не подтверждает deploy job разрешённой среды');
    }
  }

  play(id: number) {
    return this.call<CiJob>(this.project + '/jobs/' + id + '/play', 'POST');
  }

  deployments(environment: string) {
    return this.call<Deployment[]>(this.project + '/deployments?environment=' + encodeURIComponent(environment) +
      '&order_by=id&sort=desc&per_page=100');
  }
}

export function matchingMr(mr: MergeRequest, branch: string, config: Pick<Config, 'projectId' | 'target'>): boolean {
  return mr.source_branch === branch && mr.target_branch === config.target &&
    mr.source_project_id === config.projectId && mr.target_project_id === config.projectId;
}