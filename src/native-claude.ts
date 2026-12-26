import { lstat, mkdir, readFile, readlink, realpath, rm, symlink, writeFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import type { Argv } from './config.js';

const sandbox = '/usr/bin/sandbox-exec';
export const nativeClaudeProxyPort = 53128;

async function info(path: string) {
  return lstat(path).catch((error: NodeJS.ErrnoException) => {
    if (error.code !== 'ENOENT') throw error;
    return undefined;
  });
}

async function privateDirectory(path: string) {
  await mkdir(path, { mode: 0o700, recursive: true });
  const stat = await lstat(path);
  if (!stat.isDirectory() || stat.uid !== process.getuid?.() || (stat.mode & 0o077)) {
    throw new Error('Expected owner-only directory: ' + path);
  }
}

export function sandboxProfile(binary: string, credential: string, home: string, projects: string, project: string, workspace: string, tmp: string, settings: string) {
  const sub = (path: string) => '(subpath ' + JSON.stringify(path) + ')';
  const literal = (path: string) => '(literal ' + JSON.stringify(path) + ')';
  // Claude Code resolves every parent of an edited file and refuses the edit if it cannot stat one of them.
  const parents: string[] = [];
  for (let path = dirname(workspace); path !== dirname(path); path = dirname(path)) parents.push(path);
  return [
    '(version 1)',
    '(allow default)',
    '(deny file-read* ' + ['/Users', '/Volumes', '/private/tmp', '/private/var/folders', '/private/var/root'].map(sub).join(' ') + ')',
    '(deny file-write*)',
    '(deny network*)',
    // Claude Code starts its own binary again as ripgrep. The child stays in this sandbox and may run nothing else.
    '(deny process-exec)',
    '(allow process-exec ' + literal(binary) + ')',
    '(allow network-outbound (remote tcp "localhost:' + nativeClaudeProxyPort + '"))',
    '(allow file-read* ' + [literal(binary), literal(credential), literal(settings), sub(home), sub(workspace), sub(tmp)].join(' ') + ')',
    '(allow file-read-metadata ' + parents.map(literal).join(' ') + ')',
    '(allow file-write* ' + [sub(home), sub(workspace), sub(tmp)].join(' ') + ')',
    '(deny file-read* file-write* ' + sub(projects) + ')',
    '(allow file-read-data file-read-metadata ' + literal(projects) + ')',
    '(allow file-read* file-write* ' + sub(project) + ')',
  ].join('\n');
}

export class NativeClaude {
  private readonly home: string;
  private readonly configDir: string;
  private readonly projects: string;
  private readonly existingCredential = join(homedir(), '.claude', '.credentials.json');
  private binary?: string;

  constructor(private readonly executable: string, storage: string) {
    this.home = join(dirname(storage), 'native-claude');
    this.configDir = join(this.home, '.claude');
    this.projects = join(this.configDir, 'projects');
  }

  private projectDir(workspace: string) {
    return join(this.projects, workspace.replace(/[^a-zA-Z0-9]/g, '-'));
  }

  async setup() {
    this.binary = await realpath(this.executable);
    for (const dir of [this.home, this.configDir, this.projects]) await privateDirectory(dir);
    const credential = join(this.configDir, '.credentials.json');
    if (!await info(credential)) {
      const current = await lstat(this.existingCredential);
      if (!current.isFile() || current.uid !== process.getuid?.() || (current.mode & 0o077)) {
        throw new Error('Existing Claude Code subscription credentials must be an owner-only file');
      }
      await symlink(this.existingCredential, credential);
    }
    const local = await lstat(credential);
    if (local.isSymbolicLink()) {
      if (await readlink(credential) !== this.existingCredential) throw new Error('Unexpected Claude credential source');
      const current = await lstat(this.existingCredential);
      if (!current.isFile() || current.uid !== process.getuid?.() || (current.mode & 0o077)) {
        throw new Error('Existing Claude Code subscription credentials must be an owner-only file');
      }
    } else if (!local.isFile() || local.uid !== process.getuid?.() || (local.mode & 0o077)) {
      throw new Error('Native Claude credentials must be an owner-only file');
    }
  }

  /** Milliseconds until the subscription sign-in expires. */
  async loginLeft(now = Date.now()) {
    const stored = JSON.parse(await readFile(join(this.configDir, '.credentials.json'), 'utf8'));
    const expiresAt = Number(stored?.claudeAiOauth?.expiresAt);
    return Number.isFinite(expiresAt) && expiresAt > 0 ? expiresAt - now : Infinity;
  }

  /**
   * The sandbox must not write the owner's credentials, so Claude Code cannot renew the sign-in there.
   * One short turn without tools outside the sandbox lets Claude Code renew and store it itself.
   */
  loginTurn(): Argv {
    if (!this.binary) throw new Error('Native Claude Code is not initialized');
    return [this.binary, '-p', '--output-format', 'json', '--safe-mode', '--tools', '', '--strict-mcp-config',
      '--mcp-config', '{"mcpServers":{}}', '--setting-sources', '', '--no-session-persistence', '--model', 'haiku', 'ok'];
  }

  async prepare(workspace: string) {
    if (!this.binary) throw new Error('Native Claude Code is not initialized');
    const cwd = await realpath(workspace);
    const project = this.projectDir(cwd);
    const tmp = join(dirname(cwd), 'native-tmp');
    await privateDirectory(project);
    await privateDirectory(tmp);
    const settings = join(dirname(cwd), 'native-claude-settings.json');
    const deny = [this.home + '/**', tmp + '/**', this.existingCredential, settings, '/private/var/**', '/etc/**', '/dev/**']
      .flatMap((path) => ['Read', 'Grep', 'Glob', 'Edit', 'Write'].map((tool) => tool + '(/' + path + ')'));
    await writeFile(settings, JSON.stringify({ permissions: { deny } }), { mode: 0o600 });
    const profile = join(dirname(cwd), 'native-claude.sb');
    await writeFile(profile, sandboxProfile(this.binary, this.existingCredential, this.home, this.projects, project, cwd, tmp, settings),
      { mode: 0o600 });
    const proxy = 'http://127.0.0.1:' + nativeClaudeProxyPort;
    return {
      argv: [sandbox, '-f', profile, this.binary] satisfies Argv,
      cwd,
      settings,
      env: {
        PATH: '/usr/bin:/bin',
        HOME: this.home,
        CLAUDE_CONFIG_DIR: this.configDir,
        TMPDIR: tmp + '/',
        CLAUDE_CODE_TMPDIR: tmp,
        HTTP_PROXY: proxy,
        HTTPS_PROXY: proxy,
        DISABLE_TELEMETRY: '1',
        DISABLE_NONESSENTIAL_MODEL_CALLS: '1',
        DISABLE_AUTOUPDATER: '1',
        CLAUDE_CODE_DISABLE_AUTO_MEMORY: '1',
      },
    };
  }

  async session(workspace: string, id: string) {
    const path = join(this.projectDir(await realpath(workspace)), id + '.jsonl');
    const stat = await info(path);
    return stat?.isFile() && stat.size > 0 ? path : undefined;
  }

  async removeProject(workspace: string) {
    const canonical = await realpath(workspace).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') throw error;
      return workspace;
    });
    const project = this.projectDir(canonical);
    await rm(project, { recursive: true, force: true });
  }
}