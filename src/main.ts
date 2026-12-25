import 'reflect-metadata';
import { Controller, Get, Inject, Module, Res } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { loadConfig } from './config.js';
import { Orchestrator } from './orchestrator.js';

const service = Symbol('orchestrator');
@Controller()
class Endpoints {
  constructor(@Inject(service) private readonly app: Orchestrator) {}

  @Get('/health/live')
  live() { return { status: 'ok' }; }

  @Get('/health/ready')
  async ready(@Res() response: { status: (code: number) => { json: (body: object) => void } }) {
    const ready = await this.app.isReady();
    response.status(ready ? 200 : 503).json({ status: ready ? 'ready' : 'unavailable' });
  }

}

async function main() {
  const config = loadConfig();
  const orchestrator = new Orchestrator(config);
  @Module({ controllers: [Endpoints], providers: [{ provide: service, useValue: orchestrator }] })
  class AppModule {}
  const api = await NestFactory.create(AppModule, { logger: false, bodyParser: false, abortOnError: false });
  await api.listen(config.port, '127.0.0.1');
  try {
    await orchestrator.start();
  } catch (error) {
    await api.close();
    throw error;
  }
  let closing = false;
  const close = async () => {
    if (closing) return;
    closing = true;
    try {
      await api.close();
      await orchestrator.close();
    } catch {
      process.exitCode = 1;
    }
  };
  process.on('SIGTERM', () => { void close(); });
  process.on('SIGINT', () => { void close(); });
}

void main().catch((error: unknown) => {
  const message = error instanceof Error ? error.message : 'Unknown startup failure';
  console.error(JSON.stringify({ event: 'startup_failed', error: message.replace(/https?:\/\/\S+/g, '[url]') }));
  process.exitCode = 1;
});