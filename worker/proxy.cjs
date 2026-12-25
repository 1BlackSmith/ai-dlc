'use strict';
const http = require('node:http');
const net = require('node:net');
const allowed = new Set(['api.anthropic.com:443', 'claude.ai:443', 'platform.claude.com:443',
  'registry.npmjs.org:443', 'registry.yarnpkg.com:443']);

const proxy = http.createServer({ requestTimeout: 10000 }, (_request, response) => {
  response.writeHead(403).end();
});
proxy.on('connect', (request, client, head) => {
  client.on('error', () => client.destroy());
  if (!allowed.has(request.url)) { client.end('HTTP/1.1 403 Forbidden\r\n\r\n'); return; }
  const upstream = net.connect(443, request.url.slice(0, -4));
  upstream.setTimeout(120000, () => upstream.destroy());
  upstream.once('connect', () => {
    client.write('HTTP/1.1 200 Connection Established\r\n\r\n');
    if (head.length) upstream.write(head);
    client.pipe(upstream).pipe(client);
  });
  upstream.on('error', () => client.destroy());
  upstream.on('close', () => client.destroy());
  client.on('close', () => upstream.destroy());
});
proxy.listen(3128, '0.0.0.0');