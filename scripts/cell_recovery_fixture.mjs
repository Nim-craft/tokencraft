// A fal-shaped supplier that counts paid calls, behind the maintained fal connector.
import { once } from 'node:events';
import { rename, readFile, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { fal } from '../plugins/providers/inference/fal/provider.mjs';
import { queueServer, readJson, send } from '../plugins/providers/inference/fal/queue.mjs';

const png = await readFile('fixture.png');
const paid = {};
const refused = [];
const jobs = new Map();
let origin;

const supplier = createServer(async (request, response) => {
  const { pathname } = new URL(request.url, origin);
  if (pathname === '/stats') return send(response, 200, { paid, refused });
  if (pathname === '/finish-held') {
    for (const job of jobs.values()) job.held = false;
    return send(response, 200, {});
  }
  if (pathname === '/artifact') return response.writeHead(200, { 'content-type': 'image/png' }).end(png);
  if (pathname === '/fal-ai/flux/dev' && request.method === 'POST') {
    const { prompt } = await readJson(request);
    paid[prompt] = (paid[prompt] ?? 0) + 1;
    const id = `fixture-${jobs.size + 1}`;
    jobs.set(id, { held: prompt === 'running' });
    return send(response, 200, { request_id: id });
  }
  const found = /^\/fal-ai\/flux\/requests\/(fixture-\d+)(\/status)?$/.exec(pathname);
  const job = found && jobs.get(found[1]);
  if (!job) return send(response, 404, {});
  if (found[2]) return send(response, 200, { status: job.held ? 'IN_PROGRESS' : 'COMPLETED' });
  return send(response, 200, { images: [{ url: `${origin}/artifact` }] });
});

async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return `http://127.0.0.1:${server.address().port}`;
}

origin = await listen(supplier);
const connector = await queueServer({
  state: 'connector-state', token: process.env.TOKENCRAFT_CONNECTOR_TOKEN_DRILL,
  provider: fal({ origin, key: 'fixture', artifactOrigins: [origin] }),
});
connector.prependListener('request', (request, response) => {
  if (request.method !== 'POST') return;
  response.once('finish', () => {
    if (response.statusCode === 409) refused.push(request.headers['idempotency-key']);
  });
});
await writeFile('addresses.tmp', JSON.stringify({ supplier: origin, connector: await listen(connector) }));
await rename('addresses.tmp', 'addresses.json');
