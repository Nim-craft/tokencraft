import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { cellRecovery } from './cell-recovery.mjs';
import { exaSearchServer } from './exa-search/provider.mjs';
import { fal } from './fal/provider.mjs';
import { queueServer as falServer } from './fal/queue.mjs';
import { kinovi } from './kinovi/provider.mjs';
import { queueServer as kinoviServer } from './kinovi/queue.mjs';
import { openAiBatchServer } from './openai-batch/provider.mjs';
import { openAiImageServer } from './openai-images/provider.mjs';
import { fileQueueState } from './queue-state.mjs';

const token = 'a'.repeat(64);
const encryptionKey = 'b'.repeat(64);
const requestId = (letter) => `req_${letter.repeat(26)}`;

// `paid` is the supplier path that starts billable work.
const plugins = {
  fal: {
    paid: '/fal-ai/flux/dev', retries: true, supply: () => ({ request_id: 'fixture-job' }),
    serve: (config, origin) => falServer({ ...config, provider: fal({ origin, key: 'fixture', artifactOrigins: [origin] }) }),
    job: { model: 'fal-ai/flux/dev', input: { kind: 'image', prompt: 'A lighthouse', aspect_ratio: '1:1', count: 1 } },
  },
  kinovi: {
    paid: '/api/v1/jobs/createTask', retries: true, supply: () => ({ taskId: 'fixture-job' }),
    serve: (config, origin) => kinoviServer({ ...config, provider: kinovi({ origin, key: 'fixture', artifactOrigins: [origin] }) }),
    job: { model: 'seedance-20', input: { kind: 'video', prompt: 'A lighthouse', duration_seconds: 5, resolution: '720p',
      aspect_ratio: '16:9' } },
  },
  'openai-images': {
    paid: '/v1/images/generations', supply: () => ({}),
    serve: (config, apiOrigin) => openAiImageServer({ ...config, encryptionKey, apiKey: 'fixture', models: ['fixture-gpt-image'], apiOrigin }),
    job: { model: 'fixture-gpt-image', input: { kind: 'image', count: 1, aspect_ratio: '1:1', prompt: 'A lighthouse' } },
  },
  'openai-batch': {
    paid: '/v1/batches',
    supply: (path, body) => path === '/v1/files' ? { id: 'file-input', purpose: 'batch' }
      : { id: 'batch_supplier', status: 'validating', ...JSON.parse(body) },
    serve: (config, apiOrigin) => openAiBatchServer({ ...config, apiKey: 'fixture', models: ['fixture-model-2026-12-06'], apiOrigin }),
    job: { model: 'fixture-model-2026-12-06', input: { kind: 'inference', operation: { type: 'chat_batch',
      rows: [{ custom_id: 'one', prompt: 'A lighthouse', max_output_tokens: 24 }] } } },
  },
  'exa-search': {
    paid: '/search', supply: () => ({ results: [{ url: 'https://www.example.org/page', title: 'Page', highlights: ['text'] }] }),
    serve: (config, apiOrigin) => exaSearchServer({ ...config, encryptionKey, apiKey: 'fixture-exa-key',
      domains: ['www.example.org'], apiOrigin }),
    job: { model: 'exa-lite', input: { kind: 'inference',
      operation: { type: 'web_search', query: 'Synthetic evidence', max_results: 2 } } },
  },
};

async function listen(server, t) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => {
    server.closeAllConnections();
    return new Promise((resolve) => server.close(resolve));
  });
  return `http://127.0.0.1:${server.address().port}`;
}

for (const [name, plugin] of Object.entries(plugins)) {
  test(`${name} refuses an older cell and lists its jobs`, { timeout: 10_000 }, async (t) => {
    const state = await mkdtemp(join(tmpdir(), 'tokencraft-cell-'));
    t.after(() => rm(state, { recursive: true, force: true }));
    let paid = 0;
    let throttle = false;
    // OpenAI Images accepts the job before its background supplier call starts.
    const settle = async (count) => {
      for (let i = 0; i < 100 && paid < count; i += 1) await new Promise((resolve) => setTimeout(resolve, 10));
      assert.equal(paid, count);
    };
    const supplier = await listen(createServer(async (request, response) => {
      const chunks = [];
      for await (const chunk of request) chunks.push(chunk);
      if (request.url === plugin.paid) {
        paid += 1;
        if (throttle) {
          throttle = false;
          return response.writeHead(429, { 'retry-after': '1' }).end();
        }
      }
      response.writeHead(200, { 'content-type': 'application/json' })
        .end(JSON.stringify(plugin.supply(request.url, Buffer.concat(chunks).toString())));
    }), t);
    const journal = await fileQueueState(state);
    let afterIntent = async () => {};
    const connector = await listen(await plugin.serve({ state, token, journal: {
      ...journal,
      async save(id, record, options) {
        await journal.save(id, record, options);
        if (options?.create && id.startsWith('req_')) await afterIntent();
      },
    } }, supplier), t);
    const cell = (epoch) => ({ authorization: `Bearer ${token}`, 'x-tokencraft-cell': 'cell-a', 'x-tokencraft-cell-epoch': String(epoch) });
    const submit = (id, headers) => fetch(`${connector}/v1/jobs`, {
      method: 'POST', headers: { ...headers, 'content-type': 'application/json', 'idempotency-key': id },
      body: JSON.stringify({ version: 1, request_id: id, ...plugin.job }),
    });
    const list = (headers) => fetch(`${connector}/v1/jobs?since=${Date.now() - 60_000}`, { headers });

    const sent = requestId('1');
    assert.equal((await (await submit(sent, cell(1))).json()).outcome.status, 'accepted');
    await settle(1);

    // The new cell's listing raises the fence before the old cell sends again.
    const listed = await (await list(cell(2))).json();
    assert.deepEqual([listed.cell_id, listed.epoch, listed.jobs.map((job) => [job.request_id, job.state])],
      ['cell-a', 2, [[sent, 'accepted']]]);
    assert(listed.jobs[0].created_at_ms > Date.now() - 60_000 && listed.jobs[0].model);
    const refused = requestId('2');
    assert.equal((await submit(refused, cell(1))).status, 409);
    assert.equal((await list(cell(1))).status, 409);
    assert.equal((await list({ authorization: `Bearer ${token}` })).status, 400);
    assert.equal((await list({ ...cell(3), authorization: 'Bearer wrong' })).status, 401);
    await settle(1);

    // The recovered cell can repeat a known job without paying again, and send the refused one.
    assert.equal((await (await submit(sent, cell(2))).json()).outcome.status, 'accepted');
    await settle(1);
    assert.equal((await (await submit(refused, cell(2))).json()).outcome.status, 'accepted');
    await settle(2);

    // The fence rises after the old cell saved its intent and before it called the supplier.
    const race = async (id, epoch) => {
      afterIntent = async () => {
        afterIntent = async () => {};
        assert.equal((await list(cell(epoch + 1))).status, 200);
      };
      assert.equal((await submit(id, cell(epoch))).status, 409);
    };
    const raced = requestId('3');
    await race(raced, 2);
    await settle(2);
    const states = Object.fromEntries((await (await list(cell(3))).json()).jobs.map((job) => [job.request_id, job.state]));
    assert.equal(states[raced], 'not_sent');
    // Simultaneous retries of an unsent job reach the supplier once.
    const retries = await Promise.all([1, 2, 3].map(async () => (await (await submit(raced, cell(3))).json()).outcome.status));
    assert(retries.includes('accepted'));
    await settle(3);

    if (plugin.retries) {
      // A refused send does not use up the one permitted supplier retry.
      const throttled = requestId('4');
      await race(throttled, 3);
      throttle = true;
      assert.equal((await (await submit(throttled, cell(4))).json()).outcome.status, 'unavailable');
      await new Promise((resolve) => setTimeout(resolve, 1_100));
      assert.equal((await (await submit(throttled, cell(4))).json()).outcome.status, 'accepted');
      await settle(5);
    }
  });
}

test('a connector pinned to a cell requires that cell, and listings page in order', async (t) => {
  const state = await mkdtemp(join(tmpdir(), 'tokencraft-cell-'));
  t.after(() => rm(state, { recursive: true, force: true }));
  const journal = await fileQueueState(state);
  const cells = cellRecovery(journal, () => 'accepted', 'cell-a');
  const refuse = async (headers) => (await cells.refuse({ headers }))?.status;
  assert.equal(await refuse({}), 403);
  assert.equal(await refuse({ 'x-tokencraft-cell': 'cell-b', 'x-tokencraft-cell-epoch': '1' }), 403);
  assert.equal(await refuse({ 'x-tokencraft-cell': 'cell-a', 'x-tokencraft-cell-epoch': '0' }), 400);
  assert.equal(await refuse({ 'x-tokencraft-cell': 'cell-a' }), 400);
  assert.equal(await refuse({ 'x-tokencraft-cell': 'cell-a', 'x-tokencraft-cell-epoch': '1' }), undefined);

  for (const id of ['b', 'a', 'c']) await journal.save(id, {}, { create: true });
  const first = await journal.list('', 2);
  assert.deepEqual([first.records.map(({ id }) => id), first.next], [['a', 'b'], 'b']);
  // The fence record shares the journal and never appears as a job.
  const second = await journal.list(first.next, 2);
  assert.deepEqual([second.records.map(({ id }) => id), second.next], [['c', 'cell-fence_cell-a'], undefined]);
});
