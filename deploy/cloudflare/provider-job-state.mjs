import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { journalHost } from "./gateway-runtime.mjs";
// At one 512 px square per attempt, fal's listed $0.003/MP is at most $3 here.
// Charge every attempt to the allowance before I/O, including known rejections and retries.
const maxFalAttempts = 1000;
const maxFalChatAttempts = 100;
const budgetKey = "fal:submission-attempts";

export class ProviderStateOutbound extends WorkerEntrypoint {
  fetch(request) {
    const url = new URL(request.url);
    if (url.origin !== `http://${journalHost}`) return reply(404);
    const listing = /^\/(fal|fal-artcraft|kinovi)$/.exec(url.pathname);
    if (listing && request.method === "GET") {
      const after = url.searchParams.get("after") ?? "";
      const limit = Number(url.searchParams.get("limit"));
      if (!/^[A-Za-z0-9_-]{0,128}$/.test(after) || !Number.isInteger(limit) || limit < 1 || limit > 500) return reply(400);
      return this.env.PROVIDER_JOB_STATE.getByName(listing[1]).list(after, limit);
    }
    if (url.search) return reply(404);
    if (url.pathname === "/fal/budget/reserve" && request.method === "POST") {
      return this.env.PROVIDER_JOB_STATE.getByName("fal").reserve();
    }
    if (url.pathname === "/fal-chat/budget/reserve" && request.method === "POST") {
      return this.env.PROVIDER_JOB_STATE.getByName("fal-chat").reserve(maxFalChatAttempts);
    }
    const match = /^\/(fal|fal-artcraft|kinovi)\/([A-Za-z0-9_-]{1,128})$/.exec(url.pathname);
    if (!match) return reply(404);
    return this.env.PROVIDER_JOB_STATE.getByName(match[1]).record(match[2], request);
  }
}

const reply = (status, etag, body = null) => new Response(body, {
  status,
  headers: { "cache-control": "no-store", "content-type": "application/json", ...(etag && { etag }) },
});

export class ProviderJobState extends DurableObject {
  async reserve(maxAttempts = maxFalAttempts) {
    const reserved = await this.ctx.storage.transaction(async (txn) => {
      const attempts = (await txn.get(budgetKey)) ?? 0;
      if (attempts >= maxAttempts) return false;
      await txn.put(budgetKey, attempts + 1);
      return true;
    });
    return reply(reserved ? 204 : 402);
  }

  // Return records in ID order. `next` is the last ID read when more remain.
  async list(after, limit) {
    // Read one extra job plus the submission allowance, which shares this storage.
    const stored = await this.ctx.storage.list({ ...(after && { startAfter: after }), limit: limit + 2 });
    const jobs = [...stored].filter(([id]) => id !== budgetKey);
    const records = jobs.slice(0, limit).map(([id, row]) => ({ id, record: JSON.parse(row.body) }));
    return reply(200, undefined, JSON.stringify({ records, ...(jobs.length > limit && { next: records.at(-1).id }) }));
  }

  async record(id, request) {
    if (request.method === "GET") {
      const current = await this.ctx.storage.get(id);
      return current ? reply(200, current.etag, current.body) : reply(404);
    }
    if (request.method !== "PUT") return reply(405);
    const create = request.headers.get("if-none-match") === "*";
    const previous = request.headers.get("if-match");
    if (create === Boolean(previous)) return reply(428);
    // Job records contain a fingerprint and supplier handle, never request media or credentials.
    const body = await request.text();
    if (!body || body.length > 8192) return reply(400);
    const etag = `"${crypto.randomUUID()}"`;
    const saved = await this.ctx.storage.transaction(async (txn) => {
      const current = await txn.get(id);
      if (create ? current : previous !== current?.etag) return false;
      await txn.put(id, { etag, body });
      return true;
    });
    return saved ? reply(204, etag) : reply(412);
  }
}
