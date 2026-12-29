import { randomUUID } from 'node:crypto';
import { link, lstat, mkdir, open, readdir, readFile, rename, unlink } from 'node:fs/promises';
import { join, resolve } from 'node:path';

export async function fileQueueState(directory) {
  const state = resolve(directory);
  await mkdir(state, { mode: 0o700, recursive: true });
  const info = await lstat(state);
  if (!info.isDirectory() || (info.mode & 0o077) !== 0) {
    throw new Error('plugin state must be a private directory');
  }

  async function load(id) {
    try {
      return JSON.parse(await readFile(join(state, `${id}.json`), 'utf8'));
    } catch (error) {
      if (error.code === 'ENOENT') return undefined;
      throw error;
    }
  }

  return {
    load,
    // Return records in ID order. `next` is the last ID read when more remain.
    async list(after, limit) {
      const ids = (await readdir(state))
        .filter((name) => name.endsWith('.json') && !name.startsWith('.'))
        .map((name) => name.slice(0, -5)).filter((id) => id > after).sort();
      const page = ids.slice(0, limit);
      const records = [];
      for (const id of page) {
        const record = await load(id);
        if (record) records.push({ id, record });
      }
      return { records, next: ids.length > limit ? page.at(-1) : undefined };
    },
    async save(id, record, { create = false } = {}) {
      const destination = join(state, `${id}.json`);
      const pending = join(state, `.${randomUUID()}.json`);
      try {
        const file = await open(pending, 'wx', 0o600);
        try {
          await file.writeFile(JSON.stringify(record));
          await file.sync();
        } finally {
          await file.close();
        }
        if (create) await link(pending, destination);
        else await rename(pending, destination);
        const handle = await open(state, 'r');
        try {
          await handle.sync();
        } finally {
          await handle.close();
        }
      } finally {
        await unlink(pending).catch((error) => {
          if (error.code !== 'ENOENT') throw error;
        });
      }
    },
  };
}

// The internal origin is intercepted by the hosting Worker. Revisions share this journal.
export function hostedQueueState(origin, provider) {
  const revisions = new WeakMap();
  const recordUrl = (id) => new URL(`/${provider}/${id}`, origin);
  const options = () => ({ redirect: 'error', signal: AbortSignal.timeout(4_000) });

  return {
    async load(id) {
      const response = await fetch(recordUrl(id), options());
      if (response.status === 404) return undefined;
      const revision = response.headers.get('etag');
      if (!response.ok || !revision) throw new Error('job state read failed');
      const record = await response.json();
      revisions.set(record, revision);
      return record;
    },
    async list(after, limit) {
      const url = new URL(`/${provider}`, origin);
      url.searchParams.set('limit', String(limit));
      if (after) url.searchParams.set('after', after);
      const response = await fetch(url, options());
      if (!response.ok) throw new Error('job state listing failed');
      return response.json();
    },
    async save(id, record, { create = false, previous } = {}) {
      const revision = create ? undefined : previous && revisions.get(previous);
      if (!create && !revision) throw new Error('job state update requires a previous revision');
      const response = await fetch(recordUrl(id), {
        ...options(),
        method: 'PUT',
        headers: {
          'content-type': 'application/json',
          ...(create ? { 'if-none-match': '*' } : { 'if-match': revision }),
        },
        body: JSON.stringify(record),
      });
      if (response.status === 412) {
        throw Object.assign(new Error('job state changed'), { code: create ? 'EEXIST' : 'ESTALE' });
      }
      const nextRevision = response.headers.get('etag');
      if (!response.ok || !nextRevision) throw new Error('job state write failed');
      revisions.set(record, nextRevision);
    },
  };
}
