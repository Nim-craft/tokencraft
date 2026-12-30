const cellPattern = /^[a-z0-9][a-z0-9-]{0,62}$/;
const requestPattern = /^[A-Za-z0-9_-]{1,128}$/;
const fencePrefix = 'cell-fence_';
const pageSize = 500;

export const staleCell = { status: 409, error: 'stale cell epoch' };

const headers = { 'cache-control': 'no-store', 'content-type': 'application/json' };

// Two gateways can claim the same cell after a region fails. Store the highest epoch
// beside the job records so a send from the older one is refused.
export function cellRecovery(journal, state, requiredCell = process.env.TOKENCRAFT_CELL_ID) {
  if (requiredCell && !cellPattern.test(requiredCell)) throw new Error('invalid TOKENCRAFT_CELL_ID');
  let turn = Promise.resolve();

  function identity(request) {
    const cell = request.headers['x-tokencraft-cell'];
    const epoch = request.headers['x-tokencraft-cell-epoch'];
    if (cell === undefined && epoch === undefined) {
      return requiredCell ? { status: 403, error: 'cell identity required' } : undefined;
    }
    if (!cellPattern.test(cell ?? '') || !/^[1-9][0-9]{0,15}$/.test(epoch ?? '')
        || !Number.isSafeInteger(Number(epoch))) return { status: 400, error: 'invalid cell identity' };
    if (requiredCell && cell !== requiredCell) return { status: 403, error: 'unexpected cell' };
    return { cell, epoch: Number(epoch) };
  }

  async function raise({ cell, epoch }) {
    const id = fencePrefix + cell;
    for (let attempt = 0; attempt < 4; attempt += 1) {
      const recorded = await journal.load(id);
      if (recorded?.epoch > epoch) return staleCell;
      if (recorded?.epoch === epoch) return undefined;
      try {
        await journal.save(id, { epoch }, recorded ? { previous: recorded } : { create: true });
        return undefined;
      } catch (error) {
        // Another connector process changed the fence first. Read it again.
        if (error.code !== 'EEXIST' && error.code !== 'ESTALE') throw error;
      }
    }
    throw new Error('cell fence unavailable');
  }

  // Return a refusal, or undefined when this cell may send. Call it before saving
  // the intent and again before the supplier call. A listing that raised the fence
  // then either includes the intent or stops the send.
  async function refuse(request) {
    const caller = identity(request);
    if (!caller || caller.error) return caller;
    const checked = turn.then(() => raise(caller));
    turn = checked.catch(() => {});
    return checked;
  }

  // Handle GET /v1/jobs?since=MILLISECONDS&after=REQUEST_ID. The caller authenticates first.
  async function list(request, response) {
    const url = new URL(request.url ?? '', 'http://connector.invalid');
    if (request.method !== 'GET' || url.pathname !== '/v1/jobs') return false;
    const send = (status, body) => {
      response.writeHead(status, headers).end(JSON.stringify(body));
      return true;
    };
    const caller = identity(request);
    if (!caller) return send(400, { error: 'cell identity required' });
    const since = url.searchParams.get('since') ?? '';
    const after = url.searchParams.get('after') ?? '';
    if (caller.error || !/^[0-9]{1,15}$/.test(since) || (after && !requestPattern.test(after))) {
      return send(caller.status ?? 400, { error: caller.error ?? 'invalid job listing' });
    }
    const refusal = await refuse(request);
    if (refusal) return send(refusal.status, { error: refusal.error });
    const page = await journal.list(after, pageSize);
    const jobs = page.records.filter(({ id }) => !id.startsWith(fencePrefix))
      // Older records have no creation time. Include them instead of hiding a job.
      .filter(({ record }) => !(record.createdAt < Number(since)))
      .map(({ id, record }) => ({
        request_id: id, state: state(record), model: record.model, created_at_ms: record.createdAt,
      }));
    return send(200, { version: 1, cell_id: caller.cell, epoch: caller.epoch, jobs, next: page.next });
  }

  return { refuse, list };
}
