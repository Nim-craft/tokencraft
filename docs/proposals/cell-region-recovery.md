# Recover a cell in another region within 5 minutes

**Status:** partly implemented. Drafted December 29, 2026.

An operator can [recover a cell on a standby](../deployment.md#recover-a-cell-on-a-standby). That covers ownership and epochs, recovery mode, connector fencing and job listing, reconciliation, the operator commands, and the two-database CI drill.

Still open:

- Synchronous records in a second region. Acknowledged requests can still be lost with asynchronous replication.
- The external lease, failure detection, and automatic promotion.
- Shared job state for OpenAI Images, OpenAI Batch, Exa, and compute connectors, which use local files or SQLite.
- Epoch checks for chat endpoints, a recovery region for the Cloudflare deployment, artifact replication, and the staging drill.

## What
Let a TokenCraft cell recover automatically in a second region when its home region fails. The recovered cell keeps its cell ID and must not lose an acknowledged request or send the same provider job twice. v1 supports the PlanetScale and Cloudflare deployment and covers every provider plugin.

- **Cell ownership.** Store the cell ID, an epoch that rises on each promotion, and a mode (`active` or `recovering`) in PostgreSQL. A lease held outside both regions decides which copy may send work.
- **Fencing.** A copy that cannot renew its lease stops sending before another copy can take over. Connectors also reject submissions from an older epoch.
- **Synchronous record.** Before returning a receipt or calling a provider, store the request ID, idempotency mapping and send intent in both regions.
- **Reconciliation.** The recovered cell matches its requests against each connector's jobs before it sends anything. Work that is still uncertain is held one request at a time, so it does not block the rest of the cell.

Out of scope: two active regions for one cell, moving organizations between cells, and data residency rules.

## Why
The [design page](../../frontend/public/design/index.html) describes region recovery as fence, promote, recover, reconcile and resume, and marks the recovery cell as planned. Before this work:

- A cut-off primary still passes the writable-database check, so two copies could send work.
- [`admin-cli admissions pause`](../deployment.md#pause-new-admissions-in-a-cell) is stored in the database that may be unreachable, and it does not stop queued work from being sent.
- Queued work and [receipt lookups](../provider-connectors.md#recover-a-lost-submission-receipt) expire after 15 minutes. Connectors cannot list their jobs, so a job missing from the recovered database goes unnoticed.
- If a request is lost, a retry with the same idempotency key gets a new request ID and can pay for the job twice.

This is groundwork. No launch or customer commitment depends on it yet.

## Acceptance criteria
**Recovery targets**
- [ ] After a simulated loss of the home region, the cell accepts and completes new requests in the second region within 5 minutes, with no operator action.
- [ ] Every request acknowledged before the failure can be read after it. Replaying its idempotency key returns the original receipt.
- [ ] No provider job is submitted twice, including when the old workers keep running without access to the new region.

**Ownership and fencing**
- [ ] The gateway checks epoch and mode when it claims work and in `begin_provider_submission`. A process with the wrong cell ID or epoch refuses to start.
- [ ] A copy that loses its lease stops new sends, and the takeover delay is longer than the slowest send it could still have in progress.
- [ ] Recovery mode allows reads, provider status checks and receipt lookups. It blocks admissions, sends, workflow steps, webhooks and expiry cleanup.

**Providers**
- [ ] fal, Kinovi, OpenAI Images, OpenAI Batch, Exa and the queued compute connectors keep job records that survive a region loss, reject older epochs, and can list jobs since a given time.
- [ ] OpenRouter, fal chat and direct compute chat endpoints cannot look up a lost call. Unfinished chat is marked uncertain and never resent, and an older epoch cannot reach these endpoints.
- [ ] A shared contract test runs against every plugin.

**Reconciliation**
- [ ] Known jobs resume polling. Queued media with no connector job is sent under its original request ID. Uncertain work with no job is held for an operator.
- [ ] Jobs the database does not know are reported with their provider, model and any known cost.
- [ ] The 15-minute windows do not count time spent in the outage.

**Platform and operations**
- [ ] The Cloudflare deployment can start the gateway in the second region with the same keys, catalog and bindings. Artifacts created before the failure can still be downloaded.
- [ ] `admin-cli cell status`, `promote` and `reconcile` support manual recovery and drills. Overrides are logged.
- [ ] CI runs a two-database drill that kills the primary mid-send and leaves the old worker running. A staging drill on PlanetScale and Cloudflare records recovery time, lost requests and duplicate jobs.
- [ ] The deployment guide covers setup, recovery, returning to the original region and running drills.

## Open questions
1. **How do we get synchronous copies on PlanetScale?** Its docs say cross-region Postgres replicas are [asynchronous](https://planetscale.com/docs/postgres/scaling/dedicated-read-replicas), and that detaching one does not wait for it to catch up. Options:
   - **A (proposed):** keep PlanetScale's replica and synchronously write a small request and send record to a store outside the home region. This protects receipts and prevents duplicate sends, but other recent writes could still be lost.
   - **B:** run PostgreSQL with a synchronous standby in the second region. This protects every write, but is not the PlanetScale service we plan to use.
   - **C:** ask PlanetScale whether it can offer this privately.
2. **Which other writes must never be lost?** Under option A, key revocations, content deletions, budget changes and credit movements also need a decision.
3. **Can PlanetScale promote a cross-region Postgres replica through an API within our 5 minutes?** The Postgres docs we checked describe detaching a replica, not promoting it.
4. **Where does the lease live?** A Durable Object is a candidate, but it [stays where it was created](https://developers.cloudflare.com/durable-objects/reference/data-location/), and that page does not describe a full region outage. The same question applies to the shared job journal.
5. **How are artifacts copied?** The R2 docs we checked describe storage [within one region](https://developers.cloudflare.com/r2/reference/durability/) and do not mention cross-region replication.
6. **What happens when the second region is down?** Proposed: stop accepting new work, because continuing would break the no-loss guarantee.
7. **Are prepaid credits or live payments in scope?** If so, recovery also needs a balance check against the payment provider.

## Risk
**Two copies sending at once is worse than an outage,** because it pays for work twice. When ownership is unclear, neither copy should send. A faulty health check could also trigger an unnecessary failover, so detection needs signals from more than one location.

**The 5-minute target and the no-loss guarantee depend on platform features we have not confirmed.** Answer questions 1, 3 and 4 with a short prototype before building the rest.

Synchronous records also add a cross-region round trip to every request, and they make new work depend on both regions being available. Measure both effects before turning this on by default.

## Suggested order
1. Prototype the platform questions: synchronous records, replica promotion and the lease.
2. Add cell ownership and recovery mode.
3. Add connector fencing and job listing.
4. Add reconciliation.
5. Add automatic promotion.
6. Run the CI and staging drills.
