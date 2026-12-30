"""Recover a cell on a standby while its isolated primary and worker keep running."""

import argparse
from contextlib import ExitStack
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from secrets import token_hex
import shutil
import signal
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.parse import urlsplit

from postgres_tools import postgres_bin
from smoke_connector_recovery import read_image, square_png, wait_for_status
from smoke_workflow_contract import FIXTURES, HOST, ROOT, call, command, loopback_port, provision, ready, service

RECOVERY_LIMIT_SECONDS = 300


def eventually(probe, label, timeout=30):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        value = probe()
        if value:
            return value
        sleep(0.1)
    raise AssertionError(f"Timed out waiting for {label}")


def drill(gateway, admin, folder, stack):
    env = {"PATH": os.environ["PATH"], "LANG": "C", "RUST_LOG": "warn"}
    pg = postgres_bin()
    password, runtime_password = token_hex(24), token_hex(24)

    def run(*args, settings=env, stdin=None):
        return command(*args, cwd=folder, env=settings, stdin=stdin)

    def pg_env(port):
        return dict(env, PGHOST=HOST, PGPORT=str(port), PGUSER="tokencraft", PGPASSWORD=password)

    def psql(port, statement):
        return run(pg / "psql", "-XqAtw", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", statement,
                   settings=pg_env(port))

    def postgres(name, port, *options):
        def accepting():
            return subprocess.run([pg / "pg_isready", "-q", "-t", "1", "-d", "postgres"],
                                  env=pg_env(port), check=False).returncode == 0
        return service(f"postgres-{name}", [pg / "postgres", "-D", folder / name, "-h", HOST, "-p", str(port),
                                            "-c", "unix_socket_directories=", *options],
                       folder, env, accepting, shutdown=signal.SIGINT)

    def cli(port, *args):
        settings = dict(env, FOUNDATION_ENV="development",
                        DATABASE_URL=f"postgresql://tokencraft:{password}@{HOST}:{port}/postgres")
        return subprocess.run([admin, *args], cwd=folder, env=settings, capture_output=True, text=True, timeout=30)

    def succeed(result):
        assert result.returncode == 0, result.stderr
        return result.stdout

    primary, standby = loopback_port(), loopback_port()
    run(pg / "initdb", "-D", folder / "primary", "--no-locale", "--encoding=UTF8", "--wal-segsize=1",
        "--auth=scram-sha-256", "--username=tokencraft", "--pwfile=/dev/stdin", stdin=password + "\n")
    stack.enter_context(postgres("primary", primary))
    succeed(cli(primary, "migrate"))
    run(pg / "psql", "-Xqw", "-d", "postgres", "-v", "runtime_role=tokencraft_runtime",
        "-f", FIXTURES / "create-runtime-role.sql", "-f", ROOT / "deploy/postgres/grant-runtime.sql",
        settings=dict(pg_env(primary), TOKENCRAFT_RUNTIME_APP_PASSWORD=runtime_password))
    succeed(cli(primary, "cell", "init", "drill"))

    (folder / "fixture.png").write_bytes(square_png((40, 120, 200)))
    connector_token = token_hex(32)
    addresses = folder / "addresses.json"
    stack.enter_context(service("connector", [shutil.which("node"), ROOT / "scripts/cell_recovery_fixture.mjs"], folder,
                                dict(env, TOKENCRAFT_CONNECTOR_TOKEN_DRILL=connector_token), addresses.exists))
    origins = json.loads(addresses.read_bytes())
    supplier = urlsplit(origins["supplier"]).port

    def stats():
        return call(supplier, "/stats", 200)[0]

    offer = json.loads((ROOT / "examples/connector/catalog.json").read_bytes())["offers"][0]
    (folder / "catalog.json").write_text(json.dumps({"version": 1, "offers": [
        {**offer, "upstream_model": "fal-ai/flux/dev", "local_binding": "drill"}]}))
    (folder / "connectors.json").write_text(json.dumps({"version": 1, "bindings": [{
        "name": "drill", "revision": "v1", "origin": origins["connector"] + "/", "receipt_lookup": True,
        "token_env": "TOKENCRAFT_CONNECTOR_TOKEN_DRILL"}]}))
    shared = dict(env, FOUNDATION_ENV="development", COOKIE_DOMAIN="localhost", COOKIE_SECURE="false",
                  SESSION_SECRET=token_hex(32), TOKENCRAFT_DEMO_PAYLOAD_KEY=token_hex(32),
                  TOKENCRAFT_CORE_CATALOG=str(folder / "catalog.json"),
                  TOKENCRAFT_CONNECTORS=str(folder / "connectors.json"),
                  TOKENCRAFT_CONNECTOR_TOKEN_DRILL=connector_token, TOKENCRAFT_CELL_ID="drill")

    def settings(database, role, epoch, port):
        return dict(shared, TOKENCRAFT_PROCESS_ROLE=role, TOKENCRAFT_CELL_EPOCH=str(epoch), API_GATEWAY_PORT=str(port),
                    APP_BASE_URL=f"http://localhost:{port}",
                    DATABASE_URL=f"postgresql://tokencraft_runtime:{runtime_password}@{HOST}:{database}/postgres")

    def process(database, role, epoch):
        port = loopback_port()
        return port, service(f"{role}-{epoch}-{port}", [gateway], folder, settings(database, role, epoch, port),
                             lambda: ready(port))

    def refuses_to_start(database, role, epoch):
        result = subprocess.run([gateway], cwd=folder, env=settings(database, role, epoch, loopback_port()),
                                capture_output=True, text=True, timeout=20)
        return result.returncode != 0 and "must match the cell recorded in the database" in result.stderr

    old_api, api = process(primary, "api", 1)
    stack.enter_context(api)
    session, account, project = provision(old_api)
    principal, _ = call(old_api, f"/v1/projects/{project}/service-principals?account_id={account}", 201, method="POST",
                        headers=session, body={"name": "Recovery drill", "scopes": ["requests:submit", "requests:read"]})
    auth = {"Authorization": "Bearer " + principal["token"]}

    def submit(port, prompt, expected=(200, 202)):
        return call(port, "/v1/image", expected, method="POST", headers={**auth, "Idempotency-Key": "drill-key-" + prompt},
                    body={"model": "example_image", "task": "text_to_image", "prompt": prompt, "count": 1,
                          "aspect_ratio": "1:1"})[0]

    # Before the failure: one finished job, one job still running, and two queued requests.
    with ExitStack() as before:
        before.enter_context(process(primary, "worker", 1)[1])
        done, running = submit(old_api, "done"), submit(old_api, "running")
        wait_for_status(old_api, done, auth, "succeeded", 20)
        wait_for_status(old_api, running, auth, "running", 20)
    sent_late, unsent = submit(old_api, "sent-late"), submit(old_api, "unsent")
    run(pg / "pg_basebackup", "-w", "-D", folder / "standby", "-X", "stream", "-R", "-c", "fast", settings=pg_env(primary))
    with postgres("standby", standby):
        position = psql(primary, "SELECT pg_current_wal_lsn()")
        eventually(lambda: psql(standby, f"SELECT pg_last_wal_replay_lsn() >= '{position}'") == "t", "the standby")

    # Replication stops here. The primary keeps working, so later writes are lost to the recovered cell.
    outage = datetime.now(timezone.utc).isoformat()
    psql(primary, f"UPDATE gateway_requests SET dispatch_after = now() + interval '1 hour' WHERE id = '{unsent['id']}'")
    stack.enter_context(process(primary, "worker", 1)[1])
    lost = submit(old_api, "lost")
    for receipt in (sent_late, lost):
        wait_for_status(old_api, receipt, auth, "succeeded", 20)
    assert stats()["paid"] == {"done": 1, "running": 1, "sent-late": 1, "lost": 1}

    started = monotonic()
    stack.enter_context(postgres("standby", standby, "-c", "primary_conninfo="))
    assert psql(standby, "SELECT pg_promote(true, 30)") == "t"
    promotion = ("cell", "promote", "--cell", "drill", "--epoch", "2", "--outage-started-at", outage)
    assert "isolate the old writer" in cli(standby, *promotion).stderr
    succeed(cli(standby, *promotion, "--old-writer-fenced"))
    assert refuses_to_start(standby, "worker", 1) and refuses_to_start(primary, "worker", 2)
    new_api, api = process(standby, "api", 2)
    stack.enter_context(api)
    assert "have not listed their jobs" in cli(standby, "cell", "activate").stderr
    stack.enter_context(process(standby, "worker", 2)[1])

    def reconciled():
        report = json.loads(succeed(cli(standby, "cell", "reconcile")))
        return report if report["scans"] and all(scan["completed"] for scan in report["scans"]) else None

    report = eventually(reconciled, "the connector inventory")
    assert [job["request_id"] for job in report["orphans"]] == [lost["id"]], report
    assert (report["polling"], report["sendable"], report["held"]) == (1, 2, []), report

    # Recovery serves saved work and finishes accepted jobs, and it starts nothing.
    assert submit(new_api, "done")["id"] == done["id"] and read_image(new_api, done, auth)
    refused, _ = call(new_api, "/v1/image", 503, method="POST", headers={**auth, "Idempotency-Key": "drill-key-new"},
                      body={"model": "example_image", "task": "text_to_image", "prompt": "new", "count": 1,
                            "aspect_ratio": "1:1"})
    assert refused["error"]["code"] == "admissions_paused", refused
    call(supplier, "/finish-held", 200)
    wait_for_status(new_api, running, auth, "succeeded", 30)
    assert "unsent" not in stats()["paid"]
    print("PASS recovery mode served saved results and finished an accepted job without sending work")

    # The isolated worker still reaches the connector. Its next send is refused.
    psql(primary, f"UPDATE gateway_requests SET dispatch_after = now() WHERE id = '{unsent['id']}'")
    eventually(lambda: unsent["id"] in stats()["refused"], "the connector to refuse the old worker")
    assert "unsent" not in stats()["paid"]
    print("PASS the connector refused a send from the old cell")

    succeed(cli(standby, "cell", "activate"))
    for receipt in (sent_late, unsent):
        wait_for_status(new_api, receipt, auth, "succeeded", 30)
        assert submit(new_api, receipt is sent_late and "sent-late" or "unsent")["id"] == receipt["id"]
    fresh = eventually(lambda: call(new_api, "/ready", 200)[0]["ready"], "the API") and submit(new_api, "new")
    wait_for_status(new_api, fresh, auth, "succeeded", 30)
    elapsed = monotonic() - started
    paid = stats()["paid"]
    assert paid == {name: 1 for name in ("done", "running", "sent-late", "lost", "unsent", "new")}, paid
    assert elapsed < RECOVERY_LIMIT_SECONDS
    print(f"PASS the recovered cell completed new work after {elapsed:.1f}s; "
          "0 duplicate provider jobs, 1 unreplicated request reported")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gateway", type=Path)
    parser.add_argument("admin", type=Path)
    args = parser.parse_args()
    with TemporaryDirectory(prefix="tokencraft-cell-recovery-") as directory, ExitStack() as stack:
        drill(args.gateway.resolve(), args.admin.resolve(), Path(directory), stack)


if __name__ == "__main__":
    main()
