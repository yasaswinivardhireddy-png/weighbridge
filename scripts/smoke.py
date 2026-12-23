"""Tries a running gateway like a user would, then measures it under load.

    python scripts/smoke.py http://localhost:8080 --load 30 --out results/gateway.json

Tokens are signed with JWT_SECRET. Load the retail tables first with scripts/load_retail.py.
"""

import argparse
import base64
import hashlib
import hmac
import http.client
import json
import os
import statistics
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import urlparse

BENCH = Path(__file__).parent.parent / "bench"
QUERIES = [file.read_text(encoding="utf-8") for file in sorted((BENCH / "queries").glob("*.sql"))]
SECRET = os.environ.get("JWT_SECRET", "ci-only-secret-that-is-long-enough-for-hs256").encode()
TEAM = f"smoke-{uuid.uuid4().hex[:8]}"


def token(team: str, *roles: str) -> str:
    def part(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode()
    claims = {"sub": "ann@example.com", "team": team, "roles": roles, "exp": int(time.time()) + 3600}
    body = part(b'{"alg":"HS256"}') + "." + part(json.dumps(claims).encode())
    return body + "." + part(hmac.new(SECRET, body.encode(), hashlib.sha256).digest())


class Client:
    """One connection per thread. Opens a new one when the server closed the old one, as any HTTP client does."""

    def __init__(self, url: str):
        self.host = urlparse(url).netloc
        self.connection = http.client.HTTPConnection(self.host, timeout=120)

    def call(self, method: str, path: str, body=None, as_: str = "") -> tuple[int, dict]:
        headers = {"Authorization": f"Bearer {as_ or token(TEAM)}", "Content-Type": "application/json"}
        for attempt in (1, 2):
            try:
                self.connection.request(method, path, json.dumps(body) if body is not None else None, headers)
                response = self.connection.getresponse()
                return response.status, json.loads(response.read() or b"{}")
            except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError):
                self.connection.close()
                if attempt == 2:
                    raise


def smoke(client: Client) -> None:
    admin, steward, auditor = token("platform", "admin"), token("governance", "steward"), token("security", "auditor")
    budget = {"dailyBytes": 1 << 50, "perQueryBytes": 1 << 45}
    assert client.call("PUT", f"/v1/teams/{TEAM}/budget", budget, admin)[0] == 200
    status, tables = client.call("POST", "/v1/tables/refresh", as_=admin)
    assert status == 200 and any(table["partitions"] == 730 for table in tables), tables

    status, run = client.call("POST", "/v1/queries", {"sql": QUERIES[0]})
    assert status == 200 and run["status"] == "SUCCEEDED" and "BETWEEN DATE '2026-11-21'" in run["sql"], run
    emails = {"sql": "SELECT COUNT(loyalty_email) FROM retail.sales WHERE sale_date = '2026-11-27'"}
    assert client.call("POST", "/v1/queries", emails)[0] == 403
    grant = {"team": TEAM, "policyTag": "pii.email", "reason": "smoke test",
             "expiresAt": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 600))}
    assert client.call("POST", "/v1/grants", grant, steward)[0] == 201
    assert client.call("POST", "/v1/queries", emails)[0] == 200

    for _ in range(60):  # The audit trail takes the way through Kafka to Cassandra.
        reads = [read for read in client.call("GET", "/v1/audit/columns/retail.sales.loyalty_email?limit=1000", as_=auditor)[1]
                 if read["team"] == TEAM]
        if [read["outcome"] for read in reads] == ["SUCCEEDED", "DENIED"]:
            print("smoke test passed")
            return
        time.sleep(1)
    raise SystemExit(f"the audit trail shows {reads}")


def load(url: str, seconds: int, clients: int) -> dict:
    """Checks queries as fast as it can. Every query is different, so nothing comes from a cache."""
    times, errors, lock = [], [], threading.Lock()
    stop = time.time() + seconds

    def work(number: int) -> None:
        client, bearer, i = Client(url), token(TEAM), number
        while time.time() < stop:
            sql = QUERIES[i % len(QUERIES)] + f"\n-- {number}.{i}"
            started = time.perf_counter()
            try:
                status, body = client.call("POST", "/v1/queries/check", {"sql": sql}, bearer)
            except OSError as e:
                status, body = 0, str(e)
            took = time.perf_counter() - started
            with lock:
                times.append(took * 1000)
                if status != 200:
                    errors.append((status, body))
            i += 1

    threads = [threading.Thread(target=work, args=(n,)) for n in range(clients)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    cuts = statistics.quantiles(times, n=100)
    result = {"clients": clients, "seconds": seconds, "checks": len(times), "checks_per_second": round(len(times) / seconds, 1),
              "p50_ms": round(cuts[49], 1), "p95_ms": round(cuts[94], 1), "p99_ms": round(cuts[98], 1), "errors": len(errors)}
    if errors:
        print("first errors:", errors[:3])
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("url")
    parser.add_argument("--load", type=int, default=0, help="seconds of load after the smoke test")
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--out")
    args = parser.parse_args()
    smoke(Client(args.url))
    if args.load:
        load(args.url, 20, args.clients)  # Lets the JVM warm up.
        result = load(args.url, args.load, args.clients)
        print(json.dumps(result, indent=2))
        if args.out:
            Path(args.out).parent.mkdir(parents=True, exist_ok=True)
            Path(args.out).write_text(json.dumps(result, indent=2), encoding="utf-8")
        if result["errors"]:
            raise SystemExit(f"{result['errors']} requests failed")


if __name__ == "__main__":
    main()
