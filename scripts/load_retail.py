"""Creates the retail tables. Usage: python scripts/load_retail.py HOST PROJECT LINES_PER_DAY

HOST is the address of a BigQuery emulator, for example http://localhost:9050.
"""

import json
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

HOST, PROJECT, LINES = sys.argv[1:4]
API = f"{HOST}/bigquery/v2/projects/{PROJECT}"


def call(method: str, url: str, body: dict) -> dict:
    request = urllib.request.Request(url, json.dumps(body).encode(), {"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=600) as response:
            return json.load(response)
    except urllib.error.HTTPError as e:
        raise SystemExit(f"{e.code}: {e.read().decode()[:2000]}\n{str(body)[:300]}") from e


script = (Path(__file__).parent.parent / "bench" / "retail.sql").read_text(encoding="utf-8")
for statement in re.split(r";\s*\n", script.replace("{lines_per_day}", LINES)):
    if statement.strip():
        started = time.time()
        call("POST", f"{API}/queries", {"query": statement, "useLegacySql": False, "timeoutMs": 600_000})
        created = re.search(r"CREATE TABLE (\S+)", statement)
        if created:
            print(f"{created.group(1)} created in {time.time() - started:.1f} s")

# The emulator accepts PARTITION BY and CLUSTER BY but does not report them, so they are set again here.
call("PATCH", f"{API}/datasets/retail/tables/sales", {
    "timePartitioning": {"type": "DAY", "field": "sale_date", "requirePartitionFilter": True},
    "clustering": {"fields": ["store_id", "item_id"]}})
