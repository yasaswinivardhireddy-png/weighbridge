"""Creates the retail tables and optionally runs one query. Usage: load_retail.py HOST PROJECT LINES_PER_DAY [SQL]"""

import json
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

HOST, PROJECT, LINES = sys.argv[1], sys.argv[2], sys.argv[3]


def query(sql):
    body = json.dumps({"query": sql, "useLegacySql": False, "timeoutMs": 600000}).encode()
    request = urllib.request.Request(f"{HOST}/bigquery/v2/projects/{PROJECT}/queries", body,
                                     {"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=600) as response:
            return json.load(response)
    except urllib.error.HTTPError as e:
        raise SystemExit(f"{e.code}: {e.read().decode()[:2000]}\n{sql[:300]}")


script = (Path(__file__).parent.parent / "bench" / "retail.sql").read_text(encoding="utf-8")
for statement in re.split(r";\s*\n", script.replace("{lines_per_day}", LINES)):
    if statement.strip():
        started = time.time()
        query(statement)
        if "DROP TABLE" in statement:
            continue
        table = re.search(r"TABLE (\S+)", statement).group(1)
        count = query(f"SELECT COUNT(*) FROM {table}" + (" WHERE sale_date IS NOT NULL" if table.endswith("sales") else ""))
        print(f"{table}: {count['rows'][0]['f'][0]['v']} rows in {time.time() - started:.1f} s")
if len(sys.argv) > 4:
    result = query(sys.argv[4])
    for row in result.get("rows", [])[:40]:
        print([cell["v"] for cell in row["f"]])
