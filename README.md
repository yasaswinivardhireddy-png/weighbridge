# Weighbridge

[![ci](https://github.com/yasaswinivardhireddy-png/weighbridge/actions/workflows/ci.yml/badge.svg)](https://github.com/yasaswinivardhireddy-png/weighbridge/actions/workflows/ci.yml)

A weighbridge weighs trucks before they enter a warehouse. This one weighs BigQuery queries before they run.

BigQuery bills for the bytes a query reads, and one missing filter can turn a cent into a hundred dollars. Weighbridge is
a self-service gateway that every query passes. It works out what the query will read, adds the partition filter when the
author forgot it, checks that the team may read those columns and still has budget, and records who read what. Around it is
a small retail lakehouse on Google Cloud that gives it something to guard.

```mermaid
flowchart LR
  A[Analyst or dashboard] -->|SQL + token| G
  subgraph gateway ["Gateway: Java 21, Spring Boot"]
    G[Parse and price<br/>Apache Calcite] --> P[Column grants] --> B[Team budget] --> R[Run]
  end
  B <--> PG[(PostgreSQL<br/>budgets, grants)]
  R -->|"cheaper SQL"| BQ[(BigQuery)]
  R -->|"audit, before the query runs"| K[[Kafka]] --> C[(Cassandra<br/>query history)]
  C -->|what people filter on| L[Layout advisor]
  T[Store tills] --> K2[[Kafka]] --> S[Spark on Dataproc] --> I[(Iceberg tables<br/>BigLake)]
  F[Airflow<br/>Cloud Composer] -.->|nightly| S
  I --> BQ
  L -.->|weekly rewrite| S
```

## The problem it solves

Retailers think in fiscal weeks, so analysts join sales to a calendar table:

```sql
SELECT s.store_id, SUM(s.net_amount) AS revenue
FROM retail.sales AS s
JOIN retail.calendar AS c ON s.sale_date = c.date
WHERE c.fiscal_year = 2026 AND c.fiscal_week = 43
GROUP BY s.store_id
```

It looks like one week. BigQuery reads two years, because it can only skip partitions when the filter is a
[constant on the partitioning column](https://docs.cloud.google.com/bigquery/docs/querying-partitioned-tables), and here the
dates come from another table. Weighbridge looks the week up in the calendar first and runs this instead:

```sql
FROM (SELECT sale_date, store_id, net_amount FROM retail.sales
      WHERE sale_date BETWEEN DATE '2026-11-21' AND DATE '2026-11-27') AS s
```

The answer is the same, and it reads 7 partitions instead of 730.

## Results

All numbers come from [CI](https://github.com/yasaswinivardhireddy-png/weighbridge/actions/workflows/ci.yml), on GitHub's 4-core
machines. They have not been measured on Google Cloud: see [what is real and what is emulated](#what-is-real-and-what-is-emulated).

| Question | Result |
|---|---|
| What do the rewrites save in BigQuery? | **86% fewer bytes** for [20 typical retail queries](bench/queries) on two years of sales at 10 million lines a day: 2.6 TB → 0.4 TB, estimated with BigQuery's billing rules. 12 of the 20 were rewritten. |
| And on a real engine? | Spark reads **91% fewer bytes** and answers 3 times faster with the advised layout and the rewrites, on 50 million rows ([details](#measured-on-spark)). |
| Do the rewrites change any answer? | No. All 20 queries return identical rows with and without them, on a GoogleSQL engine and on Spark. |
| Can the stream lose sales? | Spark was killed with SIGKILL 5 times while it stored 1,000,000 sales, 20,000 of them sent twice: **0 missing, 0 duplicated**, revenue equal to the cent, and all 50 unreadable messages quarantined. |
| How fast is a check? | 118 checks a second, median 62 ms, 99th percentile 200 ms, with 8 clients on Kubernetes (two pods sharing 4 cores with Kafka, Cassandra and PostgreSQL), 0 errors. |

## How it works

**Pricing** ([`analysis/`](gateway/src/main/java/io/github/yasaswinivardhireddy/weighbridge/analysis)). Calcite turns the SQL into a plan
with every filter pushed down to its table. For each table the gateway then asks which columns are used and which partitions
can match. It compiles the filter and runs it once per day of data, so every date function works without a special case. Two
answers matter: what BigQuery will skip, following its documented rules, and what it could skip. The difference is the filter
to add. It never rewrites when a filter could change the result: outer joins, `LIMIT`, window functions, rows without a date.

**Access** ([`policy/`](gateway/src/main/java/io/github/yasaswinivardhireddy/weighbridge/policy)). Columns with a policy tag need a grant. Grants
belong to a team, have a reason and an end date, and cannot be approved by the team that asks. A column counts as read when it
appears anywhere in the query, even in a `WHERE` or behind a hash function.

**Budgets** ([`budget/`](gateway/src/main/java/io/github/yasaswinivardhireddy/weighbridge/budget)). A query reserves its estimate in PostgreSQL with
one conditional `UPDATE`, so parallel queries cannot overspend together, and settles the real cost afterwards.
`maximumBytesBilled` makes BigQuery refuse anything larger. If a gateway dies halfway, a sweeper asks BigQuery what became of
the job. A repeated `Idempotency-Key` returns the first run instead of paying twice.

**Audit** ([`audit/`](gateway/src/main/java/io/github/yasaswinivardhireddy/weighbridge/audit)). No record, no query: the event must be in Kafka before the
query starts. Cassandra keeps 400 days in three tables, one per question: what did this team run, who read this column, how is
this table filtered.

**Layout advice** ([`advisor/`](gateway/src/main/java/io/github/yasaswinivardhireddy/weighbridge/advisor)). From that history it prices every partitioning
with every order of up to four clustering columns, and returns the cheapest with the DDL.

**Pipelines** ([`pipelines/`](pipelines/weighbridge_pipelines), PySpark on Iceberg).
[`ingest_sales`](pipelines/weighbridge_pipelines/ingest_sales.py) streams Kafka into the lake exactly once.
[`publish_sales`](pipelines/weighbridge_pipelines/publish_sales.py) writes each day to a branch of the table, checks it there, and only
then makes it visible. [`optimize_layout`](pipelines/weighbridge_pipelines/optimize_layout.py) applies the advice.
[`migrate_hive`](pipelines/weighbridge_pipelines/migrate_hive.py) adopts an old Hive table without copying its files and compares checksums.

**Platform.** [Airflow DAGs](dags) for Cloud Composer, [Terraform](infra/terraform) for BigQuery, BigLake, Kafka, Composer, GKE and Cloud SQL,
[Kubernetes manifests](deploy/k8s), and a [Jenkinsfile](Jenkinsfile).

## Measured on Spark

The advisor recommends partitioning `sales` by `sale_date` and clustering by `store_id`. The [benchmark](bench/layout.py) applies
that to an Iceberg table of 50 million rows and asks the 20 questions four ways. Every setup gives the same answers.

| Setup | Read from disk | Time |
|---|--:|--:|
| No partitions | 5.30 GB | 52 s |
| Partitioned by day | 2.55 GB | 42 s |
| Advised layout: also sorted by store | 1.39 GB | 32 s |
| Advised layout, queries rewritten by the gateway | **0.48 GB** | **16 s** |

Each step helps different queries. Partitions help the ones that name their dates, sorting the ones that pick a store. The
rewrites help where the dates are hidden in a function such as `FORMAT_DATE`, because then Spark reads every partition too. For
joins with the calendar they change nothing here: Spark finds those dates while it runs, which BigQuery does not promise.

Bytes are what the kernel handed to Spark's process. Spark's own counters miss most of what Parquet reads.

## API

| Request | Who | What |
|---|---|---|
| `POST /v1/queries/check` | anyone | Cost, cheaper SQL and every reason it could not run |
| `POST /v1/queries` | anyone | Runs it, or explains why not |
| `GET /v1/tables`, `GET /v1/tables/{table}/layout` | anyone | Tables, and how they should be laid out |
| `PUT /v1/teams/{team}/budget` | admin | Bytes per day and per query |
| `POST /v1/grants`, `DELETE /v1/grants/{id}` | steward | Access to restricted columns, for a limited time |
| `GET /v1/audit/teams/{team}`, `GET /v1/audit/columns/{column}` | auditor | Who ran what, and who read what |

## What is real and what is emulated

| Part | In CI |
|---|---|
| Kafka, Cassandra, PostgreSQL, Spark 4.0, Iceberg, Hive metastore, Airflow 3.1, Kubernetes, Jenkins | Real |
| BigQuery | [bigquery-emulator](https://github.com/goccy/bigquery-emulator), which parses and runs GoogleSQL. It does not bill or skip partitions, so byte counts are estimates from BigQuery's published rules. |
| Dataproc and BigLake | The jobs run on local Spark with the versions of Google's serverless runtime 3.0. |
| Terraform | `validate` and `terraform test` with a mocked provider. Nothing has been applied to a project. |

On Google Cloud the gateway uses BigQuery's own dry run for the price, which is free and exact, and Calcite for the reasons and
the rewrites.

## Run it

Needs Java 21, Maven, Docker and Python 3.12.

```bash
docker run -d -p 9050:9050 ghcr.io/goccy/bigquery-emulator:0.8.1 --project=demo --dataset=retail
docker run -d -p 9092:9092 apache/kafka:4.3.2
cd gateway && AUDIT_STORE=memory mvn verify  # 80 tests, PostgreSQL is embedded

cd .. && pip install -r pipelines/requirements-dev.txt
(cd pipelines && pytest)                     # Spark jobs
python bench/stream_chaos.py --events 100000 # kills Spark five times (Linux)
```

To run everything on a local cluster, follow the `kubernetes` job in [ci.yml](.github/workflows/ci.yml).

## Limits

- It reads `SELECT` queries on flat tables. Nested columns count as text, and views are not expanded.
- A user-defined function in a filter is never used to skip partitions.
- Calendar lookups work for tables of up to 20,000 rows that have a date column, refreshed every 10 minutes.
