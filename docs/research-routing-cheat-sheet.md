# Research Routing Cheat Sheet

This branch has three separate routing concepts:

* Foreground routing: the backend used for the client-visible query.
* Learning: recording every submitted statement and routing outcome to SQLite.
* Shadow routing: optional background GPU execution used only to collect signal.

## Foreground Heuristic

Enable it with:

```yaml
routingRules:
  rulesEngineEnabled: true
  rulesType: HEURISTIC

requestAnalyzerConfig:
  analyzeRequest: true
  sqlDialect: presto
```

Use `sqlDialect: trino` for Trino SQL parsing and `sqlDialect: presto` for Presto
SQL parsing. Trino request headers remain canonical, but the gateway accepts
Presto request headers as compatibility fallbacks.

The heuristic currently routes in this order:

1. Explicit `X-Trino-Routing-Group` or `X-Presto-Routing-Group` wins.
2. DDL, metadata, `DESCRIBE`, and `EXPLAIN` go to CPU.
3. Statements outside query, insert, and CTAS go to CPU.
4. Single-table queries go to CPU.
5. CTEs that aggregate before joining go to CPU.
6. Two-table `NOT EXISTS` patterns go to CPU.
7. If `table_stats.json` is available and a multi-table query touches a table at
   or above `10,000,000` rows, route to GPU.
8. If stats are available and all joined tables are below that threshold, route
   to CPU.
9. If no stats are available, 3+ table queries go to GPU and 2-table queries go
   to CPU.

If parsing fails, expect conservative CPU routing.

## Will Benchmarks Hit GPU?

Yes, but only for the parts that look GPU-friendly to the current heuristic.

* TPC-H: multi-table joins with large stats should hit GPU; single-table scans
  should stay on CPU.
* TPC-DS: many queries have 3+ table joins, so they should hit GPU even before
  complete stats are available. Stats will make this less blunt.
* SQLStorm: generated multi-table joins should hit GPU; single-table, two-table,
  metadata, or parser-unsupported statements should stay on CPU.

The fastest way to check is:

```bash
./show-routing.sh 50
```

Look for log lines like:

```text
Routing: tables=[...] maxRows=... -> gpu (large join)
Routing: tables=[...] count=1 -> cpu (scan)
Routing: tables=[...] count=... -> gpu (multi-join, no stats)
```

## Learning Store

Enable recording with:

```yaml
learning:
  enabled: true
  sqlitePath: var/learning/query_learning.sqlite
  policyVersion: heuristic-v0
  acceleratorRelease: unknown
```

The path is relative to the gateway process working directory. In the local lab
scripts, that is usually the parent workspace directory.

The SQLite database stores raw query text, parsed metadata, headers with
sensitive values redacted, session options, selected routing group, backend URL,
primary query ID, primary status, and timing fields. Treat it as sensitive data.

Useful checks:

```bash
sqlite3 var/learning/query_learning.sqlite \
  'select routing_group, count(*) from learning_queries group by routing_group;'

sqlite3 var/learning/query_learning.sqlite \
  'select query_type, routing_group, count(*) from learning_queries group by 1,2 order by 3 desc;'

sqlite3 var/learning/query_learning.sqlite \
  'select status, skip_reason, count(*) from learning_shadow_runs group by 1,2;'
```

## GPU Defer And Shadowing

`gpu-defer` means CPU-primary execution plus optional GPU shadow execution.

The client-visible query is routed normally. If shadowing is enabled, the gateway
may submit the same SQL to the configured GPU routing group in the background,
poll it until completion or timeout, and record the result. Shadow results are
never returned to the client.

Start conservatively:

```yaml
learning:
  enabled: true
  shadowEnabled: true
  shadowRoutingGroup: gpu
  shadowSampleRate: 0.05
  shadowMaxInFlight: 1
  shadowMaxRuntimeSeconds: 60
  shadowSelectOnly: true
  shadowOnlyWhenPrimaryRoutingGroupDiffers: true
```

Increase `shadowSampleRate` only after the GPU backend is stable enough that
background probes will not distort the foreground benchmark.

## Release Awareness

Shadow results are keyed with the accelerator backend release signature observed
from `/v1/info`. When the GPU engine changes, keep the old history for analysis,
but rebuild confidence for the new release before sending broad foreground
traffic to GPU.

For Phase 3, useful confidence features are:

* SQL fingerprint and structural features.
* Parsed query type and table count.
* Catalog/schema/table names as metadata, not as hard-coded routing rules.
* Backend release signature.
* Foreground CPU result and runtime.
* Shadow GPU success/failure, final state, runtime, and error class.
