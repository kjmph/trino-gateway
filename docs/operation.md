# Operation

The following aspects apply to managing Trino Gateway and the connected Trino
clusters.

## Query History UI - check query plans etc.

Trino Gateway records history of recent queries and displays links to check query
details page in respective trino cluster.
![trino.gateway.io](./assets/trinogateway_query_history.png)

## Cluster UI - add and modify cluster information

The cluster page is used to configure Trino Gateway for multiple Trino clusters.
Existing cluster information can also be modified using the edit button.

![trino.gateway.io/entity](./assets/trinogateway_cluster_page.png)


## Graceful shutdown

Trino Gateway supports graceful shutdown of Trino clusters. Even when a cluster
is deactivated, any submitted query states can still be retrieved based on the
Query ID.

To graceful shutdown a trino cluster without query losses, the steps are:

1. Deactivate the cluster by turning off the 'Active' switch. This ensures that no 
   new incoming queries are routed to the cluster.
2. Poll the Trino cluster coordinator URL until the queued query count and the
   running query count are both zero.
3. Terminate the Trino coordinator and worker Java processes.

To gracefully shutdown a single worker process, refer to the [Trino 
documentation](https://trino.io/docs/current/admin/graceful-shutdown.html) for
more details.

## Query routing options

- The default router selects the cluster randomly to route the queries. 
- If you want to route the queries to the least loaded cluster for a user
  so the cluster with the fewest running or queued queries,
use `QueryCountBasedRouter`. You can enable it by adding the module name 
to the `modules` section of the config file:

```yaml
modules:
  - io.trino.gateway.ha.module.QueryCountBasedRouterProvider
```
- The router operates based on the stats it receives from the clusters, such as 
the number of queued and running queries. These values are retrieved at regular 
intervals. This interval can be configured by setting `taskDelay` under
`monitor` section in the config file. The default interval is 1 minute
```yaml
monitor:
  taskDelay: 1m
```

## Query learning and GPU shadow routing

The gateway can record every incoming statement submission to a local SQLite
database for offline analysis and future learned routing. This is intended for
rapid iteration before a trained router is trusted with production decisions.

In this model, `gpu-defer` means CPU-primary execution with optional GPU shadow
execution. The client-visible query is routed normally, usually to CPU when the
router is uncertain. If shadowing is enabled and the query passes the safety
gates, the gateway also submits the same SQL directly to the configured GPU
routing group in the background, polls it until completion or timeout, and stores
the outcome. Shadow results are never returned to the client.

```yaml
learning:
  enabled: true
  sqlitePath: /var/lib/trino-gateway/query_learning.sqlite
  policyVersion: heuristic-v0
  acceleratorRelease: unknown
  shadowEnabled: false
  shadowRoutingGroup: gpu
  shadowSampleRate: 0.0
  shadowMaxInFlight: 1
  shadowMaxRuntimeSeconds: 60
  shadowSelectOnly: true
  shadowOnlyWhenPrimaryRoutingGroupDiffers: true
```

The SQLite store contains three tables:

* `learning_queries` - one row per submitted statement, including SQL text,
  normalized fingerprint, parsed query metadata, session headers, routing group,
  backend URL, primary query ID, status, and submit latency.
* `learning_shadow_runs` - one row per attempted or skipped shadow run,
  including target GPU backend, skip reason, release signature, shadow query ID,
  final state, runtime, error, and truncated response body.
* `learning_backend_releases` - observed accelerator backend versions from
  `/v1/info`, with first/last seen timestamps and observation counts.

For Phase 3, treat the release signature as part of the learning key. When a GPU
backend release changes, keep old outcomes for analysis but rebuild confidence
for that new release from shadow observations before sending broad foreground
traffic to it.

## Monitoring <a name="monitoring"></a>

Trino Gateway provides a metrics endpoint that uses the OpenMetrics format at 
`/metrics`. Use it to monitor Trino Gateway instances with Prometheus and 
other compatible systems with the following Prometheus configuration:

```yaml
scrape_configs:
- job_name: trino_gateway
  static_configs:
    - targets:
        - gateway1.example.com:8080
```

## Trino Gateway health endpoints

Trino Gateway provides two API endpoints to indicate the current status of the server:

* `/trino-gateway/livez` always returns status code 200, indicating the server is
alive. However, it might not respond if the Trino Gateway is too busy, stuck, or
taking a long time for garbage collection.
* `/trino-gateway/readyz` returns status code 200, indicating the server has
completed initialization and is ready to serve requests. This means the initial
connection to the database and the first round of health check on Trino clusters
are completed. Otherwise, status code 503 is returned.

## Database cache configuration

Trino Gateway can cache database queries to improve performance and reduce load
on the backend database. This also allow gateway to continue routing queries
when the database is temporarily unavailable. Currently only the list of backend
Trino clusters used for query routing are being cached.
The cache can be configured using the `databaseCache` section in the config file.

```yaml
databaseCache:
  enabled: true
  expireAfterWrite: 1h
  refreshAfterWrite: 5s
```

Configuration options:

* `enabled` - Enable or disable the database cache. Default is `false`.
* `expireAfterWrite` - The maximum time a cached entry is kept since it was last
  loaded or refreshed. This ensures stale data is eventually removed.
  If cache is not refreshed before expiration, requests will fail once the entry
  expires (i.e. cache miss will attempt to reload data, but if the database is unavailable,
  the request fails because there is no stale value to fall back to after
  expiration). Default value is `1h`.
* `refreshAfterWrite` - Duration after which cache entries are eligible for
  asynchronous refresh. When a refresh is triggered, the existing cached value
  continues to be served while the refresh happens in the background.
  This helps keep data fresh while serving slightly stale data to avoid blocking requests.
  Default value is `5s`.

`expireAfterWrite` and `refreshAfterWrite` can be set to `null` to disable expiration
or refresh respectively.
