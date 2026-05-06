/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.gateway.ha.router;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableMap;
import io.airlift.log.Logger;
import io.trino.gateway.ha.router.schema.RoutingSelectorResponse;
import jakarta.servlet.http.HttpServletRequest;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import static io.trino.gateway.ha.handler.HttpUtils.TRINO_QUERY_PROPERTIES;

/**
 * Heuristic routing selector with table statistics awareness.
 *
 * Phase 1: Structural rules (table count, subquery detection)
 * Phase 2: Volume-aware (table row counts from ANALYZE stats)
 *
 * Routing logic:
 *   - Single-table queries → CPU (scan-dominated)
 *   - Multi-table joins where largest table > ROW_THRESHOLD → GPU
 *   - Multi-table joins on small tables → CPU
 *   - DDL/metadata → CPU
 */
public class HeuristicRoutingGroupSelector
        implements RoutingGroupSelector
{
    private static final Logger log = Logger.get(HeuristicRoutingGroupSelector.class);

    private static final String GPU_GROUP = "gpu";
    private static final String CPU_GROUP = "trino-cpu";
    private static final String STATS_FILE = "table_stats.json";

    // Tables with more rows than this in a join context → GPU
    private static final long GPU_ROW_THRESHOLD = 10_000_000;

    // CTE pattern: WITH ... AS (SELECT ... GROUP BY) — reduces data before join → CPU-favorable
    private static final Pattern CTE_AGGREGATE_PATTERN = Pattern.compile(
            "(?i)\\bWITH\\b.*\\bAS\\b\\s*\\(\\s*SELECT\\b.*\\bGROUP\\s+BY\\b", Pattern.DOTALL);

    // NOT EXISTS acts as a filter/anti-join, not a heavy join → CPU-favorable
    private static final Pattern NOT_EXISTS_PATTERN = Pattern.compile(
            "(?i)\\bNOT\\s+EXISTS\\b");

    private static final Set<String> CPU_QUERY_TYPES = Set.of(
            "DATA_DEFINITION", "DESCRIBE", "EXPLAIN");

    private static final Set<String> TRINO_GROUPS = Set.of("trino-cpu");

    private static final Map<String, String> PRESTO_TO_TRINO_HEADERS = Map.of(
            "X-Presto-User", "X-Trino-User",
            "X-Presto-Source", "X-Trino-Source",
            "X-Presto-Catalog", "X-Trino-Catalog",
            "X-Presto-Schema", "X-Trino-Schema",
            "X-Presto-Client-Tags", "X-Trino-Client-Tags",
            "X-Presto-Routing-Group", "X-Trino-Routing-Group");

    private final String gpuGroup;
    private final String cpuGroup;
    private final Map<String, Map<String, Long>> tableStats; // schema -> table -> row_count

    public HeuristicRoutingGroupSelector()
    {
        this(GPU_GROUP, CPU_GROUP);
    }

    public HeuristicRoutingGroupSelector(String gpuGroup, String cpuGroup)
    {
        this.gpuGroup = gpuGroup;
        this.cpuGroup = cpuGroup;
        this.tableStats = loadTableStats();
    }

    private Map<String, Map<String, Long>> loadTableStats()
    {
        Path statsPath = Path.of(STATS_FILE);
        if (Files.exists(statsPath)) {
            try {
                Map<String, Map<String, Long>> stats = new ObjectMapper().readValue(
                        statsPath.toFile(), new TypeReference<>() {});
                log.info("Loaded table stats from %s: %s schemas", statsPath, stats.size());
                for (Map.Entry<String, Map<String, Long>> entry : stats.entrySet()) {
                    for (Map.Entry<String, Long> table : entry.getValue().entrySet()) {
                        log.info("  %s.%s: %d rows", entry.getKey(), table.getKey(), table.getValue());
                    }
                }
                return stats;
            }
            catch (IOException e) {
                log.warn("Failed to load table stats from %s: %s", statsPath, e.getMessage());
            }
        }
        else {
            log.info("No table stats file found at %s — using structural heuristics only", statsPath);
        }
        return ImmutableMap.of();
    }

    @Override
    public RoutingSelectorResponse findRoutingDestination(HttpServletRequest request)
    {
        String routingGroup;

        String explicitGroup = RoutingGroupSelector.getRoutingGroupHeader(request);
        if (explicitGroup != null && !explicitGroup.isEmpty()) {
            routingGroup = explicitGroup;
        }
        else {
            Object propsObj = request.getAttribute(TRINO_QUERY_PROPERTIES);
            if (propsObj instanceof QueryProperties props) {
                routingGroup = routeByQueryProperties(props);
            }
            else {
                routingGroup = cpuGroup;
            }
        }

        if (TRINO_GROUPS.contains(routingGroup)) {
            return new RoutingSelectorResponse(routingGroup, translatePrestoToTrinoHeaders(request));
        }
        return new RoutingSelectorResponse(routingGroup);
    }

    private Map<String, String> translatePrestoToTrinoHeaders(HttpServletRequest request)
    {
        ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();
        for (Map.Entry<String, String> entry : PRESTO_TO_TRINO_HEADERS.entrySet()) {
            String value = request.getHeader(entry.getKey());
            if (value != null) {
                builder.put(entry.getValue(), value);
            }
        }
        return builder.build();
    }

    private String routeByQueryProperties(QueryProperties props)
    {
        // Rule 1: Non-analytical queries → CPU
        String resourceGroupType = props.getResourceGroupQueryType();
        if (CPU_QUERY_TYPES.contains(resourceGroupType)) {
            log.info("Routing: type=%s -> cpu", resourceGroupType);
            return cpuGroup;
        }

        String queryType = props.getQueryType();
        if (!"Query".equals(queryType) && !"Insert".equals(queryType) && !"CreateTableAsSelect".equals(queryType)) {
            log.info("Routing: queryType=%s -> cpu", queryType);
            return cpuGroup;
        }

        Set<String> tableNames = props.getTableNames();
        int tableCount = tableNames.size();

        // Rule 2: Single-table → CPU (scan-dominated, GPU overhead not worth it)
        if (tableCount <= 1) {
            log.info("Routing: tables=%s count=1 -> cpu (scan)", tableNames);
            return cpuGroup;
        }

        // Rule 3: CTE with aggregation → data is reduced before join → CPU
        String body = props.getBody();
        if (body != null && CTE_AGGREGATE_PATTERN.matcher(body).find()) {
            log.info("Routing: tables=%s -> cpu (CTE reduces data before join)", tableNames);
            return cpuGroup;
        }

        // Rule 4: NOT EXISTS dominant pattern → anti-join/filter, CPU handles well
        if (body != null && NOT_EXISTS_PATTERN.matcher(body).find() && tableCount <= 2) {
            log.info("Routing: tables=%s -> cpu (NOT EXISTS filter)", tableNames);
            return cpuGroup;
        }

        // Rule 5: Multi-table — check if any table is large enough to benefit from GPU
        long maxRows = getMaxTableRowCount(tableNames);
        if (maxRows > 0) {
            if (maxRows >= GPU_ROW_THRESHOLD) {
                log.info("Routing: tables=%s maxRows=%d -> gpu (large join)", tableNames, maxRows);
                return gpuGroup;
            }
            log.info("Routing: tables=%s maxRows=%d -> cpu (small join)", tableNames, maxRows);
            return cpuGroup;
        }

        // Rule 4: No stats available — fall back to structural heuristic
        // 3+ tables → likely join-heavy → GPU
        if (tableCount >= 3) {
            log.info("Routing: tables=%s count=%d -> gpu (multi-join, no stats)", tableNames, tableCount);
            return gpuGroup;
        }

        // 2 tables, no stats → default to CPU
        log.info("Routing: tables=%s count=2 -> cpu (no stats)", tableNames);
        return cpuGroup;
    }

    private long getMaxTableRowCount(Set<String> qualifiedTableNames)
    {
        long maxRows = 0;
        for (String fullName : qualifiedTableNames) {
            String[] parts = fullName.split("\\.");
            if (parts.length >= 3) {
                String schema = parts[parts.length - 2];
                String table = parts[parts.length - 1];
                Map<String, Long> schemaStats = tableStats.get(schema);
                if (schemaStats != null) {
                    Long rows = schemaStats.get(table);
                    if (rows != null && rows > maxRows) {
                        maxRows = rows;
                    }
                }
            }
        }
        return maxRows;
    }
}
