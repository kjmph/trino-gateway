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
package io.trino.gateway.ha.learning;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.airlift.log.Logger;
import io.trino.gateway.ha.config.LearningConfiguration;
import io.trino.gateway.ha.handler.schema.RoutingDestination;
import io.trino.gateway.ha.router.QueryProperties;
import jakarta.servlet.http.HttpServletRequest;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.TreeMap;

import static io.trino.gateway.ha.handler.HttpUtils.TRINO_QUERY_PROPERTIES;
import static java.util.Objects.requireNonNull;

public class SqliteLearningQueryRecorder
        implements LearningQueryRecorder
{
    private static final Logger log = Logger.get(SqliteLearningQueryRecorder.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final int MAX_RESPONSE_LENGTH = 16_384;

    private final LearningConfiguration configuration;
    private final String jdbcUrl;

    public SqliteLearningQueryRecorder(LearningConfiguration configuration)
    {
        this.configuration = requireNonNull(configuration, "configuration is null");
        this.jdbcUrl = "jdbc:sqlite:" + configuration.getSqlitePath();
        initialize();
    }

    private void initialize()
    {
        try {
            Path path = Path.of(configuration.getSqlitePath());
            Path parent = path.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            try (Connection connection = openConnection();
                    Statement statement = connection.createStatement()) {
                statement.executeUpdate("PRAGMA journal_mode=WAL");
                statement.executeUpdate("PRAGMA busy_timeout=5000");
                statement.executeUpdate("""
                        CREATE TABLE IF NOT EXISTS learning_queries (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            gateway_request_id TEXT NOT NULL,
                            created_ms INTEGER NOT NULL,
                            updated_ms INTEGER NOT NULL,
                            policy_version TEXT,
                            accelerator_release TEXT,
                            query_fingerprint TEXT,
                            query_text TEXT,
                            query_type TEXT,
                            resource_group_query_type TEXT,
                            parse_success INTEGER,
                            parse_error TEXT,
                            tables_json TEXT,
                            catalogs_json TEXT,
                            schemas_json TEXT,
                            features_json TEXT,
                            headers_json TEXT,
                            session_json TEXT,
                            remote_addr TEXT,
                            remote_host TEXT,
                            method TEXT,
                            request_uri TEXT,
                            query_string TEXT,
                            user_name TEXT,
                            source TEXT,
                            catalog TEXT,
                            schema_name TEXT,
                            requested_routing_group TEXT,
                            routing_group TEXT,
                            backend_url TEXT,
                            external_url TEXT,
                            primary_query_id TEXT,
                            primary_http_status INTEGER,
                            primary_status TEXT,
                            primary_submit_latency_ms INTEGER,
                            primary_last_seen_ms INTEGER,
                            primary_final_state TEXT,
                            primary_runtime_ms INTEGER,
                            primary_error TEXT,
                            primary_response_json TEXT
                        )
                        """);
                addColumnIfMissing(statement, "learning_queries", "primary_last_seen_ms INTEGER");
                addColumnIfMissing(statement, "learning_queries", "primary_final_state TEXT");
                addColumnIfMissing(statement, "learning_queries", "primary_runtime_ms INTEGER");
                statement.executeUpdate("CREATE INDEX IF NOT EXISTS learning_queries_created_idx ON learning_queries(created_ms)");
                statement.executeUpdate("CREATE INDEX IF NOT EXISTS learning_queries_fingerprint_idx ON learning_queries(query_fingerprint)");
                statement.executeUpdate("CREATE INDEX IF NOT EXISTS learning_queries_release_idx ON learning_queries(accelerator_release)");
                statement.executeUpdate("""
                        CREATE TABLE IF NOT EXISTS learning_shadow_runs (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            query_record_id INTEGER,
                            created_ms INTEGER NOT NULL,
                            updated_ms INTEGER NOT NULL,
                            target_routing_group TEXT,
                            target_backend_url TEXT,
                            release_signature TEXT,
                            backend_info_json TEXT,
                            shadow_query_id TEXT,
                            http_status INTEGER,
                            status TEXT,
                            submit_latency_ms INTEGER,
                            runtime_ms INTEGER,
                            final_state TEXT,
                            reason TEXT,
                            error_message TEXT,
                            response_json TEXT,
                            FOREIGN KEY(query_record_id) REFERENCES learning_queries(id)
                        )
                        """);
                statement.executeUpdate("CREATE INDEX IF NOT EXISTS learning_shadow_query_idx ON learning_shadow_runs(query_record_id)");
                statement.executeUpdate("CREATE INDEX IF NOT EXISTS learning_shadow_release_idx ON learning_shadow_runs(release_signature)");
                statement.executeUpdate("""
                        CREATE TABLE IF NOT EXISTS learning_backend_releases (
                            release_signature TEXT PRIMARY KEY,
                            backend_url TEXT,
                            first_seen_ms INTEGER NOT NULL,
                            last_seen_ms INTEGER NOT NULL,
                            backend_info_json TEXT,
                            observation_count INTEGER NOT NULL
                        )
                        """);
            }
        }
        catch (Exception e) {
            throw new IllegalStateException("Failed to initialize SQLite learning store at " + configuration.getSqlitePath(), e);
        }
    }

    @Override
    public synchronized OptionalLong recordSubmission(String queryText, HttpServletRequest request, RoutingDestination routingDestination)
    {
        long now = System.currentTimeMillis();
        Optional<QueryProperties> queryProperties = queryProperties(request);
        String sql = """
                INSERT INTO learning_queries (
                    gateway_request_id, created_ms, updated_ms, policy_version, accelerator_release, query_fingerprint,
                    query_text, query_type, resource_group_query_type, parse_success, parse_error, tables_json,
                    catalogs_json, schemas_json, features_json, headers_json, session_json, remote_addr, remote_host,
                    method, request_uri, query_string, user_name, source, catalog, schema_name, requested_routing_group,
                    routing_group, backend_url, external_url, primary_status
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """;
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS)) {
            int i = 1;
            statement.setString(i++, java.util.UUID.randomUUID().toString());
            statement.setLong(i++, now);
            statement.setLong(i++, now);
            statement.setString(i++, configuration.getPolicyVersion());
            statement.setString(i++, configuration.getAcceleratorRelease());
            statement.setString(i++, QueryLearningFeatures.fingerprint(queryText));
            statement.setString(i++, queryText);
            statement.setString(i++, queryProperties.map(QueryProperties::getQueryType).orElse(null));
            statement.setString(i++, queryProperties.map(QueryProperties::getResourceGroupQueryType).orElse(null));
            statement.setInt(i++, queryProperties.map(properties -> properties.isQueryParsingSuccessful() ? 1 : 0).orElse(0));
            statement.setString(i++, queryProperties.flatMap(QueryProperties::getErrorMessage).orElse(null));
            statement.setString(i++, json(queryProperties.map(QueryProperties::getTableNames).orElse(Collections.emptySet())));
            statement.setString(i++, json(queryProperties.map(QueryProperties::getCatalogs).orElse(Collections.emptySet())));
            statement.setString(i++, json(queryProperties.map(QueryProperties::getSchemas).orElse(Collections.emptySet())));
            statement.setString(i++, json(QueryLearningFeatures.extract(queryText, queryProperties)));
            statement.setString(i++, json(headers(request)));
            statement.setString(i++, json(sessionHeaders(request)));
            statement.setString(i++, request.getRemoteAddr());
            statement.setString(i++, request.getRemoteHost());
            statement.setString(i++, request.getMethod());
            statement.setString(i++, request.getRequestURI());
            statement.setString(i++, request.getQueryString());
            statement.setString(i++, firstHeader(request, "X-Trino-User", "X-Presto-User"));
            statement.setString(i++, firstHeader(request, "X-Trino-Source", "X-Presto-Source"));
            statement.setString(i++, firstHeader(request, "X-Trino-Catalog", "X-Presto-Catalog"));
            statement.setString(i++, firstHeader(request, "X-Trino-Schema", "X-Presto-Schema"));
            statement.setString(i++, firstHeader(request, "X-Trino-Routing-Group", "X-Presto-Routing-Group"));
            statement.setString(i++, routingDestination.routingGroup());
            statement.setString(i++, routingDestination.clusterHost());
            statement.setString(i++, routingDestination.externalUrl());
            statement.setString(i++, "SUBMITTED");
            statement.executeUpdate();
            try (java.sql.ResultSet keys = statement.getGeneratedKeys()) {
                if (keys.next()) {
                    return OptionalLong.of(keys.getLong(1));
                }
            }
        }
        catch (SQLException e) {
            log.warn(e, "Failed to record learning query submission");
        }
        return OptionalLong.empty();
    }

    @Override
    public synchronized void recordPrimaryOutcome(OptionalLong queryRecordId, String queryId, int httpStatus, long submitLatencyMs, String status, String errorMessage, String responseBody)
    {
        if (queryRecordId.isEmpty()) {
            return;
        }
        String sql = """
                UPDATE learning_queries
                SET updated_ms = ?, primary_query_id = ?, primary_http_status = ?, primary_status = ?,
                    primary_submit_latency_ms = ?, primary_error = ?, primary_response_json = ?
                WHERE id = ?
                """;
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            int i = 1;
            statement.setLong(i++, System.currentTimeMillis());
            statement.setString(i++, queryId);
            statement.setInt(i++, httpStatus);
            statement.setString(i++, status);
            statement.setLong(i++, submitLatencyMs);
            statement.setString(i++, errorMessage);
            statement.setString(i++, truncate(responseBody));
            statement.setLong(i++, queryRecordId.getAsLong());
            statement.executeUpdate();
        }
        catch (SQLException e) {
            log.warn(e, "Failed to record learning primary outcome");
        }
    }

    @Override
    public synchronized void recordPrimaryProgress(String queryId, int httpStatus, String responseBody)
    {
        if (queryId == null || queryId.isBlank()) {
            return;
        }
        Map<String, Object> body = parseJson(responseBody);
        String state = extractState(body).orElse(null);
        Long runtimeMs = extractRuntimeMs(body).orElse(null);
        long now = System.currentTimeMillis();
        String sql = """
                UPDATE learning_queries
                SET updated_ms = ?, primary_last_seen_ms = ?, primary_http_status = ?,
                    primary_final_state = COALESCE(?, primary_final_state),
                    primary_runtime_ms = COALESCE(?, primary_runtime_ms),
                    primary_response_json = ?
                WHERE primary_query_id = ?
                """;
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            int i = 1;
            statement.setLong(i++, now);
            statement.setLong(i++, now);
            statement.setInt(i++, httpStatus);
            statement.setString(i++, state);
            if (runtimeMs == null) {
                statement.setNull(i++, java.sql.Types.BIGINT);
            }
            else {
                statement.setLong(i++, runtimeMs);
            }
            statement.setString(i++, truncate(responseBody));
            statement.setString(i++, queryId);
            statement.executeUpdate();
        }
        catch (SQLException e) {
            log.warn(e, "Failed to record learning primary progress");
        }
    }

    @Override
    public synchronized OptionalLong recordShadowStart(OptionalLong queryRecordId, String targetRoutingGroup, String targetBackendUrl, String releaseSignature, String backendInfoJson)
    {
        if (queryRecordId.isEmpty()) {
            return OptionalLong.empty();
        }
        long now = System.currentTimeMillis();
        String sql = """
                INSERT INTO learning_shadow_runs (
                    query_record_id, created_ms, updated_ms, target_routing_group, target_backend_url,
                    release_signature, backend_info_json, status
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """;
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS)) {
            int i = 1;
            statement.setLong(i++, queryRecordId.getAsLong());
            statement.setLong(i++, now);
            statement.setLong(i++, now);
            statement.setString(i++, targetRoutingGroup);
            statement.setString(i++, targetBackendUrl);
            statement.setString(i++, releaseSignature);
            statement.setString(i++, truncate(backendInfoJson));
            statement.setString(i++, "SUBMITTED");
            statement.executeUpdate();
            try (java.sql.ResultSet keys = statement.getGeneratedKeys()) {
                if (keys.next()) {
                    return OptionalLong.of(keys.getLong(1));
                }
            }
        }
        catch (SQLException e) {
            log.warn(e, "Failed to record learning shadow start");
        }
        return OptionalLong.empty();
    }

    @Override
    public synchronized void recordShadowSkipped(OptionalLong queryRecordId, String targetRoutingGroup, String reason)
    {
        if (queryRecordId.isEmpty()) {
            return;
        }
        long now = System.currentTimeMillis();
        String sql = """
                INSERT INTO learning_shadow_runs (
                    query_record_id, created_ms, updated_ms, target_routing_group, status, reason
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """;
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            int i = 1;
            statement.setLong(i++, queryRecordId.getAsLong());
            statement.setLong(i++, now);
            statement.setLong(i++, now);
            statement.setString(i++, targetRoutingGroup);
            statement.setString(i++, "SKIPPED");
            statement.setString(i++, reason);
            statement.executeUpdate();
        }
        catch (SQLException e) {
            log.warn(e, "Failed to record skipped learning shadow run");
        }
    }

    @Override
    public synchronized void recordShadowOutcome(OptionalLong shadowRecordId, String status, String queryId, int httpStatus, long submitLatencyMs, long runtimeMs, String finalState, String errorMessage, String responseBody)
    {
        if (shadowRecordId.isEmpty()) {
            return;
        }
        String sql = """
                UPDATE learning_shadow_runs
                SET updated_ms = ?, status = ?, shadow_query_id = ?, http_status = ?, submit_latency_ms = ?,
                    runtime_ms = ?, final_state = ?, error_message = ?, response_json = ?
                WHERE id = ?
                """;
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            int i = 1;
            statement.setLong(i++, System.currentTimeMillis());
            statement.setString(i++, status);
            statement.setString(i++, queryId);
            statement.setInt(i++, httpStatus);
            statement.setLong(i++, submitLatencyMs);
            statement.setLong(i++, runtimeMs);
            statement.setString(i++, finalState);
            statement.setString(i++, errorMessage);
            statement.setString(i++, truncate(responseBody));
            statement.setLong(i++, shadowRecordId.getAsLong());
            statement.executeUpdate();
        }
        catch (SQLException e) {
            log.warn(e, "Failed to record learning shadow outcome");
        }
    }

    @Override
    public synchronized void recordBackendRelease(String releaseSignature, String backendUrl, String backendInfoJson)
    {
        if (releaseSignature == null || releaseSignature.isBlank()) {
            return;
        }
        long now = System.currentTimeMillis();
        String sql = """
                INSERT INTO learning_backend_releases (
                    release_signature, backend_url, first_seen_ms, last_seen_ms, backend_info_json, observation_count
                )
                VALUES (?, ?, ?, ?, ?, 1)
                ON CONFLICT(release_signature) DO UPDATE SET
                    backend_url = excluded.backend_url,
                    last_seen_ms = excluded.last_seen_ms,
                    backend_info_json = excluded.backend_info_json,
                    observation_count = observation_count + 1
                """;
        try (Connection connection = openConnection();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            int i = 1;
            statement.setString(i++, releaseSignature);
            statement.setString(i++, backendUrl);
            statement.setLong(i++, now);
            statement.setLong(i++, now);
            statement.setString(i++, truncate(backendInfoJson));
            statement.executeUpdate();
        }
        catch (SQLException e) {
            log.warn(e, "Failed to record accelerator backend release");
        }
    }

    private Connection openConnection()
            throws SQLException
    {
        Connection connection = DriverManager.getConnection(jdbcUrl);
        try (Statement statement = connection.createStatement()) {
            statement.executeUpdate("PRAGMA busy_timeout=5000");
        }
        return connection;
    }

    private static void addColumnIfMissing(Statement statement, String tableName, String columnDefinition)
            throws SQLException
    {
        try {
            statement.executeUpdate("ALTER TABLE " + tableName + " ADD COLUMN " + columnDefinition);
        }
        catch (SQLException e) {
            if (!e.getMessage().toLowerCase(Locale.ENGLISH).contains("duplicate column name")) {
                throw e;
            }
        }
    }

    private static Optional<QueryProperties> queryProperties(HttpServletRequest request)
    {
        Object properties = request.getAttribute(TRINO_QUERY_PROPERTIES);
        if (properties instanceof QueryProperties queryProperties) {
            return Optional.of(queryProperties);
        }
        return Optional.empty();
    }

    private static Map<String, List<String>> headers(HttpServletRequest request)
    {
        Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Enumeration<String> names = request.getHeaderNames();
        if (names == null) {
            return headers;
        }
        while (names.hasMoreElements()) {
            String name = names.nextElement();
            if (isSensitiveHeader(name)) {
                headers.put(name, List.of("<redacted>"));
            }
            else {
                headers.put(name, Collections.list(request.getHeaders(name)));
            }
        }
        return headers;
    }

    private static Map<String, List<String>> sessionHeaders(HttpServletRequest request)
    {
        Map<String, List<String>> sessionHeaders = new LinkedHashMap<>();
        for (Map.Entry<String, List<String>> entry : headers(request).entrySet()) {
            String lower = entry.getKey().toLowerCase(Locale.ENGLISH);
            if (lower.startsWith("x-presto-") || lower.startsWith("x-trino-")) {
                sessionHeaders.put(entry.getKey(), entry.getValue());
            }
        }
        return sessionHeaders;
    }

    private static boolean isSensitiveHeader(String name)
    {
        String lower = name.toLowerCase(Locale.ENGLISH);
        return lower.equals("authorization") ||
                lower.equals("cookie") ||
                lower.equals("set-cookie") ||
                lower.equals("x-presto-extra-credential") ||
                lower.equals("x-trino-extra-credential");
    }

    private static String firstHeader(HttpServletRequest request, String first, String second)
    {
        String value = request.getHeader(first);
        if (value != null) {
            return value;
        }
        return request.getHeader(second);
    }

    private static Map<String, Object> parseJson(String body)
    {
        if (body == null || body.isBlank()) {
            return Map.of();
        }
        try {
            return OBJECT_MAPPER.readValue(body, new TypeReference<>() {});
        }
        catch (Exception e) {
            return Map.of();
        }
    }

    private static Optional<String> extractState(Map<String, Object> body)
    {
        Object stats = body.get("stats");
        if (stats instanceof Map<?, ?> map) {
            Object state = map.get("state");
            if (state != null) {
                return Optional.of(state.toString());
            }
        }
        return Optional.empty();
    }

    private static Optional<Long> extractRuntimeMs(Map<String, Object> body)
    {
        Object stats = body.get("stats");
        if (stats instanceof Map<?, ?> map) {
            Optional<Long> elapsedTime = longValue(map.get("elapsedTimeMillis"));
            if (elapsedTime.isPresent()) {
                return elapsedTime;
            }
            return longValue(map.get("wallTimeMillis"));
        }
        return longValue(body.get("elapsedTimeMillis"));
    }

    private static Optional<Long> longValue(Object value)
    {
        if (value instanceof Number number) {
            return Optional.of(number.longValue());
        }
        if (value instanceof String string) {
            try {
                return Optional.of(Long.parseLong(string));
            }
            catch (NumberFormatException ignored) {
                return Optional.empty();
            }
        }
        return Optional.empty();
    }

    private static String json(Object value)
    {
        try {
            return OBJECT_MAPPER.writeValueAsString(value);
        }
        catch (JsonProcessingException e) {
            return "{}";
        }
    }

    private static String truncate(String value)
    {
        if (value == null) {
            return null;
        }
        if (value.length() <= MAX_RESPONSE_LENGTH) {
            return value;
        }
        return value.substring(0, MAX_RESPONSE_LENGTH);
    }
}
