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

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.Request;
import io.airlift.log.Logger;
import io.trino.gateway.ha.config.HaGatewayConfiguration;
import io.trino.gateway.ha.config.LearningConfiguration;
import io.trino.gateway.ha.config.ProxyBackendConfiguration;
import io.trino.gateway.ha.config.ProxyResponseConfiguration;
import io.trino.gateway.ha.handler.schema.RoutingDestination;
import io.trino.gateway.ha.router.QueryProperties;
import io.trino.gateway.ha.router.RoutingManager;
import io.trino.gateway.proxyserver.ForProxy;
import io.trino.gateway.proxyserver.ProxyResponseHandler;
import io.trino.gateway.proxyserver.ProxyResponseHandler.ProxyResponse;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.http.HttpServletRequest;

import java.net.URI;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.http.client.Request.Builder.prepareDelete;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static io.airlift.http.client.Request.Builder.preparePost;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.trino.gateway.ha.handler.HttpUtils.TRINO_QUERY_PROPERTIES;
import static jakarta.ws.rs.HttpMethod.POST;
import static jakarta.ws.rs.core.Response.Status.OK;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.list;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;

public class GpuShadowQueryRunner
{
    private static final Logger log = Logger.get(GpuShadowQueryRunner.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private final HttpClient httpClient;
    private final RoutingManager routingManager;
    private final LearningQueryRecorder learningQueryRecorder;
    private final LearningConfiguration configuration;
    private final ProxyResponseConfiguration proxyResponseConfiguration;
    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("gpu-shadow-%s"));
    private final AtomicInteger inFlight = new AtomicInteger();

    @Inject
    public GpuShadowQueryRunner(
            @ForProxy HttpClient httpClient,
            RoutingManager routingManager,
            LearningQueryRecorder learningQueryRecorder,
            HaGatewayConfiguration gatewayConfiguration)
    {
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.routingManager = requireNonNull(routingManager, "routingManager is null");
        this.learningQueryRecorder = requireNonNull(learningQueryRecorder, "learningQueryRecorder is null");
        this.configuration = requireNonNull(gatewayConfiguration.getLearning(), "learningConfiguration is null");
        this.proxyResponseConfiguration = requireNonNull(gatewayConfiguration.getProxyResponseConfiguration(), "proxyResponseConfiguration is null");
    }

    @PreDestroy
    public void shutdown()
    {
        executor.shutdownNow();
    }

    public void maybeSubmitShadowQuery(
            OptionalLong queryRecordId,
            String queryText,
            HttpServletRequest request,
            RoutingDestination primaryRoutingDestination,
            Optional<String> user)
    {
        if (queryRecordId.isEmpty() || !configuration.isEnabled() || !configuration.isShadowEnabled()) {
            return;
        }
        String targetRoutingGroup = configuration.getShadowRoutingGroup();
        Optional<String> skipReason = skipReason(queryText, request, primaryRoutingDestination, targetRoutingGroup);
        if (skipReason.isPresent()) {
            learningQueryRecorder.recordShadowSkipped(queryRecordId, targetRoutingGroup, skipReason.orElseThrow());
            return;
        }
        if (inFlight.get() >= configuration.getShadowMaxInFlight()) {
            learningQueryRecorder.recordShadowSkipped(queryRecordId, targetRoutingGroup, "shadow_max_in_flight");
            return;
        }

        ProxyBackendConfiguration shadowBackend;
        try {
            shadowBackend = routingManager.provideBackendConfiguration(targetRoutingGroup, user.orElse(null));
        }
        catch (RuntimeException e) {
            learningQueryRecorder.recordShadowSkipped(queryRecordId, targetRoutingGroup, "shadow_backend_unavailable: " + e.getMessage());
            return;
        }

        ShadowRequestSnapshot requestSnapshot = ShadowRequestSnapshot.from(request);
        inFlight.incrementAndGet();
        var _ = executor.submit(() -> {
            try {
                runShadowQuery(queryRecordId, queryText, requestSnapshot, targetRoutingGroup, shadowBackend);
            }
            catch (RuntimeException e) {
                log.warn(e, "GPU shadow query failed");
            }
            finally {
                inFlight.decrementAndGet();
            }
        });
    }

    private Optional<String> skipReason(String queryText, HttpServletRequest request, RoutingDestination primaryRoutingDestination, String targetRoutingGroup)
    {
        if (!POST.equals(request.getMethod())) {
            return Optional.of("not_post");
        }
        if (configuration.isShadowOnlyWhenPrimaryRoutingGroupDiffers() && targetRoutingGroup.equals(primaryRoutingDestination.routingGroup())) {
            return Optional.of("primary_already_target_group");
        }
        if (configuration.isShadowSelectOnly() && !isSelectQuery(request)) {
            return Optional.of("not_select");
        }
        if (configuration.getShadowSampleRate() <= 0.0) {
            return Optional.of("shadow_sample_rate_zero");
        }
        if (configuration.getShadowSampleRate() < 1.0 && ThreadLocalRandom.current().nextDouble() >= configuration.getShadowSampleRate()) {
            return Optional.of("shadow_sampled_out");
        }
        if (queryText == null || queryText.isBlank()) {
            return Optional.of("empty_query");
        }
        return Optional.empty();
    }

    private boolean isSelectQuery(HttpServletRequest request)
    {
        Object properties = request.getAttribute(TRINO_QUERY_PROPERTIES);
        if (!(properties instanceof QueryProperties queryProperties)) {
            return false;
        }
        if (!queryProperties.isQueryParsingSuccessful()) {
            return false;
        }
        return "Query".equals(queryProperties.getQueryType()) ||
                "SELECT".equals(queryProperties.getResourceGroupQueryType());
    }

    private void runShadowQuery(OptionalLong queryRecordId, String queryText, ShadowRequestSnapshot request, String targetRoutingGroup, ProxyBackendConfiguration shadowBackend)
    {
        String targetBackendUrl = shadowBackend.getProxyTo();
        BackendInfo backendInfo = fetchBackendInfo(targetBackendUrl);
        learningQueryRecorder.recordBackendRelease(backendInfo.releaseSignature(), targetBackendUrl, backendInfo.infoJson());
        OptionalLong shadowRecordId = learningQueryRecorder.recordShadowStart(queryRecordId, targetRoutingGroup, targetBackendUrl, backendInfo.releaseSignature(), backendInfo.infoJson());
        long started = System.nanoTime();
        long submitStarted = System.nanoTime();
        String queryId = null;
        int statusCode = 0;
        try {
            Request post = preparePost()
                    .setUri(buildUriWithNewCluster(targetBackendUrl, request))
                    .setBodyGenerator(createStaticBodyGenerator(queryText, UTF_8))
                    .setFollowRedirects(false)
                    .build();
            Request postWithHeaders = copyHeaders(request, Request.Builder.fromRequest(post)).build();
            ProxyResponse response = httpClient.execute(postWithHeaders, new ProxyResponseHandler(proxyResponseConfiguration));
            long submitLatencyMs = elapsedMs(submitStarted);
            statusCode = response.statusCode();
            if (statusCode != OK.getStatusCode()) {
                learningQueryRecorder.recordShadowOutcome(shadowRecordId, "SUBMIT_FAILED", null, statusCode, submitLatencyMs, elapsedMs(started), null, response.body(), response.body());
                return;
            }

            Map<String, Object> body = parseJson(response.body());
            queryId = stringValue(body.get("id"));
            String nextUri = stringValue(body.get("nextUri"));
            PollResult pollResult = pollUntilDone(targetBackendUrl, request, queryId, nextUri, started);
            learningQueryRecorder.recordShadowOutcome(
                    shadowRecordId,
                    pollResult.status(),
                    queryId,
                    statusCode,
                    submitLatencyMs,
                    elapsedMs(started),
                    pollResult.finalState(),
                    pollResult.errorMessage(),
                    pollResult.responseBody());
        }
        catch (RuntimeException e) {
            learningQueryRecorder.recordShadowOutcome(shadowRecordId, "ERROR", queryId, statusCode, 0, elapsedMs(started), null, e.getMessage(), null);
        }
    }

    private PollResult pollUntilDone(String targetBackendUrl, ShadowRequestSnapshot originalRequest, String queryId, String nextUri, long started)
    {
        String lastBody = null;
        String finalState = null;
        while (nextUri != null && !nextUri.isBlank()) {
            if (elapsedMs(started) > configuration.getShadowMaxRuntimeSeconds() * 1000L) {
                killQuery(targetBackendUrl, originalRequest, queryId);
                return new PollResult("TIMEOUT", finalState, "shadow timeout", lastBody);
            }
            Request get = prepareGet()
                    .setUri(URI.create(nextUri))
                    .setFollowRedirects(false)
                    .build();
            ProxyResponse response = httpClient.execute(copyHeaders(originalRequest, Request.Builder.fromRequest(get)).build(), new ProxyResponseHandler(proxyResponseConfiguration));
            lastBody = response.body();
            if (response.statusCode() != OK.getStatusCode()) {
                return new PollResult("POLL_FAILED", finalState, "HTTP " + response.statusCode(), lastBody);
            }
            Map<String, Object> body = parseJson(lastBody);
            finalState = extractState(body).orElse(finalState);
            if ("FAILED".equals(finalState)) {
                return new PollResult("FAILED", finalState, extractError(body), lastBody);
            }
            nextUri = stringValue(body.get("nextUri"));
        }
        return new PollResult("FINISHED", finalState == null ? "FINISHED" : finalState, null, lastBody);
    }

    private void killQuery(String targetBackendUrl, ShadowRequestSnapshot originalRequest, String queryId)
    {
        if (queryId == null || queryId.isBlank()) {
            return;
        }
        try {
            Request delete = prepareDelete()
                    .setUri(URI.create(targetBackendUrl + "/v1/query/" + queryId))
                    .setFollowRedirects(false)
                    .build();
            httpClient.execute(copyHeaders(originalRequest, Request.Builder.fromRequest(delete)).build(), new ProxyResponseHandler(proxyResponseConfiguration));
        }
        catch (RuntimeException e) {
            log.warn(e, "Failed to cancel timed-out GPU shadow query %s", queryId);
        }
    }

    private static URI buildUriWithNewCluster(String backendHost, ShadowRequestSnapshot request)
    {
        return URI.create(backendHost + request.requestUri() + (request.queryString() != null ? "?" + request.queryString() : ""));
    }

    private BackendInfo fetchBackendInfo(String targetBackendUrl)
    {
        String configuredRelease = configuration.getAcceleratorRelease();
        String release = configuredRelease == null || configuredRelease.isBlank() ? "unknown" : configuredRelease;
        String body = null;
        try {
            Request request = prepareGet()
                    .setUri(URI.create(targetBackendUrl + "/v1/info"))
                    .setFollowRedirects(false)
                    .build();
            ProxyResponse response = httpClient.execute(request, new ProxyResponseHandler(proxyResponseConfiguration));
            body = response.body();
            release = extractReleaseSignature(body).orElse(release);
        }
        catch (RuntimeException e) {
            log.debug(e, "Could not fetch accelerator backend release from %s", targetBackendUrl);
        }
        return new BackendInfo(release, body);
    }

    private static Optional<String> extractReleaseSignature(String body)
    {
        if (body == null || body.isBlank()) {
            return Optional.empty();
        }
        Map<String, Object> json = parseJson(body);
        Object nodeVersion = json.get("nodeVersion");
        if (nodeVersion instanceof Map<?, ?> map) {
            Object version = map.get("version");
            if (version != null) {
                return Optional.of(version.toString());
            }
        }
        if (nodeVersion != null) {
            return Optional.of(nodeVersion.toString());
        }
        Object version = json.get("version");
        return version == null ? Optional.empty() : Optional.of(version.toString());
    }

    private static Request.Builder copyHeaders(ShadowRequestSnapshot request, Request.Builder builder)
    {
        for (Map.Entry<String, List<String>> entry : request.headers().entrySet()) {
            String name = entry.getKey();
            if (skipForwardedHeader(name)) {
                continue;
            }
            for (String value : entry.getValue()) {
                builder.addHeader(name, value);
            }
        }
        builder.addHeader("X-Gateway-Shadow", "true");
        return builder;
    }

    private static boolean skipForwardedHeader(String name)
    {
        String lower = name.toLowerCase(Locale.ENGLISH);
        return lower.equals("accept-encoding") ||
                lower.equals("host") ||
                lower.equals("content-length") ||
                lower.equals("x-presto-routing-group") ||
                lower.equals("x-trino-routing-group") ||
                lower.startsWith("x-forwarded");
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

    private static String extractError(Map<String, Object> body)
    {
        Object error = body.get("error");
        if (error instanceof Map<?, ?> map) {
            Object message = map.get("message");
            if (message != null) {
                return message.toString();
            }
        }
        return null;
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

    private static String stringValue(Object value)
    {
        return value == null ? null : value.toString();
    }

    private static long elapsedMs(long started)
    {
        return (System.nanoTime() - started) / 1_000_000L;
    }

    private record BackendInfo(String releaseSignature, String infoJson) {}

    private record PollResult(String status, String finalState, String errorMessage, String responseBody) {}

    private record ShadowRequestSnapshot(String requestUri, String queryString, Map<String, List<String>> headers)
    {
        private static ShadowRequestSnapshot from(HttpServletRequest request)
        {
            Map<String, List<String>> headers = new LinkedHashMap<>();
            Enumeration<String> names = request.getHeaderNames();
            if (names != null) {
                for (String name : list(names)) {
                    headers.put(name, List.copyOf(Collections.list(request.getHeaders(name))));
                }
            }
            return new ShadowRequestSnapshot(request.getRequestURI(), request.getQueryString(), Map.copyOf(headers));
        }
    }
}
