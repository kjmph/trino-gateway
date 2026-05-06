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

import io.trino.gateway.ha.handler.schema.RoutingDestination;
import jakarta.servlet.http.HttpServletRequest;

import java.util.OptionalLong;

public interface LearningQueryRecorder
{
    OptionalLong recordSubmission(String queryText, HttpServletRequest request, RoutingDestination routingDestination);

    void recordPrimaryOutcome(OptionalLong queryRecordId, String queryId, int httpStatus, long submitLatencyMs, String status, String errorMessage, String responseBody);

    void recordPrimaryProgress(String queryId, int httpStatus, String responseBody);

    OptionalLong recordShadowStart(OptionalLong queryRecordId, String targetRoutingGroup, String targetBackendUrl, String releaseSignature, String backendInfoJson);

    void recordShadowSkipped(OptionalLong queryRecordId, String targetRoutingGroup, String reason);

    void recordShadowOutcome(OptionalLong shadowRecordId, String status, String queryId, int httpStatus, long submitLatencyMs, long runtimeMs, String finalState, String errorMessage, String responseBody);

    void recordBackendRelease(String releaseSignature, String backendUrl, String backendInfoJson);
}
