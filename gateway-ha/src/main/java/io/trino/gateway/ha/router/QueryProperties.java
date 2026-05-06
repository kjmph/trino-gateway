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

import java.util.Optional;
import java.util.Set;

/**
 * Interface for query metadata extracted from SQL parsing.
 * Implementations exist for both Trino and Presto SQL dialects.
 */
public interface QueryProperties
{
    String getBody();

    String getQueryType();

    String getResourceGroupQueryType();

    Optional<String> getDefaultCatalog();

    Optional<String> getDefaultSchema();

    Set<String> getCatalogs();

    Set<String> getSchemas();

    Set<String> getCatalogSchemas();

    boolean isNewQuerySubmission();

    boolean isQueryParsingSuccessful();

    Optional<String> getErrorMessage();

    Optional<String> getQueryId();

    boolean tablesContains(String testName);

    /**
     * Returns table names as strings (catalog.schema.table format).
     */
    Set<String> getTableNames();
}
