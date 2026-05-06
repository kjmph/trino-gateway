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

import io.trino.gateway.ha.router.QueryProperties;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class QueryLearningFeatures
{
    private static final Pattern STRING_LITERAL = Pattern.compile("'(?:''|[^'])*'");
    private static final Pattern NUMBER_LITERAL = Pattern.compile("\\b\\d+(?:\\.\\d+)?\\b");

    private QueryLearningFeatures() {}

    public static String fingerprint(String queryText)
    {
        return sha256(normalize(queryText));
    }

    public static Map<String, Object> extract(String queryText, Optional<QueryProperties> queryProperties)
    {
        String lower = queryText.toLowerCase(Locale.ENGLISH);
        Map<String, Object> features = new LinkedHashMap<>();
        features.put("query_length", queryText.length());
        features.put("normalized_length", normalize(queryText).length());
        features.put("table_count", queryProperties.map(properties -> properties.getTableNames().size()).orElse(0));
        features.put("catalog_count", queryProperties.map(properties -> properties.getCatalogs().size()).orElse(0));
        features.put("schema_count", queryProperties.map(properties -> properties.getSchemas().size()).orElse(0));
        features.put("query_type", queryProperties.map(QueryProperties::getQueryType).orElse(""));
        features.put("resource_group_query_type", queryProperties.map(QueryProperties::getResourceGroupQueryType).orElse(""));
        features.put("parse_success", queryProperties.map(QueryProperties::isQueryParsingSuccessful).orElse(false));
        features.put("joins", countWord(lower, "join"));
        features.put("from_items", countWord(lower, "from"));
        features.put("group_by", contains(lower, "group by"));
        features.put("order_by", contains(lower, "order by"));
        features.put("limit", containsWord(lower, "limit"));
        features.put("with", containsWord(lower, "with"));
        features.put("union", containsWord(lower, "union"));
        features.put("intersect", containsWord(lower, "intersect"));
        features.put("except", containsWord(lower, "except"));
        features.put("distinct", containsWord(lower, "distinct"));
        features.put("exists", containsWord(lower, "exists"));
        features.put("not_exists", contains(lower, "not exists"));
        features.put("in_predicate", containsWord(lower, "in"));
        features.put("like_predicate", containsWord(lower, "like"));
        features.put("between_predicate", containsWord(lower, "between"));
        features.put("case_expression", containsWord(lower, "case"));
        features.put("window_over", containsWord(lower, "over"));
        features.put("aggregate_functions", aggregateFunctionCount(lower));
        return features;
    }

    private static String normalize(String queryText)
    {
        String normalized = STRING_LITERAL.matcher(queryText).replaceAll("?");
        normalized = NUMBER_LITERAL.matcher(normalized).replaceAll("?");
        return normalized.replaceAll("\\s+", " ").trim().toLowerCase(Locale.ENGLISH);
    }

    private static int aggregateFunctionCount(String lower)
    {
        return countWord(lower, "sum") +
                countWord(lower, "avg") +
                countWord(lower, "count") +
                countWord(lower, "min") +
                countWord(lower, "max");
    }

    private static boolean contains(String lower, String text)
    {
        return lower.contains(text);
    }

    private static boolean containsWord(String lower, String word)
    {
        return Pattern.compile("\\b" + Pattern.quote(word) + "\\b").matcher(lower).find();
    }

    private static int countWord(String lower, String word)
    {
        Matcher matcher = Pattern.compile("\\b" + Pattern.quote(word) + "\\b").matcher(lower);
        int count = 0;
        while (matcher.find()) {
            count++;
        }
        return count;
    }

    private static String sha256(String text)
    {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(text.getBytes(StandardCharsets.UTF_8));
            StringBuilder builder = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                builder.append(String.format("%02x", b));
            }
            return builder.toString();
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }
}
