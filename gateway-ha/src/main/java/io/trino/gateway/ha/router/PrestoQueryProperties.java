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

import com.facebook.presto.sql.parser.ParsingOptions;
import com.facebook.presto.sql.parser.SqlParser;
import com.facebook.presto.sql.tree.AddColumn;
import com.facebook.presto.sql.tree.Analyze;
import com.facebook.presto.sql.tree.Call;
import com.facebook.presto.sql.tree.CreateMaterializedView;
import com.facebook.presto.sql.tree.CreateSchema;
import com.facebook.presto.sql.tree.CreateTable;
import com.facebook.presto.sql.tree.CreateTableAsSelect;
import com.facebook.presto.sql.tree.CreateView;
import com.facebook.presto.sql.tree.DropSchema;
import com.facebook.presto.sql.tree.DropTable;
import com.facebook.presto.sql.tree.Execute;
import com.facebook.presto.sql.tree.Expression;
import com.facebook.presto.sql.tree.Identifier;
import com.facebook.presto.sql.tree.Insert;
import com.facebook.presto.sql.tree.Node;
import com.facebook.presto.sql.tree.QualifiedName;
import com.facebook.presto.sql.tree.Query;
import com.facebook.presto.sql.tree.RenameSchema;
import com.facebook.presto.sql.tree.RenameTable;
import com.facebook.presto.sql.tree.RenameView;
import com.facebook.presto.sql.tree.SetProperties;
import com.facebook.presto.sql.tree.ShowColumns;
import com.facebook.presto.sql.tree.ShowCreate;
import com.facebook.presto.sql.tree.ShowSchemas;
import com.facebook.presto.sql.tree.ShowTables;
import com.facebook.presto.sql.tree.Statement;
import com.facebook.presto.sql.tree.StringLiteral;
import com.facebook.presto.sql.tree.Table;
import com.facebook.presto.sql.tree.TableFunctionInvocation;
import com.facebook.presto.sql.tree.WithQuery;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.log.Logger;
import jakarta.ws.rs.HttpMethod;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.MediaType;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URLDecoder;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static com.facebook.presto.sql.parser.ParsingOptions.DecimalLiteralTreatment.AS_DOUBLE;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;

/**
 * Query properties extracted using Presto's SQL parser.
 * Mirrors TrinoQueryProperties but uses com.facebook.presto.sql.parser.
 */
public class PrestoQueryProperties
        implements QueryProperties
{
    public static final String PRESTO_CATALOG_HEADER_NAME = "X-Presto-Catalog";
    public static final String PRESTO_SCHEMA_HEADER_NAME = "X-Presto-Schema";
    public static final String PRESTO_PREPARED_STATEMENT_HEADER_NAME = "X-Presto-Prepared-Statement";

    private final Logger log = Logger.get(PrestoQueryProperties.class);
    private final int maxBodySize;
    private final Optional<String> defaultCatalog;
    private final Optional<String> defaultSchema;

    private String body = "";
    private String queryType = "";
    private String resourceGroupQueryType = "";
    private Set<QualifiedName> tables = ImmutableSet.of();
    private Set<String> catalogs = ImmutableSet.of();
    private Set<String> schemas = ImmutableSet.of();
    private Set<String> catalogSchemas = ImmutableSet.of();
    private boolean isNewQuerySubmission;
    private Optional<String> errorMessage = Optional.empty();
    private Optional<String> queryId = Optional.empty();

    @JsonCreator
    public PrestoQueryProperties(
            @JsonProperty("body") String body,
            @JsonProperty("queryType") String queryType,
            @JsonProperty("resourceGroupQueryType") String resourceGroupQueryType,
            @JsonProperty("tables") List<String> tables,
            @JsonProperty("defaultCatalog") Optional<String> defaultCatalog,
            @JsonProperty("defaultSchema") Optional<String> defaultSchema,
            @JsonProperty("catalogs") Set<String> catalogs,
            @JsonProperty("schemas") Set<String> schemas,
            @JsonProperty("catalogSchemas") Set<String> catalogSchemas,
            @JsonProperty("isNewQuerySubmission") boolean isNewQuerySubmission,
            @JsonProperty("errorMessage") Optional<String> errorMessage)
    {
        this.body = requireNonNullElse(body, "");
        this.queryType = requireNonNullElse(queryType, "");
        this.resourceGroupQueryType = resourceGroupQueryType;
        List<String> defaultTables = ImmutableList.of();
        this.tables = requireNonNullElse(tables, defaultTables).stream().map(QualifiedName::of).collect(Collectors.toSet());
        this.defaultCatalog = requireNonNullElse(defaultCatalog, Optional.empty());
        this.defaultSchema = requireNonNullElse(defaultSchema, Optional.empty());
        this.catalogs = requireNonNullElse(catalogs, ImmutableSet.of());
        this.schemas = requireNonNullElse(schemas, ImmutableSet.of());
        this.catalogSchemas = requireNonNullElse(catalogSchemas, ImmutableSet.of());
        this.isNewQuerySubmission = isNewQuerySubmission;
        this.errorMessage = requireNonNullElse(errorMessage, Optional.empty());
        this.maxBodySize = -1;
    }

    public PrestoQueryProperties()
    {
        this("", "", "", ImmutableList.of(), Optional.empty(), Optional.empty(),
                ImmutableSet.of(), ImmutableSet.of(), ImmutableSet.of(), false, Optional.empty());
    }

    public PrestoQueryProperties(ContainerRequestContext requestContext, int maxBodySize)
    {
        requireNonNull(requestContext, "requestContext is null");
        this.maxBodySize = maxBodySize;

        defaultCatalog = Optional.ofNullable(requestContext.getHeaderString(PRESTO_CATALOG_HEADER_NAME));
        defaultSchema = Optional.ofNullable(requestContext.getHeaderString(PRESTO_SCHEMA_HEADER_NAME));
        if (requestContext.getMethod().equals(HttpMethod.POST)) {
            isNewQuerySubmission = true;
            processRequestBody(requestContext);
        }
    }

    private void processRequestBody(BufferedReader reader, Map<String, String> preparedStatements)
    {
        try (reader) {
            if (reader == null) {
                log.warn("HTTP request returned null reader");
                body = "";
                return;
            }

            SqlParser parser = new SqlParser();
            reader.mark(maxBodySize);
            char[] buffer = new char[maxBodySize];
            int nChars = reader.read(buffer, 0, maxBodySize);
            reader.reset();
            if (nChars <= 0) {
                log.warn("query text is empty");
                return;
            }
            if (nChars == maxBodySize) {
                log.warn("Query length greater or equal to maxBodySize detected");
                return;
            }
            body = String.valueOf(buffer, 0, nChars);

            Statement statement = parser.createStatement(body, ParsingOptions.builder().setDecimalLiteralTreatment(AS_DOUBLE).build());
            if (statement.getClass() == Execute.class) {
                String statementName = ((Execute) statement).getName().getValue();
                if (!preparedStatements.containsKey(statementName)) {
                    log.error("No prepared statement matching execute: %s", body);
                    queryType = "Execute";
                    return;
                }
                body = preparedStatements.get(statementName);
                statement = parser.createStatement(body, ParsingOptions.builder().setDecimalLiteralTreatment(AS_DOUBLE).build());
            }

            queryType = statement.getClass().getSimpleName();
            resourceGroupQueryType = PrestoStatementUtils.getResourceGroupQueryType(statement);
            ImmutableSet.Builder<QualifiedName> tableBuilder = ImmutableSet.builder();
            ImmutableSet.Builder<String> catalogBuilder = ImmutableSet.builder();
            ImmutableSet.Builder<String> schemaBuilder = ImmutableSet.builder();
            ImmutableSet.Builder<String> catalogSchemaBuilder = ImmutableSet.builder();
            Set<QualifiedName> temporaryTables = new HashSet<>();

            visitNode(statement, tableBuilder, catalogBuilder, schemaBuilder, catalogSchemaBuilder, temporaryTables);
            tables = tableBuilder.build();
            catalogBuilder.addAll(tables.stream().map(q -> q.getParts().getFirst()).iterator());
            catalogs = catalogBuilder.build();
            schemaBuilder.addAll(tables.stream().map(q -> q.getParts().get(1)).iterator());
            schemas = schemaBuilder.build();
            catalogSchemaBuilder.addAll(
                    tables.stream().map(qualifiedName -> format("%s.%s", qualifiedName.getParts().getFirst(), qualifiedName.getParts().get(1))).iterator());
            catalogSchemas = catalogSchemaBuilder.build();
        }
        catch (IOException e) {
            log.warn("Error extracting request body: %s", e.getMessage());
            errorMessage = Optional.of(e.getMessage());
        }
        catch (com.facebook.presto.sql.parser.ParsingException e) {
            log.info("Could not parse request body as SQL: %s; Message: %s", body, e.getMessage());
            errorMessage = Optional.of(e.getMessage());
        }
        catch (RequestParsingException e) {
            log.warn(e, "Error parsing request for rules");
            errorMessage = Optional.of(e.getMessage());
        }
    }

    private void processRequestBody(ContainerRequestContext requestContext)
    {
        if (!requestContext.hasEntity()) {
            return;
        }

        MediaType mediaType = requestContext.getMediaType();
        if (mediaType == null) {
            return;
        }

        String charset = mediaType.getParameters().get("charset");
        if (charset == null) {
            log.debug("charset is not set in the request");
            return;
        }

        if (!UTF_8.name().equalsIgnoreCase(charset)) {
            log.debug("Request charset is not UTF-8 (%s), skipping query parsing", charset);
            return;
        }

        InputStream entityStream = requestContext.getEntityStream();
        try (InputStreamReader entityReader = new InputStreamReader(entityStream, UTF_8);
                BufferedReader reader = new BufferedReader(entityReader)) {
            processRequestBody(reader, getPreparedStatements(requestContext));
        }
        catch (IOException e) {
            log.warn("Error extracting request body: %s", e.getMessage());
            errorMessage = Optional.of(e.getMessage());
        }
        catch (com.facebook.presto.sql.parser.ParsingException e) {
            log.info("Could not parse request body as SQL: %s; Message: %s", body, e.getMessage());
            errorMessage = Optional.of(e.getMessage());
        }
        catch (RequestParsingException e) {
            log.warn(e, "Error parsing request for rules");
            errorMessage = Optional.of(e.getMessage());
        }
    }

    private Map<String, String> getPreparedStatements(Enumeration<String> headers)
            throws RequestParsingException
    {
        ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();
        if (headers == null) {
            return builder.build();
        }
        while (headers.hasMoreElements()) {
            String[] parts = headers.nextElement().split(",");
            for (String part : parts) {
                String[] nameValue = part.split("=");
                if (nameValue.length != 2) {
                    throw new RequestParsingException(format("preparedStatement must be formatted as name=value, but is %s", part));
                }
                builder.put(URLDecoder.decode(nameValue[0], UTF_8), URLDecoder.decode(nameValue[1], UTF_8));
            }
        }
        return builder.build();
    }

    private Map<String, String> getPreparedStatements(ContainerRequestContext requestContext)
            throws RequestParsingException
    {
        if (requestContext.getHeaders() == null) {
            return ImmutableMap.of();
        }
        List<String> headers = requestContext.getHeaders().get(PRESTO_PREPARED_STATEMENT_HEADER_NAME);
        if (headers == null || headers.isEmpty()) {
            return ImmutableMap.of();
        }
        return getPreparedStatements(Collections.enumeration(headers));
    }

    private void visitNode(Node node, ImmutableSet.Builder<QualifiedName> tableBuilder,
            ImmutableSet.Builder<String> catalogBuilder,
            ImmutableSet.Builder<String> schemaBuilder,
            ImmutableSet.Builder<String> catalogSchemaBuilder,
            Set<QualifiedName> temporaryTables)
            throws RequestParsingException
    {
        if (node instanceof AddColumn s) {
            tableBuilder.add(qualifyName(s.getName()));
        }
        else if (node instanceof Analyze s) {
            tableBuilder.add(qualifyName(s.getTableName()));
        }
        else if (node instanceof Call call) {
            queryId = extractQueryIdFromCall(call);
        }
        else if (node instanceof CreateMaterializedView s) {
            tableBuilder.add(qualifyName(s.getName()));
        }
        else if (node instanceof CreateSchema s) {
            setCatalogAndSchemaNameFromSchemaQualifiedName(Optional.of(s.getSchemaName()), catalogBuilder, schemaBuilder, catalogSchemaBuilder);
        }
        else if (node instanceof CreateTable s) {
            tableBuilder.add(qualifyName(s.getName()));
        }
        else if (node instanceof CreateView s) {
            tableBuilder.add(qualifyName(s.getName()));
        }
        else if (node instanceof CreateTableAsSelect s) {
            tableBuilder.add(qualifyName(s.getName()));
        }
        else if (node instanceof DropSchema s) {
            setCatalogAndSchemaNameFromSchemaQualifiedName(Optional.of(s.getSchemaName()), catalogBuilder, schemaBuilder, catalogSchemaBuilder);
        }
        else if (node instanceof DropTable s) {
            tableBuilder.add(qualifyName(s.getTableName()));
        }
        else if (node instanceof Insert s) {
            tableBuilder.add(qualifyName(s.getTarget()));
        }
        else if (node instanceof Query q) {
            q.getWith().ifPresent(with -> temporaryTables.addAll(
                    with.getQueries().stream()
                            .map(WithQuery::getName)
                            .map(Identifier::getValue)
                            .map(QualifiedName::of)
                            .toList()));
        }
        else if (node instanceof RenameSchema s) {
            setCatalogAndSchemaNameFromSchemaQualifiedName(Optional.of(s.getSource()), catalogBuilder, schemaBuilder, catalogSchemaBuilder);
            QualifiedName targetSchema;
            if (s.getSource().getParts().size() == 1) {
                if (defaultCatalog.isPresent()) {
                    targetSchema = QualifiedName.of(defaultCatalog.orElseThrow(), s.getTarget().getValue());
                }
                else {
                    errorMessage = Optional.of("defaultCatalog is not present");
                    return;
                }
            }
            else {
                targetSchema = QualifiedName.of(s.getSource().getParts().getFirst(), s.getTarget().getValue());
            }
            setCatalogAndSchemaNameFromSchemaQualifiedName(Optional.of(targetSchema), catalogBuilder, schemaBuilder, catalogSchemaBuilder);
        }
        else if (node instanceof RenameTable s) {
            QualifiedName qualifiedSource = qualifyName(s.getSource());
            tableBuilder.add(qualifiedSource);
            QualifiedName target = s.getTarget();
            if (target.getParts().size() == 1) {
                tableBuilder.add(QualifiedName.of(qualifiedSource.getParts().getFirst(), qualifiedSource.getParts().get(1), target.getParts().getFirst()));
            }
            else {
                tableBuilder.add(QualifiedName.of(qualifiedSource.getParts().getFirst(), target.getParts().getFirst(), target.getParts().get(1)));
            }
        }
        else if (node instanceof RenameView s) {
            QualifiedName qualifiedSource = qualifyName(s.getSource());
            tableBuilder.add(qualifiedSource);
            QualifiedName target = s.getTarget();
            if (target.getParts().size() == 1) {
                tableBuilder.add(QualifiedName.of(qualifiedSource.getParts().getFirst(), qualifiedSource.getParts().get(1), target.getParts().getFirst()));
            }
            else {
                tableBuilder.add(QualifiedName.of(qualifiedSource.getParts().getFirst(), target.getParts().getFirst(), target.getParts().get(1)));
            }
        }
        else if (node instanceof SetProperties s) {
            tableBuilder.add(qualifyName(s.getTableName()));
        }
        else if (node instanceof ShowColumns s) {
            tableBuilder.add(qualifyName(s.getTable()));
        }
        else if (node instanceof ShowCreate s) {
            if (s.getType() == ShowCreate.Type.SCHEMA) {
                setCatalogAndSchemaNameFromSchemaQualifiedName(Optional.of(s.getName()), catalogBuilder, schemaBuilder, catalogSchemaBuilder);
            }
            else {
                tableBuilder.add(qualifyName(s.getName()));
            }
        }
        else if (node instanceof ShowSchemas s) {
            catalogBuilder.add(s.getCatalog().map(Identifier::getValue).or(() -> defaultCatalog).orElseThrow(this::unsetDefaultExceptionSupplier));
        }
        else if (node instanceof ShowTables s) {
            setCatalogAndSchemaNameFromSchemaQualifiedName(s.getSchema(), catalogBuilder, schemaBuilder, catalogSchemaBuilder);
        }
        else if (node instanceof Table s) {
            if (!temporaryTables.contains(s.getName())) {
                tableBuilder.add(qualifyName(s.getName()));
            }
        }
        else if (node instanceof TableFunctionInvocation s) {
            tableBuilder.add(qualifyName(s.getName()));
        }
        // Recurse into children
        for (Node child : node.getChildren()) {
            visitNode(child, tableBuilder, catalogBuilder, schemaBuilder, catalogSchemaBuilder, temporaryTables);
        }
    }

    private Optional<String> extractQueryIdFromCall(Call call)
            throws RequestParsingException
    {
        QualifiedName callName = qualifyName(call.getName());
        if (callName.equals(QualifiedName.of("system", "runtime", "kill_query"))) {
            Expression argument = call.getArguments().getFirst().getValue();
            if (argument instanceof StringLiteral literal) {
                return Optional.of(literal.getValue());
            }
        }
        return Optional.empty();
    }

    private void setCatalogAndSchemaNameFromSchemaQualifiedName(
            Optional<QualifiedName> schemaOptional,
            ImmutableSet.Builder<String> catalogBuilder,
            ImmutableSet.Builder<String> schemaBuilder,
            ImmutableSet.Builder<String> catalogSchemaBuilder)
            throws RequestParsingException
    {
        if (schemaOptional.isEmpty()) {
            schemaBuilder.add(defaultSchema.orElseThrow(this::unsetDefaultExceptionSupplier));
            catalogBuilder.add(defaultCatalog.orElseThrow(this::unsetDefaultExceptionSupplier));
            catalogSchemaBuilder.add(format("%s.%s", defaultCatalog.orElseThrow(this::unsetDefaultExceptionSupplier),
                    defaultSchema.orElseThrow(this::unsetDefaultExceptionSupplier)));
        }
        else {
            QualifiedName schema = schemaOptional.orElseThrow();
            switch (schema.getParts().size()) {
                case 1 -> {
                    schemaBuilder.add(schema.getParts().getFirst());
                    catalogBuilder.add(defaultCatalog.orElseThrow(this::unsetDefaultExceptionSupplier));
                    catalogSchemaBuilder.add(format("%s.%s", defaultCatalog.orElseThrow(this::unsetDefaultExceptionSupplier), schema.getParts().getFirst()));
                }
                case 2 -> {
                    schemaBuilder.add(schema.getParts().get(1));
                    catalogBuilder.add(schema.getParts().getFirst());
                    catalogSchemaBuilder.add(format("%s.%s", schema.getParts().getFirst(), schema.getParts().getLast()));
                }
                default -> log.error("Schema has >2 parts: %s", schema);
            }
        }
    }

    private RequestParsingException unsetDefaultExceptionSupplier()
    {
        return new RequestParsingException("Name not fully qualified");
    }

    private QualifiedName qualifyName(QualifiedName name)
            throws RequestParsingException
    {
        List<String> nameParts = name.getParts();
        return switch (nameParts.size()) {
            case 1 -> QualifiedName.of(defaultCatalog.orElseThrow(this::unsetDefaultExceptionSupplier), defaultSchema.orElseThrow(this::unsetDefaultExceptionSupplier), nameParts.getFirst());
            case 2 -> QualifiedName.of(defaultCatalog.orElseThrow(this::unsetDefaultExceptionSupplier), nameParts.getFirst(), nameParts.get(1));
            case 3 -> QualifiedName.of(nameParts.getFirst(), nameParts.get(1), nameParts.get(2));
            default -> throw new RequestParsingException("Unexpected qualified name: " + name.getParts());
        };
    }

    @Override
    @JsonProperty
    public String getBody()
    {
        return body;
    }

    @Override
    @JsonProperty
    public String getQueryType()
    {
        return queryType;
    }

    @Override
    @JsonProperty
    public String getResourceGroupQueryType()
    {
        return resourceGroupQueryType;
    }

    @Override
    @JsonProperty
    public Optional<String> getDefaultSchema()
    {
        return defaultSchema;
    }

    @Override
    @JsonProperty
    public Optional<String> getDefaultCatalog()
    {
        return defaultCatalog;
    }

    @Override
    @JsonProperty
    public Set<String> getCatalogs()
    {
        return catalogs;
    }

    @Override
    @JsonProperty
    public Set<String> getSchemas()
    {
        return schemas;
    }

    @Override
    @JsonProperty
    public Set<String> getCatalogSchemas()
    {
        return catalogSchemas;
    }

    @Override
    @JsonProperty("isNewQuerySubmission")
    public boolean isNewQuerySubmission()
    {
        return isNewQuerySubmission;
    }

    @Override
    @JsonProperty("isQueryParsingSuccessful")
    public boolean isQueryParsingSuccessful()
    {
        return errorMessage.isEmpty();
    }

    @Override
    @JsonProperty
    public Optional<String> getErrorMessage()
    {
        return errorMessage;
    }

    @Override
    @JsonIgnore
    public Optional<String> getQueryId()
    {
        return queryId;
    }

    @Override
    public boolean tablesContains(String testName)
    {
        try {
            String[] parts = testName.split("\\.");
            return tables.contains(QualifiedName.of(parts[0], java.util.Arrays.copyOfRange(parts, 1, parts.length)));
        }
        catch (Exception e) {
            return false;
        }
    }

    @Override
    @JsonProperty("tables")
    public Set<String> getTableNames()
    {
        return tables.stream().map(QualifiedName::toString).collect(toImmutableSet());
    }
}
