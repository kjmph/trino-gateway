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

import com.facebook.presto.sql.tree.AddColumn;
import com.facebook.presto.sql.tree.Analyze;
import com.facebook.presto.sql.tree.Call;
import com.facebook.presto.sql.tree.Commit;
import com.facebook.presto.sql.tree.CreateMaterializedView;
import com.facebook.presto.sql.tree.CreateRole;
import com.facebook.presto.sql.tree.CreateSchema;
import com.facebook.presto.sql.tree.CreateTable;
import com.facebook.presto.sql.tree.CreateTableAsSelect;
import com.facebook.presto.sql.tree.CreateView;
import com.facebook.presto.sql.tree.Deallocate;
import com.facebook.presto.sql.tree.Delete;
import com.facebook.presto.sql.tree.DescribeInput;
import com.facebook.presto.sql.tree.DescribeOutput;
import com.facebook.presto.sql.tree.DropColumn;
import com.facebook.presto.sql.tree.DropMaterializedView;
import com.facebook.presto.sql.tree.DropRole;
import com.facebook.presto.sql.tree.DropSchema;
import com.facebook.presto.sql.tree.DropTable;
import com.facebook.presto.sql.tree.DropView;
import com.facebook.presto.sql.tree.Explain;
import com.facebook.presto.sql.tree.Grant;
import com.facebook.presto.sql.tree.GrantRoles;
import com.facebook.presto.sql.tree.Insert;
import com.facebook.presto.sql.tree.Prepare;
import com.facebook.presto.sql.tree.Query;
import com.facebook.presto.sql.tree.RefreshMaterializedView;
import com.facebook.presto.sql.tree.RenameColumn;
import com.facebook.presto.sql.tree.RenameSchema;
import com.facebook.presto.sql.tree.RenameTable;
import com.facebook.presto.sql.tree.RenameView;
import com.facebook.presto.sql.tree.ResetSession;
import com.facebook.presto.sql.tree.Revoke;
import com.facebook.presto.sql.tree.RevokeRoles;
import com.facebook.presto.sql.tree.Rollback;
import com.facebook.presto.sql.tree.SetProperties;
import com.facebook.presto.sql.tree.SetRole;
import com.facebook.presto.sql.tree.SetSession;
import com.facebook.presto.sql.tree.ShowCatalogs;
import com.facebook.presto.sql.tree.ShowColumns;
import com.facebook.presto.sql.tree.ShowCreate;
import com.facebook.presto.sql.tree.ShowFunctions;
import com.facebook.presto.sql.tree.ShowGrants;
import com.facebook.presto.sql.tree.ShowRoleGrants;
import com.facebook.presto.sql.tree.ShowRoles;
import com.facebook.presto.sql.tree.ShowSchemas;
import com.facebook.presto.sql.tree.ShowSession;
import com.facebook.presto.sql.tree.ShowStats;
import com.facebook.presto.sql.tree.ShowTables;
import com.facebook.presto.sql.tree.StartTransaction;
import com.facebook.presto.sql.tree.Statement;
import com.facebook.presto.sql.tree.Use;
import com.google.common.collect.ImmutableList;
import io.airlift.log.Logger;

import java.util.Map;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.gateway.ha.router.QueryType.ANALYZE;
import static io.trino.gateway.ha.router.QueryType.DATA_DEFINITION;
import static io.trino.gateway.ha.router.QueryType.DELETE;
import static io.trino.gateway.ha.router.QueryType.DESCRIBE;
import static io.trino.gateway.ha.router.QueryType.EXPLAIN;
import static io.trino.gateway.ha.router.QueryType.INSERT;
import static io.trino.gateway.ha.router.QueryType.SELECT;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * Maps Presto SQL AST statement types to resource group query types.
 */
public final class PrestoStatementUtils
{
    private static final Logger log = Logger.get(PrestoStatementUtils.class);

    private PrestoStatementUtils() {}

    private static final Map<Class<? extends Statement>, StatementTypeInfo<? extends Statement>> STATEMENT_QUERY_TYPES = ImmutableList.<StatementTypeInfo<?>>builder()
            .add(basicStatement(Query.class, SELECT))
            .add(basicStatement(Explain.class, EXPLAIN))
            .add(basicStatement(DescribeInput.class, DESCRIBE))
            .add(basicStatement(DescribeOutput.class, DESCRIBE))
            .add(basicStatement(ShowCatalogs.class, DESCRIBE))
            .add(basicStatement(ShowColumns.class, DESCRIBE))
            .add(basicStatement(ShowCreate.class, DESCRIBE))
            .add(basicStatement(ShowFunctions.class, DESCRIBE))
            .add(basicStatement(ShowGrants.class, DESCRIBE))
            .add(basicStatement(ShowRoleGrants.class, DESCRIBE))
            .add(basicStatement(ShowRoles.class, DESCRIBE))
            .add(basicStatement(ShowSchemas.class, DESCRIBE))
            .add(basicStatement(ShowSession.class, DESCRIBE))
            .add(basicStatement(ShowStats.class, DESCRIBE))
            .add(basicStatement(ShowTables.class, DESCRIBE))
            .add(basicStatement(CreateTableAsSelect.class, INSERT))
            .add(basicStatement(RefreshMaterializedView.class, INSERT))
            .add(basicStatement(Insert.class, INSERT))
            .add(basicStatement(Delete.class, DELETE))
            .add(basicStatement(Analyze.class, ANALYZE))
            .add(basicStatement(AddColumn.class, DATA_DEFINITION))
            .add(basicStatement(Call.class, DATA_DEFINITION))
            .add(basicStatement(Commit.class, DATA_DEFINITION))
            .add(basicStatement(CreateMaterializedView.class, DATA_DEFINITION))
            .add(basicStatement(CreateRole.class, DATA_DEFINITION))
            .add(basicStatement(CreateSchema.class, DATA_DEFINITION))
            .add(basicStatement(CreateTable.class, DATA_DEFINITION))
            .add(basicStatement(CreateView.class, DATA_DEFINITION))
            .add(basicStatement(Deallocate.class, DATA_DEFINITION))
            .add(basicStatement(DropColumn.class, DATA_DEFINITION))
            .add(basicStatement(DropMaterializedView.class, DATA_DEFINITION))
            .add(basicStatement(DropRole.class, DATA_DEFINITION))
            .add(basicStatement(DropSchema.class, DATA_DEFINITION))
            .add(basicStatement(DropTable.class, DATA_DEFINITION))
            .add(basicStatement(DropView.class, DATA_DEFINITION))
            .add(basicStatement(Grant.class, DATA_DEFINITION))
            .add(basicStatement(GrantRoles.class, DATA_DEFINITION))
            .add(basicStatement(Prepare.class, DATA_DEFINITION))
            .add(basicStatement(RenameColumn.class, DATA_DEFINITION))
            .add(basicStatement(RenameSchema.class, DATA_DEFINITION))
            .add(basicStatement(RenameTable.class, DATA_DEFINITION))
            .add(basicStatement(RenameView.class, DATA_DEFINITION))
            .add(basicStatement(ResetSession.class, DATA_DEFINITION))
            .add(basicStatement(Revoke.class, DATA_DEFINITION))
            .add(basicStatement(RevokeRoles.class, DATA_DEFINITION))
            .add(basicStatement(Rollback.class, DATA_DEFINITION))
            .add(basicStatement(SetRole.class, DATA_DEFINITION))
            .add(basicStatement(SetSession.class, DATA_DEFINITION))
            .add(basicStatement(SetProperties.class, DATA_DEFINITION))
            .add(basicStatement(StartTransaction.class, DATA_DEFINITION))
            .add(basicStatement(Use.class, DATA_DEFINITION))
            .build().stream()
            .collect(toImmutableMap(StatementTypeInfo::getStatementType, identity()));

    public static String getResourceGroupQueryType(Statement statement)
    {
        StatementTypeInfo<? extends Statement> statementTypeInfo = STATEMENT_QUERY_TYPES.get(statement.getClass());
        if (statementTypeInfo != null) {
            return statementTypeInfo.getQueryType().toString();
        }
        log.warn("Unsupported statement type: %s", statement.getClass());
        return "UNKNOWN";
    }

    private static <T extends Statement> StatementTypeInfo<T> basicStatement(Class<T> statementType, QueryType queryType)
    {
        return new StatementTypeInfo<>(statementType, queryType);
    }

    private static class StatementTypeInfo<T extends Statement>
    {
        private final Class<T> statementType;
        private final QueryType queryType;

        private StatementTypeInfo(Class<T> statementType, QueryType queryType)
        {
            this.statementType = requireNonNull(statementType, "statementType is null");
            this.queryType = requireNonNull(queryType, "queryType is null");
        }

        private Class<T> getStatementType()
        {
            return statementType;
        }

        private QueryType getQueryType()
        {
            return queryType;
        }
    }
}
