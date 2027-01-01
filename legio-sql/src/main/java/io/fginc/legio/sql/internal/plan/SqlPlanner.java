package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlRefusedException;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlStep;
import io.fginc.legio.sql.SqlType;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import org.apache.calcite.avatica.util.Casing;
import org.apache.calcite.config.CalciteConnectionConfigImpl;
import org.apache.calcite.config.CalciteConnectionProperty;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.validate.SqlConformance;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.calcite.sql.validate.SqlDelegatingConformance;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.sql2rel.StandardConvertletTable;

/**
 * From SQL text to a dataset: Calcite parses, resolves names and types, and writes the relational plan;
 * {@link Translator} turns the plan into dataset operations.
 *
 * <p>Calcite is told to simplify nothing by itself. It adds no conversion to make types agree, so that text is never
 * compared with a number, and rewrites no condition.
 */
public final class SqlPlanner {

    /** Longest query accepted, in characters: the time Calcite takes grows with the square of the operators. */
    static final int MAX_LENGTH = 100_000;

    /** The standard, and {@code !=}. */
    private static final SqlConformance CONFORMANCE = new SqlDelegatingConformance(SqlConformanceEnum.DEFAULT) {
        @Override
        public boolean isBangEqualAllowed() {
            return true;
        }
    };

    private static final SqlParser.Config PARSER = SqlParser.config()
            .withUnquotedCasing(Casing.UNCHANGED)
            .withQuotedCasing(Casing.UNCHANGED)
            .withCaseSensitive(false)
            .withConformance(CONFORMANCE);

    private static final SqlValidator.Config VALIDATOR = SqlValidator.Config.DEFAULT
            .withConformance(CONFORMANCE)
            .withTypeCoercionEnabled(false)
            .withIdentifierExpansion(true);

    private static final SqlToRelConverter.Config CONVERTER = SqlToRelConverter.config()
            .withExpand(false)
            .withTrimUnusedFields(false)
            .withInSubQueryThreshold(Integer.MAX_VALUE)
            .withRelBuilderConfigTransform(c -> c.withSimplify(false).withSimplifyLimit(false));

    private SqlPlanner() {}

    /**
     * @param rows      hold the columns of {@code schema}, in this order
     * @param steps     how {@code rows} are computed
     * @param stoppable whether a reader that needs the first rows only can leave out the others: none of them can fail
     */
    public record Result(SqlSchema schema, Dataset<Row> rows, List<SqlStep> steps, boolean stoppable) {}

    /**
     * @param broadcastLimit most bytes of a table copied to every member for a join, 0 for never
     * @throws SqlRefusedException when the query is not valid or not supported
     */
    public static Result plan(
            Datasets datasets, Collection<Table> tables, long broadcastLimit, String sql, List<?> values) {
        try {
            SqlSelect parsed = parse(tables, sql, new Parameters(values));
            // Before the validator rewrites the query.
            List<String> tableNames = Syntax.names(parsed.getFrom());
            RelNode plan = relational(parsed, tables);
            SqlSchema schema = schema(plan.getRowType());
            return new Translator(datasets, broadcastLimit, tableNames).result(plan, schema);
        } catch (StackOverflowError e) {
            throw tooDeep(e);
        }
    }

    public static List<SqlType> parameterTypes(Collection<Table> tables, String sql) {
        Parameters parameters = new Parameters(null);
        parse(tables, sql, parameters);
        return parameters.types();
    }

    private static SqlSelect parse(Collection<Table> tables, String sql, Parameters parameters) {
        if (sql.length() > MAX_LENGTH) {
            throw new SqlRefusedException(
                    "Unsupported SQL: a query of " + sql.length() + " characters, the limit is " + MAX_LENGTH);
        }
        try {
            return Syntax.check(SqlParser.create(sql, PARSER).parseStmt(), tables, parameters);
        } catch (SqlParseException e) {
            if (e.getCause() instanceof StackOverflowError) {
                throw tooDeep(e);
            }
            SqlParserPos at = e.getPos();
            throw new SqlRefusedException(
                    "Not valid SQL: " + firstLine(e.getMessage()),
                    at == null ? 0 : at.getLineNum(),
                    at == null ? 0 : at.getColumnNum(),
                    e);
        } catch (StackOverflowError e) {
            throw tooDeep(e);
        }
    }

    private static SqlRefusedException tooDeep(Throwable cause) {
        return new SqlRefusedException("Unsupported SQL: a query nested too deep", cause);
    }

    private static RelNode relational(SqlNode parsed, Collection<Table> tables) {
        var types = Types.factory();
        CalciteSchema root = CalciteSchema.createRootSchema(false, false);
        for (Table table : tables) {
            root.add(table.name(), new Declared(table));
        }
        Properties properties = new Properties();
        properties.setProperty(CalciteConnectionProperty.CASE_SENSITIVE.camelName(), "false");
        CalciteCatalogReader catalog =
                new CalciteCatalogReader(root, List.of(), types, new CalciteConnectionConfigImpl(properties));
        SqlValidator validator =
                SqlValidatorUtil.newValidator(SqlStdOperatorTable.instance(), catalog, types, VALIDATOR);
        SqlNode valid;
        try {
            valid = validator.validate(parsed);
        } catch (CalciteContextException e) {
            throw new SqlRefusedException(
                    "Not valid SQL: " + firstLine(e.getMessage()), e.getPosLine(), e.getPosColumn(), e);
        } catch (RuntimeException e) {
            throw new SqlRefusedException("Not valid SQL: " + firstLine(e.getMessage()), e);
        }
        checkConversions(valid, validator);
        try {
            RelOptCluster cluster =
                    RelOptCluster.create(new HepPlanner(HepProgram.builder().build()), new RexBuilder(types));
            SqlToRelConverter converter = new SqlToRelConverter(
                    (type, query, schema, view) -> null,
                    validator,
                    catalog,
                    cluster,
                    StandardConvertletTable.INSTANCE,
                    CONVERTER);
            RelNode plan = converter.convertQuery(valid, false, true).rel;
            RelDataType named = validator.getValidatedNodeType(valid);
            checkNames(named);
            return plan;
        } catch (SqlRefusedException e) {
            throw e;
        } catch (RuntimeException | AssertionError e) {
            throw new SqlRefusedException("Unsupported SQL: " + e.getMessage(), e);
        }
    }

    /** Without the list of all the words or types Calcite would have accepted. */
    private static String firstLine(String message) {
        return String.valueOf(message).lines().findFirst().orElse("");
    }

    /** Checks the conversions written in the query: Calcite computes those of literals itself, rounding them. */
    private static void checkConversions(SqlNode valid, SqlValidator validator) {
        valid.accept(new SqlBasicVisitor<Void>() {
            @Override
            public Void visit(SqlCall call) {
                if (call.getKind() == SqlKind.CAST) {
                    var from = Types.fromCalcite(validator.getValidatedNodeType(call.operand(0)));
                    var to = Types.fromCalcite(validator.getValidatedNodeType(call));
                    // A length is not checked: no conversion of a text is accepted.
                    boolean text = from != null && from.equals(SqlType.VARCHAR);
                    if (from != null && (text || !Types.widens(from, to))) {
                        throw Syntax.refused("CAST from " + from + " to " + to, call);
                    }
                }
                return super.visit(call);
            }
        });
    }

    /** A {@link Row} finds a column whatever its case: two of the same name would hide one. */
    private static void checkNames(RelDataType result) {
        Set<String> names = new HashSet<>();
        for (String name : result.getFieldNames()) {
            if (name.isBlank()) {
                throw new SqlRefusedException("A result column without a name: give it another alias");
            }
            if (!names.add(name.toLowerCase(Locale.ROOT))) {
                throw new SqlRefusedException("Two result columns named '" + name + "': give one an alias");
            }
        }
    }

    private static SqlSchema schema(RelDataType result) {
        return new SqlSchema(result.getFieldList().stream()
                .map(field -> {
                    SqlType type = Types.fromCalcite(field.getType());
                    if (type == null) {
                        throw new SqlRefusedException("Unsupported SQL: result column '" + field.getName()
                                + "' is a bare NULL: write a CAST");
                    }
                    return new SqlColumn(field.getName(), type);
                })
                .toList());
    }

    /** A table of the catalog, as Calcite sees it. */
    static final class Declared extends AbstractTable {
        final Table table;

        Declared(Table table) {
            this.table = table;
        }

        @Override
        public RelDataType getRowType(RelDataTypeFactory factory) {
            RelDataTypeFactory.Builder columns = factory.builder();
            table.schema().columns().forEach(c -> columns.add(c.name(), Types.toCalcite(factory, c.type())));
            return columns.build();
        }
    }
}
