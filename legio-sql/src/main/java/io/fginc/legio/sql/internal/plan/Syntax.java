package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.sql.SqlRefusedException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.calcite.sql.JoinConditionType;
import org.apache.calcite.sql.SqlBasicCall;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlDynamicParam;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.SqlUnknownLiteral;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.util.Litmus;

/**
 * What a parsed query may contain. Everything is refused unless listed here: Calcite understands far more SQL
 * than this module executes.
 */
final class Syntax {

    static final String SUPPORTED =
            "Supported: SELECT expressions FROM tables joined ON equalities WHERE condition GROUP BY expressions"
                    + " HAVING condition";

    private static final Set<SqlKind> OPERATORS = EnumSet.of(
            SqlKind.AND,
            SqlKind.OR,
            SqlKind.NOT,
            SqlKind.EQUALS,
            SqlKind.NOT_EQUALS,
            SqlKind.LESS_THAN,
            SqlKind.LESS_THAN_OR_EQUAL,
            SqlKind.GREATER_THAN,
            SqlKind.GREATER_THAN_OR_EQUAL,
            SqlKind.IS_NULL,
            SqlKind.IS_NOT_NULL,
            SqlKind.IS_TRUE,
            SqlKind.IS_NOT_TRUE,
            SqlKind.IS_FALSE,
            SqlKind.IS_NOT_FALSE,
            SqlKind.IS_DISTINCT_FROM,
            SqlKind.IS_NOT_DISTINCT_FROM,
            SqlKind.BETWEEN,
            SqlKind.IN,
            SqlKind.NOT_IN,
            SqlKind.PLUS,
            SqlKind.MINUS,
            SqlKind.TIMES,
            SqlKind.DIVIDE,
            SqlKind.PLUS_PREFIX,
            SqlKind.MINUS_PREFIX,
            SqlKind.CASE,
            SqlKind.COALESCE,
            SqlKind.NULLIF,
            SqlKind.CAST);

    /** Functions the parser has not resolved yet, by name. */
    private static final Set<String> FUNCTIONS = Set.of("COALESCE", "NULLIF");

    private static final Set<String> AGGREGATES = Set.of("COUNT", "SUM", "AVG", "MIN", "MAX");

    private static final Set<SqlTypeName> LITERALS = EnumSet.of(
            SqlTypeName.NULL,
            SqlTypeName.BOOLEAN,
            SqlTypeName.DECIMAL,
            SqlTypeName.DOUBLE,
            SqlTypeName.CHAR,
            SqlTypeName.DATE);

    private Syntax() {}

    /**
     * {@code query}, once checked, with each {@code IN} written as comparisons: Calcite would convert the values
     * of the list to the type of the left side, and so compare 2 with 2.5 as equals. Positions and aliases in
     * {@code GROUP BY} are replaced by the expressions they stand for.
     *
     * @param tables the catalog, whose column names win over aliases
     * @throws SqlRefusedException when it contains anything else than what this module executes
     */
    static SqlSelect check(SqlNode query, Collection<Table> tables, Parameters parameters) {
        if (!(query instanceof SqlSelect select)) {
            throw refused(
                    switch (query.getKind()) {
                        case ORDER_BY -> "ORDER BY, LIMIT, OFFSET or FETCH";
                        case WITH -> "WITH";
                        case UNION, INTERSECT, EXCEPT -> query.getKind().name();
                        case VALUES -> "VALUES";
                        default -> query.getKind().sql.toUpperCase(Locale.ROOT) + " statement";
                    },
                    query);
        }
        clauses(select);
        table(select.getFrom());
        Map<String, Table> named = named(select.getFrom(), tables);
        stars(select.getSelectList(), named);
        for (SqlNode item : select.getSelectList()) {
            expression(named(item));
        }
        parameters.bind(select, named);
        if (select.getWhere() != null) {
            expression(select.getWhere());
        }
        if (select.getGroup() != null) {
            Set<String> columns =
                    named.values().stream().flatMap(Syntax::columns).collect(Collectors.toSet());
            List<SqlNode> keys = new ArrayList<>();
            for (SqlNode key : select.getGroup()) {
                refuse(key instanceof SqlNodeList, "GROUP BY ()", key);
                expression(key);
                keys.add(key(key, select.getSelectList(), columns));
            }
            select.setGroupBy(new SqlNodeList(keys, select.getGroup().getParserPosition()));
        }
        if (select.getHaving() != null) {
            expression(select.getHaving());
        }
        return (SqlSelect) select.accept(new InAsComparisons());
    }

    /** The declared tables of {@code from} in order, by the name the query gives them, in lower case. */
    private static Map<String, Table> named(SqlNode from, Collection<Table> tables) {
        Map<String, Table> named = new LinkedHashMap<>();
        if (from instanceof SqlJoin join) {
            named.putAll(named(join.getLeft(), tables));
            named.putAll(named(join.getRight(), tables));
            return named;
        }
        boolean alias = from.getKind() == SqlKind.AS;
        SqlIdentifier name = alias ? ((SqlCall) from).operand(0) : (SqlIdentifier) from;
        SqlIdentifier as = alias ? ((SqlCall) from).operand(1) : name;
        for (Table table : tables) {
            if (table.name().equalsIgnoreCase(name.getSimple())) {
                named.put(lower(as.getSimple()), table);
            }
        }
        return named;
    }

    /** What {@code from} calls each of its tables, in order. */
    static List<String> names(SqlNode from) {
        if (from instanceof SqlJoin join) {
            return Stream.concat(names(join.getLeft()).stream(), names(join.getRight()).stream())
                    .toList();
        }
        SqlNode name = from.getKind() == SqlKind.AS ? ((SqlCall) from).operand(1) : from;
        return List.of(((SqlIdentifier) name).getSimple());
    }

    private static Stream<String> columns(Table table) {
        return table.schema().columns().stream().map(c -> lower(c.name()));
    }

    private static String lower(String name) {
        return name.toLowerCase(Locale.ROOT);
    }

    /** Refuses {@code *} over tables that share a column name: Calcite would rename one without a word. */
    private static void stars(SqlNodeList results, Map<String, Table> tables) {
        Set<String> names = new HashSet<>();
        for (SqlNode result : results) {
            if (star(result)) {
                List<String> name = ((SqlIdentifier) result).names;
                Stream<Table> starred = name.size() == 1
                        ? tables.values().stream()
                        : Stream.ofNullable(tables.get(lower(name.getFirst())));
                starred.flatMap(Syntax::columns).forEach(column -> {
                    if (!names.add(column)) {
                        throw new SqlRefusedException("Two result columns named '" + column + "' in " + result
                                + ": name the columns and give one an alias");
                    }
                });
            }
        }
    }

    /**
     * What {@code key} groups by, with the rules of PostgreSQL: an integer alone is the position of a result column; a
     * name alone is a column of the tables, else the alias of a result column.
     */
    private static SqlNode key(SqlNode key, SqlNodeList results, Set<String> columns) {
        SqlNode found = null;
        if (key instanceof SqlLiteral || key.getKind() == SqlKind.MINUS_PREFIX && literal(key)) {
            int position = position(key);
            refuse(results.stream().anyMatch(Syntax::star), "GROUP BY a position beside *", key);
            if (position < 1 || position > results.size()) {
                throw invalid("GROUP BY position " + key + " is not in the select list of " + results.size(), key);
            }
            found = named(results.get(position - 1));
        } else if (key instanceof SqlIdentifier name
                && name.isSimple()
                && !columns.contains(name.getSimple().toLowerCase(Locale.ROOT))) {
            for (SqlNode result : results) {
                if (result.getKind() == SqlKind.AS
                        && ((SqlIdentifier) ((SqlCall) result).operand(1))
                                .getSimple()
                                .equalsIgnoreCase(name.getSimple())) {
                    SqlNode expression = named(result);
                    if (found != null && !found.equalsDeep(expression, Litmus.IGNORE)) {
                        throw invalid("GROUP BY " + name + " is the alias of several result columns", key);
                    }
                    found = expression;
                }
            }
        }
        if (found == null) {
            return key;
        }
        if (aggregates(found)) {
            throw invalid("GROUP BY " + key + " is an aggregate, " + found, key);
        }
        return found.accept(new Copy());
    }

    private static boolean literal(SqlNode node) {
        return node instanceof SqlLiteral
                || node.getKind() == SqlKind.MINUS_PREFIX && literal(((SqlCall) node).operand(0));
    }

    /** The integer {@code key} is, 0 when out of any range. */
    private static int position(SqlNode key) {
        if (key instanceof SqlNumericLiteral number && number.isInteger()) {
            BigDecimal value = number.bigDecimalValue();
            return value != null && value.compareTo(BigDecimal.valueOf(Integer.MAX_VALUE)) <= 0 ? value.intValue() : 0;
        }
        refuse(key instanceof SqlLiteral, "GROUP BY a constant that is not a position", key);
        return 0;
    }

    private static boolean star(SqlNode result) {
        return result instanceof SqlIdentifier name && name.isStar();
    }

    /** A result column without its alias. */
    private static SqlNode named(SqlNode result) {
        return result.getKind() == SqlKind.AS ? ((SqlCall) result).operand(0) : result;
    }

    private static boolean aggregates(SqlNode node) {
        return switch (node) {
            case SqlNodeList list -> list.stream().anyMatch(Syntax::aggregates);
            case SqlCall call ->
                AGGREGATES.contains(call.getOperator().getName().toUpperCase(Locale.ROOT))
                        || call.getOperandList().stream().anyMatch(Syntax::aggregates);
            case null, default -> false;
        };
    }

    private static void clauses(SqlSelect select) {
        refuse(select.isDistinct(), "SELECT DISTINCT", select);
        refuse(select.isKeywordPresent(SqlSelectKeyword.STREAM), "SELECT STREAM", select);
        refuse(select.hasHints(), "hints", select);
        refuse(select.getQualify(), "QUALIFY");
        refuse(!select.getWindowList().isEmpty(), "WINDOW", select);
        refuse(select.getOrderList(), "ORDER BY");
        refuse(select.getOffset(), "OFFSET");
        refuse(select.getFetch(), "LIMIT or FETCH");
    }

    /** One table by its name, with an alias or not, or joins of such tables. */
    private static void table(SqlNode from) {
        if (from == null) {
            throw new SqlRefusedException("Unsupported SQL: SELECT without FROM. " + SUPPORTED);
        }
        if (from instanceof SqlJoin join) {
            refuse(join.isNatural(), "NATURAL JOIN", from);
            switch (join.getJoinType()) {
                case INNER, LEFT, RIGHT, FULL -> {}
                case COMMA -> throw refused("a join without ON, by a comma", from);
                default -> throw refused(join.getJoinType() + " JOIN", from);
            }
            table(join.getLeft());
            table(join.getRight());
            refuse(join.getConditionType() == JoinConditionType.USING, "JOIN with USING", from);
            refuse(join.getConditionType() != JoinConditionType.ON, "a join without ON", from);
            expression(join.getCondition());
            return;
        }
        SqlNode table = from;
        if (from.getKind() == SqlKind.AS) {
            SqlCall as = (SqlCall) from;
            refuse(as.operandCount() > 2, "column aliases of a table", from);
            table = as.operand(0);
        }
        if (table instanceof SqlIdentifier name) {
            refuse(!name.isSimple(), "table names of several parts", table);
            return;
        }
        throw refused(
                switch (table.getKind()) {
                    case SELECT, WITH, ORDER_BY, UNION, INTERSECT, EXCEPT, VALUES -> "a subquery in FROM";
                    default -> table.getKind().name() + " in FROM";
                },
                table);
    }

    private static void expression(SqlNode node) {
        switch (node) {
            case null -> {}
            // DATE '2026-01-31' and the like, before the validator reads them.
            case SqlUnknownLiteral typed -> refuse(!typed.tag.equals("DATE"), typed.tag + " literals", typed);
            case SqlLiteral literal ->
                refuse(!LITERALS.contains(literal.getTypeName()), literal.getTypeName() + " literals", literal);
            case SqlIdentifier name -> {}
            case SqlNodeList list -> list.forEach(Syntax::expression);
            case SqlDataTypeSpec type -> {}
            case SqlCall call -> {
                refuse(call.isA(SqlKind.QUERY), "subqueries", call);
                SqlOperator operator = call.getOperator();
                if (AGGREGATES.contains(operator.getName().toUpperCase(Locale.ROOT))) {
                    aggregate(call);
                    return;
                }
                boolean known = OPERATORS.contains(call.getKind())
                        || (call.getKind() == SqlKind.OTHER_FUNCTION
                                && FUNCTIONS.contains(operator.getName().toUpperCase(Locale.ROOT)));
                refuse(!known, description(call), call);
                call.getOperandList().forEach(Syntax::expression);
            }
            case SqlDynamicParam parameter -> throw refused("parameters", parameter);
            default -> throw refused(node.getKind().name(), node);
        }
    }

    /** An aggregate function, on one expression or {@code *}. */
    private static void aggregate(SqlCall call) {
        String name = call.getOperator().getName();
        SqlLiteral quantifier = call.getFunctionQuantifier();
        refuse(
                quantifier != null && quantifier.getValue() == SqlSelectKeyword.DISTINCT,
                "aggregate function " + name + " of DISTINCT values",
                call);
        refuse(call.operandCount() != 1, "aggregate function " + name + " of several values", call);
        expression(call.operand(0));
    }

    private static String description(SqlCall call) {
        String name = call.getOperator().getName();
        return switch (call.getKind()) {
            case OVER -> "window functions";
            case MOD -> "modulo";
            case ROW -> "row values";
            case ROLLUP, CUBE, GROUPING_SETS -> name + " in GROUP BY";
            case OTHER_FUNCTION -> "function " + name;
            default -> SqlKind.AGGREGATE.contains(call.getKind()) ? "aggregate function " + name : name;
        };
    }

    private static void refuse(SqlNode clause, String what) {
        if (clause != null) {
            throw refused(what, clause);
        }
    }

    private static void refuse(boolean refused, String what, SqlNode where) {
        if (refused) {
            throw refused(what, where);
        }
    }

    static SqlRefusedException refused(String what, SqlNode where) {
        SqlParserPos at = where.getParserPosition();
        return new SqlRefusedException(
                "Unsupported SQL: " + what + position(at) + ". " + SUPPORTED, at.getLineNum(), at.getColumnNum(), null);
    }

    private static SqlRefusedException invalid(String what, SqlNode where) {
        SqlParserPos at = where.getParserPosition();
        return new SqlRefusedException(
                "Not valid SQL: " + what + position(at), at.getLineNum(), at.getColumnNum(), null);
    }

    private static String position(SqlParserPos at) {
        return at.getLineNum() == 0 ? "" : " at line " + at.getLineNum() + ", column " + at.getColumnNum();
    }

    /** Writes {@code a IN (x, y)} as {@code a = x OR a = y}, and {@code NOT IN} as {@code a <> x AND a <> y}. */
    private static final class InAsComparisons extends SqlShuttle {

        @Override
        public SqlNode visit(SqlCall call) {
            SqlNode visited = super.visit(call);
            if (!(visited instanceof SqlBasicCall in)
                    || (in.getKind() != SqlKind.IN && in.getKind() != SqlKind.NOT_IN)) {
                return visited;
            }
            boolean not = in.getKind() == SqlKind.NOT_IN;
            SqlParserPos at = in.getParserPosition();
            List<SqlNode> comparisons = new ArrayList<>();
            for (SqlNode value : (SqlNodeList) in.operand(1)) {
                SqlNode left = in.operand(0).accept(new Copy());
                comparisons.add((not ? SqlStdOperatorTable.NOT_EQUALS : SqlStdOperatorTable.EQUALS)
                        .createCall(at, left, value));
            }
            return joined(not ? SqlStdOperatorTable.AND : SqlStdOperatorTable.OR, comparisons, at);
        }

        /** As a balanced tree: a list of thousands of values must not nest as many calls. */
        private static SqlNode joined(SqlOperator operator, List<SqlNode> parts, SqlParserPos at) {
            if (parts.size() == 1) {
                return parts.getFirst();
            }
            int half = parts.size() / 2;
            return operator.createCall(
                    at,
                    joined(operator, parts.subList(0, half), at),
                    joined(operator, parts.subList(half, parts.size()), at));
        }
    }

    /** Copies a tree: the validator records what it learns by node, and must not find one twice. */
    private static final class Copy extends SqlShuttle {
        @Override
        public SqlNode visit(SqlCall call) {
            CallCopyingArgHandler handler = new CallCopyingArgHandler(call, true);
            call.getOperator().acceptCall(this, call, false, handler);
            return handler.result();
        }

        @Override
        public SqlNode visit(SqlIdentifier id) {
            return id.clone(id.getParserPosition());
        }

        @Override
        public SqlNode visit(SqlLiteral literal) {
            return literal.clone(literal.getParserPosition());
        }
    }
}
