package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.sql.SqlRefusedException;
import io.fginc.legio.sql.SqlType;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDynamicParam;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.util.DateString;

/** Per parse. Only change the parsed WHERE tree; a value never passes through the SQL lexer. */
final class Parameters {
    private final List<?> values; // null when only describing the parameters
    private final List<SqlType> types = new ArrayList<>();

    Parameters(List<?> values) {
        this.values = values;
    }

    List<SqlType> types() {
        return List.copyOf(types);
    }

    void bind(SqlSelect select, Map<String, Table> tables) {
        if (values != null && values.isEmpty()) {
            return; // Syntax will refuse any outstanding markers, as for query(String).
        }
        if (select.getWhere() != null) {
            select.setWhere(select.getWhere().accept(new SqlShuttle() {
                @Override
                public SqlNode visit(SqlCall call) {
                    switch (call.getKind()) {
                        case EQUALS,
                                NOT_EQUALS,
                                LESS_THAN,
                                LESS_THAN_OR_EQUAL,
                                GREATER_THAN,
                                GREATER_THAN_OR_EQUAL,
                                IS_DISTINCT_FROM,
                                IS_NOT_DISTINCT_FROM -> {
                            for (int i = 0; i < 2; i++) {
                                if (call.operand(i) instanceof SqlDynamicParam param
                                        && call.operand(1 - i) instanceof SqlIdentifier column) {
                                    call.setOperand(i, literal(param, resolve(column, tables)));
                                    return call;
                                }
                            }
                        }
                        default -> {}
                    }
                    return super.visit(call);
                }
            }));
        }
        if (values != null && values.size() != types.size()) {
            throw new SqlRefusedException("Wrong number of parameters");
        }
    }

    private static SqlType resolve(SqlIdentifier column, Map<String, Table> tables) {
        if (column.isStar() || column.names.size() > 2) {
            throw Syntax.refused("parameter without a column", column);
        }
        SqlType type = null;
        for (var entry : tables.entrySet()) {
            if (column.names.size() == 2 && !entry.getKey().equalsIgnoreCase(column.names.getFirst())) {
                continue;
            }
            for (var field : entry.getValue().schema().columns()) {
                if (field.name().equalsIgnoreCase(column.names.getLast())) {
                    if (type != null) {
                        throw Syntax.refused("parameter on an ambiguous column", column);
                    }
                    type = field.type();
                }
            }
        }
        if (type == null) {
            throw Syntax.refused("parameter on an unknown column", column);
        }
        return type;
    }

    private SqlLiteral literal(SqlDynamicParam param, SqlType type) {
        int index = param.getIndex();
        if (index != types.size() || (values != null && index >= values.size())) {
            throw Syntax.refused("missing or misplaced parameter", param);
        }
        types.add(type);
        SqlParserPos position = param.getParserPosition();
        Object value = values == null ? null : values.get(index);
        if (value == null) {
            return SqlLiteral.createNull(position);
        }
        try {
            return switch (type.kind()) {
                case BOOLEAN -> SqlLiteral.createBoolean((Boolean) value, position);
                case VARCHAR -> SqlLiteral.createCharString((String) value, position);
                case INTEGER -> SqlLiteral.createExactNumeric(((Integer) value).toString(), position);
                case BIGINT -> SqlLiteral.createExactNumeric(((Long) value).toString(), position);
                case DOUBLE -> {
                    double number = (Double) value;
                    if (!Double.isFinite(number)) {
                        throw new ArithmeticException();
                    }
                    yield SqlLiteral.createApproxNumeric(Double.toString(number), position);
                }
                case DECIMAL -> {
                    BigDecimal decimal = (BigDecimal) value;
                    // Bound the power of ten before setScale, even for values such as 1E+10000000.
                    if (decimal.scale() < -SqlType.MAX_PRECISION || decimal.scale() > SqlType.MAX_PRECISION) {
                        throw new ArithmeticException();
                    }
                    BigDecimal exact = decimal.setScale(type.scale());
                    if (exact.precision() > type.precision()) {
                        throw new ArithmeticException();
                    }
                    yield SqlLiteral.createExactNumeric(exact.toPlainString(), position);
                }
                case DATE -> {
                    LocalDate date = (LocalDate) value;
                    if (date.getYear() < 1 || date.getYear() > 9999) {
                        throw new ArithmeticException();
                    }
                    yield SqlLiteral.createDate(new DateString(date.toString()), position);
                }
            };
        } catch (ClassCastException | ArithmeticException e) {
            throw Syntax.refused("parameter " + (index + 1) + " incompatible with " + type, param);
        }
    }
}
