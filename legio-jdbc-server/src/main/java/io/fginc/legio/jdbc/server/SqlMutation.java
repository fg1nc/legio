package io.fginc.legio.jdbc.server;

import static io.fginc.legio.jdbc.server.ReadMeta.error;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.sql.SqlColumn;
import io.fginc.legio.sql.SqlMaps;
import io.fginc.legio.sql.SqlSchema;
import io.fginc.legio.sql.SqlType;
import java.math.BigDecimal;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import org.apache.calcite.avatica.Meta.StatementType;

/** The complete statement and its parameter types are checked before any write. */
record SqlMutation(
        StatementType kind,
        String name,
        SqlMaps.Managed table,
        Map<String, Value> values,
        JdbcParameters parameters,
        Column addition) {
    private static final Pattern START =
            Pattern.compile("(?i)\\s*(create|alter|drop|truncate|insert|upsert|update|delete)\\b");

    private record Column(SqlColumn definition, Integer length) {}

    private record Value(int index, Object literal) {
        Object resolve(List<Object> args) {
            return index < 0 ? literal : args.get(index);
        }
    }

    static SqlMutation prepare(String sql, LegioNode node, Set<String> grants) {
        if (grants.isEmpty() || !START.matcher(sql).lookingAt()) return null;
        return new Parser(sql).parse(SqlMaps.of(node), grants);
    }

    @SuppressWarnings("try")
    int apply(LegioNode node, List<Object> args) {
        try (var access = TableAccess.enter(node, name, kind)) {
            var maps = SqlMaps.of(node);
            var data = node.<Object, Object>memberMap(name);
            if (kind == StatementType.CREATE) {
                // Reusing a prepared CREATE after DROP must never resurrect the previous identity.
                if (!data.isEmpty() || !maps.create(name, table.renewed()))
                    throw error("42S01", "Table or map already exists");
                return 0;
            }
            if (kind == StatementType.ALTER) {
                if (!maps.addColumn(name, table, addition.definition(), addition.length()))
                    throw error("40001", "Managed definition changed");
                return 0;
            }
            if (maps.managed(name).filter(table::equals).isEmpty()) throw error("42S02", "Managed definition changed");
            var columns = table.schema().columns().stream().map(SqlColumn::name).toList();
            if (kind == StatementType.DROP || kind == StatementType.OTHER_DDL) {
                return emptyTable(maps, data, columns);
            }
            Object key = checked(table.key(), values.get(table.key()).resolve(args));
            Row old = null;
            if (kind != StatementType.INSERT) {
                Object previous = data.get(key);
                if (previous == null) {
                    if (kind != StatementType.UPSERT) return 0;
                } else if (previous instanceof Row row
                        && compatible(row, columns)
                        && key.equals(row.get(table.key()))) {
                    old = row;
                } else {
                    throw error("22005", "Incompatible map entry");
                }
            }
            boolean success;
            if (kind == StatementType.DELETE) {
                success = data.remove(key, old);
            } else {
                var fields = new ArrayList<>();
                for (var column : columns) {
                    var value = values.get(column);
                    Object field = value == null
                            ? (kind != StatementType.UPDATE || !old.has(column) ? null : old.get(column))
                            : value.resolve(args);
                    fields.add(checked(column, field));
                }
                var replacement = new Row(columns, fields);
                if (kind == StatementType.INSERT) {
                    if (data.putIfAbsent(key, replacement) != null) throw error("23505", "Duplicate primary key");
                    return 1;
                }
                // UPSERT replaces the whole row. Never overwrite an incompatible or concurrently changed entry.
                success =
                        old == null ? data.putIfAbsent(key, replacement) == null : data.replace(key, old, replacement);
            }
            if (!success) throw error("40001", "Concurrent change to this key");
            return 1;
        } catch (UnknownOutcomeException uncertain) {
            throw error("40003", "Unknown write outcome. Check the key or catalogue before retrying");
        }
    }

    // Two paged scans keep memory bounded. Inspect the entire map before the first removal,
    // then recheck each entry because direct Java writers do not participate in TableAccess.
    private int emptyTable(SqlMaps maps, LegioMap<Object, Object> data, List<String> columns) {
        for (var entry : data.entrySet()) validateEntry(entry, columns);
        boolean removed = false;
        try {
            for (var entry : data.entrySet()) {
                validateEntry(entry, columns);
                if (!data.remove(entry.getKey(), entry.getValue()))
                    throw error("40001", "Concurrent change to this row");
                removed = true;
            }
            if (!maps.finishClear(data, table, kind == StatementType.DROP)) {
                throw error("40001", "Table changed during the operation");
            }
            return 0;
        } catch (RuntimeException failure) {
            if (!removed) throw failure;
            throw error("40003", "Table may be partially cleared. Check its rows and definition before retrying");
        }
    }

    private void validateEntry(Map.Entry<Object, Object> entry, List<String> columns) {
        if (!(entry.getValue() instanceof Row row) || !compatible(row, columns)) {
            throw error("22005", "Incompatible map entry");
        }
        // Only accept the canonical Java representation written by the JDBC service.
        for (int i = 0; i < row.size(); i++) {
            var column = table.schema().columns().get(i);
            Object value = row.get(i);
            if (value != null
                    && !switch (column.type().kind()) {
                        case BOOLEAN -> value instanceof Boolean;
                        case INTEGER -> value instanceof Integer;
                        case BIGINT -> value instanceof Long;
                        case DOUBLE -> value instanceof Double number && Double.isFinite(number);
                        case VARCHAR -> value instanceof String;
                        case DATE -> value instanceof LocalDate;
                        case DECIMAL ->
                            value instanceof BigDecimal decimal
                                    && decimal.scale() == column.type().scale();
                    }) throw error("22005", "Incompatible column type");
            checked(column.name(), value);
            if (column.name().equals(table.key()) && !value.equals(entry.getKey()))
                throw error("22005", "Incompatible map key");
        }
    }

    // A row written under a previous definition lacks only a suffix of columns added by ALTER.
    private boolean compatible(Row row, List<String> names) {
        if (row.size() > names.size() || !names.subList(0, row.size()).equals(row.columns())) return false;
        for (int i = row.size(); i < names.size(); i++) {
            if (!table.schema().columns().get(i).nullIfMissing()) return false;
        }
        return true;
    }

    private Object checked(String column, Object value) {
        if (value == null && table.required().contains(column)) throw error("23502", "Required column is null");
        if (value instanceof String s
                && s.codePointCount(0, s.length()) > table.lengths().getOrDefault(column, Integer.MAX_VALUE))
            throw error("22001", "String exceeds VARCHAR length");
        if (value instanceof BigDecimal d) {
            var type = table.schema().columns().stream()
                    .filter(c -> c.name().equals(column))
                    .findFirst()
                    .orElseThrow()
                    .type();
            try {
                var scaled = d.setScale(type.scale());
                if (scaled.precision() <= type.precision()) return scaled;
            } catch (ArithmeticException precisionLost) {
                /* refuse rounding */
            }
            throw error("22003", "Value does not fit DECIMAL");
        }
        return value;
    }

    /** Deliberately small grammar. No expressions, comments, multiple statements or interpolated arguments. */
    private static final class Parser {
        private static final Pattern WORD = Pattern.compile("[a-zA-Z_][a-zA-Z_0-9]{0,127}");
        private static final Pattern NUMBER = Pattern.compile("-?[0-9]++(?:\\.[0-9]++)?");
        private static final Pattern TOKEN =
                Pattern.compile("\\s*+(" + WORD + "|" + NUMBER + "|'(?:[^']++|'')*+'|[(),;?=])");
        private final List<String> tokens = new ArrayList<>();
        private final List<SqlType> types = new ArrayList<>();
        private int index;

        Parser(String sql) {
            var matcher = TOKEN.matcher(sql.strip());
            int offset = 0;
            while (offset < matcher.regionEnd()) {
                if (!matcher.region(offset, matcher.regionEnd()).lookingAt() || tokens.size() >= 4096) throw syntax();
                tokens.add(matcher.group(1));
                offset = matcher.end();
            }
        }

        private static RuntimeException syntax() {
            return error("42000", "Expected a supported table operation or a single-row mutation by primary key");
        }

        private String next() {
            if (index == tokens.size()) throw syntax();
            return tokens.get(index++);
        }

        private boolean accept(String token) {
            if (index >= tokens.size() || !tokens.get(index).equalsIgnoreCase(token)) return false;
            index++;
            return true;
        }

        private void require(String token) {
            if (!accept(token)) throw syntax();
        }

        private String identifier() {
            var word = next();
            if (!WORD.matcher(word).matches()) throw syntax();
            return word.toLowerCase(Locale.ROOT);
        }

        private int number() {
            try {
                return Integer.parseInt(next());
            } catch (NumberFormatException invalid) {
                throw syntax();
            }
        }

        SqlMutation parse(SqlMaps maps, Set<String> grants) {
            var kind = accept("truncate")
                    ? StatementType.OTHER_DDL
                    : StatementType.valueOf(next().toUpperCase(Locale.ROOT));
            switch (kind) {
                case CREATE, ALTER, DROP, OTHER_DDL -> require("table");
                case INSERT, UPSERT -> require("into");
                case DELETE -> require("from");
                default -> {}
            }
            String target = identifier();
            var matches = grants.stream().filter(target::equalsIgnoreCase).toList();
            if (matches.size() != 1) throw error("42501", "No write permission for this table");
            String name = matches.getFirst();
            var table = kind == StatementType.CREATE
                    ? definition()
                    : maps.managed(name).orElseThrow(() -> error("42S02", "Expected a managed table"));
            Column addition = null;
            if (kind == StatementType.ALTER) {
                require("add");
                accept("column");
                addition = column(table.schema().columns());
                accept("null");
            }
            var values = new HashMap<String, Value>();
            if (kind == StatementType.INSERT || kind == StatementType.UPSERT) {
                var columns = new ArrayList<String>();
                if (accept("(")) {
                    do {
                        columns.add(identifier());
                    } while (accept(","));
                    require(")");
                } else {
                    table.schema().columns().forEach(c -> columns.add(c.name()));
                }
                require("values");
                require("(");
                for (int i = 0; i < columns.size(); i++) {
                    if (i > 0) require(",");
                    field(table, columns.get(i), values);
                }
                require(")");
                if (!values.keySet().containsAll(table.required())) throw error("23502", "Missing required column");
            }
            if (kind == StatementType.UPDATE || kind == StatementType.DELETE) {
                if (kind == StatementType.UPDATE) {
                    require("set");
                    do {
                        String field = identifier();
                        if (field.equals(table.key())) throw error("42000", "Immutable primary key");
                        require("=");
                        field(table, field, values);
                    } while (accept(","));
                }
                require("where");
                require(table.key());
                require("=");
                field(table, table.key(), values);
            }
            accept(";");
            if (index != tokens.size()) throw syntax();
            return new SqlMutation(kind, name, table, Map.copyOf(values), new JdbcParameters(types), addition);
        }

        private Column column(List<SqlColumn> columns) {
            if (columns.size() >= 256) throw syntax();
            var name = identifier();
            if (columns.stream().anyMatch(c -> c.name().equalsIgnoreCase(name)))
                throw error("42S21", "Duplicate column");
            Integer length = null;
            var type = switch (identifier()) {
                case "int", "integer" -> SqlType.INTEGER;
                case "bigint" -> SqlType.BIGINT;
                case "varchar" -> {
                    if (accept("(")) {
                        int size = number();
                        if (size < 1) throw syntax();
                        length = size;
                        require(")");
                    }
                    yield SqlType.VARCHAR;
                }
                case "double" -> SqlType.DOUBLE;
                case "boolean" -> SqlType.BOOLEAN;
                case "date" -> SqlType.DATE;
                case "decimal" -> {
                    require("(");
                    int precision = number();
                    require(",");
                    int scale = number();
                    require(")");
                    if (precision < 1 || precision > SqlType.MAX_PRECISION || scale < 0 || scale > precision)
                        throw syntax();
                    yield SqlType.decimal(precision, scale);
                }
                default -> throw syntax();
            };
            return new Column(new SqlColumn(name, type), length);
        }

        private SqlMaps.Managed definition() {
            require("(");
            var columns = new ArrayList<SqlColumn>();
            var required = new HashSet<String>();
            var lengths = new HashMap<String, Integer>();
            String key = null;
            do {
                var field = column(columns);
                var name = field.definition().name();
                var type = field.definition().type();
                if (field.length() != null) lengths.put(name, field.length());
                columns.add(field.definition());
                if (accept("not")) {
                    require("null");
                    required.add(name);
                }
                if (accept("primary")) {
                    require("key");
                    if (key != null
                            || !(type.equals(SqlType.INTEGER)
                                    || type.equals(SqlType.BIGINT)
                                    || type.equals(SqlType.VARCHAR))) throw syntax();
                    key = name;
                    required.add(name);
                }
            } while (accept(","));
            require(")");
            if (key == null) throw syntax();
            return new SqlMaps.Managed(UUID.randomUUID(), new SqlSchema(columns), key, required, lengths);
        }

        private void field(SqlMaps.Managed table, String name, Map<String, Value> values) {
            if (values.containsKey(name)) throw syntax();
            var column = table.schema().columns().stream()
                    .filter(c -> c.name().equals(name))
                    .findFirst()
                    .orElseThrow(Parser::syntax);
            if (accept("?")) {
                values.put(name, new Value(types.size(), null));
                types.add(column.type());
            } else {
                values.put(name, new Value(-1, literal(column.type())));
            }
        }

        private Object literal(SqlType type) {
            if (accept("null")) return null;
            if (type.equals(SqlType.DATE)) accept("date");
            String value = next();
            try {
                if (value.startsWith("'")) {
                    String text = value.substring(1, value.length() - 1).replace("''", "'");
                    if (type.equals(SqlType.VARCHAR)) return text;
                    if (type.equals(SqlType.DATE)) return LocalDate.parse(text);
                } else if (type.equals(SqlType.BOOLEAN)
                        && ("true".equalsIgnoreCase(value) || "false".equalsIgnoreCase(value))) {
                    return Boolean.valueOf(value);
                } else if (NUMBER.matcher(value).matches()) {
                    switch (type.kind()) {
                        case INTEGER:
                            return Integer.valueOf(value);
                        case BIGINT:
                            return Long.valueOf(value);
                        case DOUBLE:
                            double d = Double.parseDouble(value);
                            if (Double.isFinite(d)) return d;
                            break;
                        case DECIMAL:
                            return new BigDecimal(value);
                        default:
                            break;
                    }
                }
            } catch (NumberFormatException | DateTimeException invalid) {
                /* report without the value */
            }
            throw error("22005", "Invalid value for " + type);
        }
    }
}
