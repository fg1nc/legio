package io.fginc.legio.compute;

import static io.fginc.legio.query.Predicates.dataPath;

import io.fginc.legio.*;
import io.fginc.legio.api.Compute.*;
import io.fginc.legio.api.Compute.Row;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.query.Aggregators;
import io.fginc.legio.query.Predicates;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Only data paths and the bounded comparison grammar are evaluated. */
final class MemberQueries {
    private MemberQueries() {}

    private static final int MAX_PAGE_CHARS = 16 << 20;

    private static Cell cell(Object value) {
        if (value == null) return new Cell(CellType.NULL, null);
        CellType type =
                value instanceof Boolean ? CellType.BOOLEAN : value instanceof Number ? CellType.NUMBER : CellType.TEXT;
        return new Cell(type, value.toString());
    }

    static Table query(LegioNode node, Query plan, String cursor, int limit) {
        if (limit < 1 || limit > 10000) throw new IllegalArgumentException("Invalid limit");
        LegioMap<Object, Object> data = node.memberMap(plan.map());
        var predicate = predicate(plan.where());
        List<Row> result = new ArrayList<>();
        if (plan.aggregate() != null) {
            if (cursor != null) throw new IllegalArgumentException("An aggregate has a single page");
            var op = aggregate(plan);
            if (plan.group() == null)
                return new Table(
                        List.of("value"), List.of(new Row(List.of(cell(data.aggregate(op, predicate))))), null);
            var groups = data.aggregate(Aggregators.groupBy(dataPath(plan.group()), op), predicate);
            groups.forEach((key, value) -> result.add(new Row(List.of(cell(key), cell(value)))));
            result.sort(java.util.Comparator.comparing(
                    row -> String.valueOf(row.values().getFirst().value())));
            return new Table(List.of("group", "value"), result, null);
        }
        var names = plan.select().isEmpty() ? List.of("__key", "this") : plan.select();
        var fields =
                names.stream().map(name -> Projection.attribute(dataPath(name))).toList();
        long chars = 0;
        String next = cursor;
        do {
            int step = Math.min(limit - result.size(), 100);
            if (!result.isEmpty())
                step = Math.clamp((MAX_PAGE_CHARS - chars) / Math.max(1, chars / result.size()), 1, step);
            MapPage<Map.Entry<Object, Object>> page = data.page(next, step, predicate);
            for (var entry : page.items()) {
                List<Cell> row = new ArrayList<>();
                for (int i = 0; i < names.size(); i++) {
                    try {
                        var item = cell(fields.get(i).project(entry.getKey(), entry.getValue()));
                        row.add(item);
                        chars += names.get(i).length()
                                + String.valueOf(item.value()).length()
                                + 8;
                    } catch (Exception failure) {
                        throw new IllegalArgumentException("Unreadable field " + names.get(i), failure);
                    }
                }
                result.add(new Row(row));
            }
            next = page.next();
        } while (next != null && result.size() < limit && chars < MAX_PAGE_CHARS);
        return new Table(names, result, next);
    }

    private static Aggregator<Object, Object, ?, ?> aggregate(Query plan) {
        return switch (plan.aggregate()) {
            case SUM -> Aggregators.doubleSum(dataPath(plan.field()));
            case AVG -> Aggregators.avg(dataPath(plan.field()));
            case MIN -> Aggregators.min(dataPath(plan.field()));
            case MAX -> Aggregators.max(dataPath(plan.field()));
            case COUNT -> Aggregators.count();
        };
    }

    private static final Pattern TERM = Pattern.compile("([\\w.]+)\\s*(>=|<=|!=|=|<|>)\\s*(?:'([^']*)'|([^\\s']+))");
    private static final Pattern JOIN = Pattern.compile("\\s+(and|or)\\s+", Pattern.CASE_INSENSITIVE);

    private static EntryPredicate<Object, Object> predicate(String expression) {
        if (expression == null || expression.length() > 4096)
            throw new IllegalArgumentException("Missing or long predicate");
        String s = expression.strip();
        if (s.equals("*")) return Predicates.all();
        var term = TERM.matcher(s);
        var join = JOIN.matcher(s);
        EntryPredicate<Object, Object> or = null, and = null;
        int at = 0;
        for (int i = 0; i < 32; i++) {
            if (!term.region(at, s.length()).lookingAt()) break;
            String path = dataPath(term.group(1));
            Object v = term.group(3) != null ? term.group(3) : literal(term.group(4));
            EntryPredicate<Object, Object> next = switch (term.group(2)) {
                case "=" -> Predicates.equal(path, v);
                case "!=" -> Predicates.notEqual(path, v);
                case ">" -> Predicates.greaterThan(path, v);
                case ">=" -> Predicates.greaterOrEqual(path, v);
                case "<" -> Predicates.lessThan(path, v);
                case "<=" -> Predicates.lessOrEqual(path, v);
                default -> throw new IllegalArgumentException("Invalid comparison");
            };
            and = and == null ? next : Predicates.and(and, next);
            if (term.end() == s.length()) return or == null ? and : Predicates.or(or, and);
            if (!join.region(term.end(), s.length()).lookingAt()) break;
            if (join.group(1).equalsIgnoreCase("or")) {
                or = or == null ? and : Predicates.or(or, and);
                and = null;
            }
            at = join.end();
        }
        throw new IllegalArgumentException("Expected up to 32 comparisons separated by and/or");
    }

    private static Object literal(String s) {
        if (s.equals("true") || s.equals("false")) return Boolean.valueOf(s);
        if (s.matches("-?[0-9]+")) return Long.valueOf(s);
        if (s.matches("-?[0-9]+\\.[0-9]+")) return new BigDecimal(s);
        return s;
    }
}
