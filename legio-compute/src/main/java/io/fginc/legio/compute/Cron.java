package io.fginc.legio.compute;

import io.fginc.legio.*;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.BitSet;

/** Numeric UTC cron. The optional first field is seconds. Sunday is 0 or 7. */
final class Cron {
    private final BitSet seconds, minutes, hours, days, months, weekdays;
    private final boolean eitherDay;

    Cron(String expression) {
        String[] fields = expression.strip().split("\\s+");
        if (fields.length != 5 && fields.length != 6) throw new IllegalArgumentException("Expected 5 or 6 cron fields");
        int i = 0;
        seconds = field(fields.length == 6 ? fields[i++] : "0", 0, 59);
        minutes = field(fields[i++], 0, 59);
        hours = field(fields[i++], 0, 23);
        String dom = fields[i++];
        days = field(dom, 1, 31);
        months = field(fields[i++], 1, 12);
        weekdays = field(fields[i], 0, 7);
        if (weekdays.get(7)) weekdays.set(0);
        eitherDay = !dom.startsWith("*") && !fields[i].startsWith("*");
    }

    private static BitSet field(String text, int min, int max) {
        BitSet bits = new BitSet();
        for (String part : text.split(",", -1)) {
            String[] step = part.split("/", -1);
            int stride = step.length == 1 ? 1 : Integer.parseInt(step[1]);
            String[] range = step[0].split("-", -1);
            boolean all = step[0].equals("*");
            int first = all ? min : Integer.parseInt(range[0]);
            int last = all ? max : range.length == 2 ? Integer.parseInt(range[1]) : step.length == 2 ? max : first;
            if (step.length > 2
                    || range.length > 2
                    || first < min
                    || last > max
                    || first > last
                    || stride < 1
                    || stride > max + 1) throw new IllegalArgumentException("Invalid cron field: " + text);
            for (int n = first; n <= last; n += stride) bits.set(n);
        }
        return bits;
    }

    long next(long millis) {
        var start = Instant.ofEpochMilli(millis).atOffset(ZoneOffset.UTC);
        var date = start.toLocalDate();
        // Eight years cover the longest gap between leap days.
        for (int d = 0; d <= 8 * 366; d++, date = date.plusDays(1)) {
            boolean dom = days.get(date.getDayOfMonth());
            boolean dow = weekdays.get(date.getDayOfWeek().getValue() % 7);
            if (!months.get(date.getMonthValue()) || !(eitherDay ? dom || dow : dom && dow)) continue;
            int from = d == 0 ? start.toLocalTime().toSecondOfDay() + 1 : 0;
            for (int h = hours.nextSetBit(from / 3600); h >= 0; h = hours.nextSetBit(h + 1)) {
                int offset = Math.max(0, from - h * 3600);
                for (int m = minutes.nextSetBit(offset / 60); m >= 0; m = minutes.nextSetBit(m + 1)) {
                    int s = seconds.nextSetBit(Math.max(0, offset - m * 60));
                    if (s >= 0)
                        return date.atTime(h, m, s).toInstant(ZoneOffset.UTC).toEpochMilli();
                }
            }
        }
        throw new IllegalArgumentException("Cron has no possible date");
    }
}
