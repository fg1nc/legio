package io.fginc.legio.console;

import io.fginc.legio.Applications.Application;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.Member;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.MigrationInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.ReplicaState;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.jline.utils.AttributedString;
import org.jline.utils.AttributedStringBuilder;
import org.jline.utils.AttributedStyle;

/**
 * Draws the full-screen console: a header line, seven framed panels, a line of hints and the command
 * line, as many lines as the terminal has rows, each at most as wide as it is. Pure: the same
 * {@link View} always gives the same {@link Frame}, so tests check the text without a terminal.
 *
 * <pre>
 * header (cluster, node, members, redundancy, state, time)
 * Members                    | Partitions
 * Maps            | Structures | Applications   (Maps alone when it shows a map's entries)
 * Output                     | Logs
 * hints or message
 * prompt and command line
 * </pre>
 */
final class TuiScreen {

    /** The panels, in the order Tab visits them. */
    enum Panel {
        MEMBERS("Members"),
        PARTITIONS("Partitions"),
        MAPS("Maps"),
        STRUCTURES("Structures"),
        APPLICATIONS("Applications"),
        OUTPUT("Output"),
        LOGS("Logs");

        final String title;

        Panel(String title) {
            this.title = title;
        }
    }

    /** Below this size the screen only says so. */
    static final int MIN_WIDTH = 60;

    static final int MIN_HEIGHT = 16;

    /** Scrolled to the last lines, following what arrives: Output and Logs start so. */
    static final int FOLLOW = Integer.MAX_VALUE;

    private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final DateTimeFormatter DEPLOYED = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");

    /**
     * The entries of one map, a page as {@code list} shows it.
     *
     * @param map the map
     * @param offset the first entry shown
     * @param lines what {@code list} printed for that page
     */
    record Entries(String map, int offset, List<String> lines) {
        Entries {
            lines = List.copyOf(lines);
        }
    }

    /**
     * What to draw.
     *
     * @param snapshot the cluster, or null before the first refresh
     * @param focus the panel the keys act on, or null for the command line
     * @param scroll each panel's first line shown, or {@link #FOLLOW}
     * @param mapSelection the selected row of the Maps panel
     * @param entries the map shown in the Maps panel, or null for the list of maps
     * @param output the Output panel's lines (ANSI colors allowed)
     * @param logs the Logs panel's lines (ANSI colors allowed)
     * @param prompt the command line's prompt
     * @param input the command line
     * @param cursor the cursor's position in {@code input}
     * @param status the line above the command line: a message, or null for the keys
     * @param color whether to use colors (bold, inverse and frames are always used)
     * @param unicode whether to draw frames with box-drawing characters rather than ASCII
     */
    record View(
            TuiSnapshot snapshot,
            Panel focus,
            Map<Panel, Integer> scroll,
            int mapSelection,
            Entries entries,
            List<String> output,
            List<String> logs,
            String prompt,
            String input,
            int cursor,
            String status,
            boolean color,
            boolean unicode) {}

    /** A panel's place on the screen, frame included. */
    record Box(int row, int column, int width, int height) {
        /** Lines inside the frame. */
        int inner() {
            return Math.max(0, height - 2);
        }
    }

    /**
     * What was drawn.
     *
     * @param lines one per row
     * @param cursorRow the cursor's row, or -1 to hide it
     * @param cursorColumn the cursor's column
     * @param boxes where each visible panel is
     * @param scroll each visible panel's first line shown, within its content
     */
    record Frame(
            List<AttributedString> lines,
            int cursorRow,
            int cursorColumn,
            Map<Panel, Box> boxes,
            Map<Panel, Integer> scroll) {

        /** The text, without styles: one string per row. */
        List<String> text() {
            return lines.stream().map(AttributedString::toString).toList();
        }
    }

    private TuiScreen() {}

    /** Where each panel goes at this size; the Maps panel takes its whole row when it shows entries. */
    static Map<Panel, Box> layout(int width, int height, boolean entries) {
        Map<Panel, Box> boxes = new EnumMap<>(Panel.class);
        if (width < MIN_WIDTH || height < MIN_HEIGHT) return boxes;
        int body = height - 3;
        int top = Math.max(5, body * 3 / 10);
        int middle = Math.max(5, body * 3 / 10);
        int bottom = body - top - middle;
        int row = 1;
        int left = width * 11 / 20;
        boxes.put(Panel.MEMBERS, new Box(row, 0, left, top));
        boxes.put(Panel.PARTITIONS, new Box(row, left, width - left, top));
        row += top;
        if (entries) {
            boxes.put(Panel.MAPS, new Box(row, 0, width, middle));
        } else {
            int maps = width * 2 / 5;
            int structures = width * 3 / 10;
            boxes.put(Panel.MAPS, new Box(row, 0, maps, middle));
            boxes.put(Panel.STRUCTURES, new Box(row, maps, structures, middle));
            boxes.put(Panel.APPLICATIONS, new Box(row, maps + structures, width - maps - structures, middle));
        }
        row += middle;
        boxes.put(Panel.OUTPUT, new Box(row, 0, left, bottom));
        boxes.put(Panel.LOGS, new Box(row, left, width - left, bottom));
        return boxes;
    }

    /** The whole screen. */
    static Frame draw(View view, int width, int height) {
        List<AttributedString> lines = new ArrayList<>(height);
        Map<Panel, Box> boxes = layout(width, height, view.entries() != null);
        Map<Panel, Integer> scrolled = new EnumMap<>(Panel.class);
        if (boxes.isEmpty()) {
            for (int r = 0; r < height - 1; r++) {
                lines.add(
                        r == 0
                                ? fit(
                                        new AttributedString("Terminal too small (" + width + "x" + height + "), need "
                                                + MIN_WIDTH + "x" + MIN_HEIGHT + "; q quits"),
                                        width)
                                : AttributedString.EMPTY);
            }
        } else {
            List<AttributedStringBuilder> canvas = new ArrayList<>();
            for (int r = 0; r < height - 2; r++) canvas.add(new AttributedStringBuilder());
            canvas.set(0, new AttributedStringBuilder().append(header(view, width)));
            for (Map.Entry<Panel, Box> placed : boxes.entrySet()) {
                Panel panel = placed.getKey();
                Box box = placed.getValue();
                Content content = content(panel, view, box);
                int first = clamp(
                        view.scroll().getOrDefault(panel, 0), content.lines().size(), box.inner());
                if (content.selected() >= 0) {
                    // Keep the selected row visible.
                    if (content.selected() < first) first = content.selected();
                    if (content.selected() >= first + box.inner()) first = content.selected() - box.inner() + 1;
                }
                scrolled.put(panel, first);
                List<AttributedString> framed = frame(panel, content, first, box, view);
                for (int i = 0; i < framed.size(); i++)
                    canvas.get(box.row() + i).append(framed.get(i));
            }
            for (AttributedStringBuilder row : canvas) lines.add(row.toAttributedString());
            lines.add(fit(status(view), width));
        }
        // The command line, scrolled sideways to keep the cursor visible.
        String prompt = view.prompt();
        int room = Math.max(1, width - prompt.length() - 1);
        int shift = Math.max(0, view.cursor() - room);
        String input = view.input().substring(Math.min(shift, view.input().length()));
        lines.add(fit(
                new AttributedStringBuilder()
                        .style(AttributedStyle.BOLD)
                        .append(prompt)
                        .style(AttributedStyle.DEFAULT)
                        .append(input)
                        .toAttributedString(),
                width));
        int cursorRow = view.focus() == null ? height - 1 : -1;
        int cursorColumn = Math.min(width - 1, prompt.length() + view.cursor() - shift);
        return new Frame(List.copyOf(lines), cursorRow, cursorColumn, boxes, scrolled);
    }

    /** The first line to show: {@code scroll}, or the last page when it is past the end or {@link #FOLLOW}. */
    static int clamp(int scroll, int size, int visible) {
        int last = Math.max(0, size - visible);
        return Math.max(0, Math.min(scroll, last));
    }

    /** A panel's lines; {@code selected} is the highlighted one, or -1. */
    private record Content(List<AttributedString> lines, int selected, String title) {}

    private static Content content(Panel panel, View view, Box box) {
        TuiSnapshot snapshot = view.snapshot();
        boolean color = view.color();
        if (snapshot == null && panel != Panel.OUTPUT && panel != Panel.LOGS) {
            return new Content(List.of(new AttributedString("reading the cluster...")), -1, panel.title);
        }
        return switch (panel) {
            case MEMBERS -> new Content(members(snapshot.info(), color), -1, membersTitle(snapshot.info()));
            case PARTITIONS -> new Content(partitions(snapshot.info(), color), -1, panel.title);
            case MAPS ->
                view.entries() != null
                        ? new Content(
                                entries(view.entries()),
                                -1,
                                "Maps > " + view.entries().map())
                        : maps(snapshot, view);
            case STRUCTURES -> new Content(structures(snapshot), -1, panel.title);
            case APPLICATIONS -> new Content(applications(snapshot.applications()), -1, panel.title);
            case OUTPUT -> new Content(ansi(view.output()), -1, panel.title);
            case LOGS -> new Content(ansi(view.logs()), -1, panel.title);
        };
    }

    private static String membersTitle(ClusterInfo info) {
        int members = info.members().size();
        return "Members (" + members + ", " + info.dataMembers().size() + " data, * this node)";
    }

    private static List<AttributedString> members(ClusterInfo info, boolean color) {
        List<AttributedString> lines = new ArrayList<>();
        int width = "MEMBER".length();
        for (MemberInfo m : info.members())
            width = Math.max(width, address(m.member()).length() + 1);
        String format = "%-" + width + "s %-7s %-4s %4s %4s %7s %3s";
        lines.add(
                bold(String.format(Locale.ROOT, format, "MEMBER", "STATE", "ROLE", "PRIM", "BACK", "ENTRIES", "INC")));
        for (MemberInfo m : info.members()) {
            String entries = m.storage().map(s -> Long.toString(s.entries())).orElse("?");
            AttributedStringBuilder line = new AttributedStringBuilder()
                    .append(String.format(
                            Locale.ROOT, "%-" + width + "s ", address(m.member()) + (m.local() ? "*" : "")))
                    .style(color ? stateStyle(m.state()) : AttributedStyle.DEFAULT)
                    .append(String.format(Locale.ROOT, "%-7s", m.state()))
                    .style(AttributedStyle.DEFAULT)
                    .append(String.format(
                            Locale.ROOT,
                            " %-4s %4d %4d %7s %3d",
                            m.member().lite() ? "lite" : "data",
                            m.primaries(),
                            m.backups(),
                            entries,
                            m.incarnation()));
            lines.add(line.toAttributedString());
        }
        if (!info.complete()) lines.add(new AttributedString("(some members did not answer: storage unknown)"));
        return lines;
    }

    private static AttributedStyle stateStyle(MemberInfo.State state) {
        return switch (state) {
            case ALIVE -> AttributedStyle.DEFAULT.foreground(AttributedStyle.GREEN);
            case SUSPECT -> AttributedStyle.DEFAULT.foreground(AttributedStyle.YELLOW);
            case DEAD -> AttributedStyle.DEFAULT.foreground(AttributedStyle.RED);
            case LEFT -> AttributedStyle.DEFAULT.foreground(AttributedStyle.BRIGHT + AttributedStyle.BLACK);
        };
    }

    private static List<AttributedString> partitions(ClusterInfo info, boolean color) {
        List<AttributedString> lines = new ArrayList<>();
        lines.add(new AttributedString(info.partitionCount() + " partitions, " + info.backupCount()
                + (info.backupCount() == 1 ? " backup" : " backups") + " each, redundancy " + info.redundancy()));
        AttributedStringBuilder risk = new AttributedStringBuilder();
        if (info.partitionsAtRisk() > 0 && color) risk.style(AttributedStyle.DEFAULT.foreground(AttributedStyle.RED));
        risk.append(info.partitionsAtRisk() + " at risk").style(AttributedStyle.DEFAULT);
        if (info.blocksAtRisk() > 0) {
            if (color) risk.style(AttributedStyle.DEFAULT.foreground(AttributedStyle.RED));
            risk.append(", " + info.blocksAtRisk() + (info.blocksAtRisk() == 1 ? " file block" : " file blocks"))
                    .style(AttributedStyle.DEFAULT);
        }
        risk.append(", " + info.migrations().size() + (info.migrations().size() == 1 ? " migration" : " migrations"));
        lines.add(risk.toAttributedString());
        for (MigrationInfo migration : info.migrations()) {
            lines.add(new AttributedString(
                    "  migrating p" + migration.partition() + " -> " + address(migration.target())));
        }
        lines.add(bold(String.format(Locale.ROOT, "%-5s %-21s %s", "PART", "PRIMARY", "BACKUPS")));
        for (PartitionInfo partition : info.partitions()) {
            StringBuilder backups = new StringBuilder();
            for (Member backup : partition.backups()) {
                if (!backups.isEmpty()) backups.append(' ');
                backups.append(address(backup));
                partition
                        .state(backup)
                        .filter(s -> s != ReplicaState.ACTIVE)
                        .ifPresent(s -> backups.append(" (")
                                .append(s.name().toLowerCase(Locale.ROOT))
                                .append(')'));
            }
            for (Member leaving : partition.leaving()) {
                if (!partition.replicas().contains(leaving)) {
                    backups.append(backups.isEmpty() ? "" : " ")
                            .append(address(leaving))
                            .append(" (leaving)");
                }
            }
            String primary = partition.primary().map(TuiScreen::address).orElse("none");
            lines.add(new AttributedString(String.format(
                    Locale.ROOT, "p%-4d %-21s %s", partition.id(), primary, backups.isEmpty() ? "-" : backups)));
        }
        return lines;
    }

    private static Content maps(TuiSnapshot snapshot, View view) {
        List<AttributedString> lines = new ArrayList<>();
        List<TuiSnapshot.MapRow> maps = snapshot.maps();
        if (maps.isEmpty()) {
            lines.add(new AttributedString("(no map yet: put <map> <key> <value>)"));
            return new Content(lines, -1, Panel.MAPS.title);
        }
        int width = "MAP".length();
        for (TuiSnapshot.MapRow map : maps)
            width = Math.max(width, Math.min(24, map.name().length()));
        String format = "%-" + width + "s %7s %8s %6s %6s %6s";
        lines.add(bold(String.format(Locale.ROOT, format, "MAP", "ENTRIES", "BYTES", "HITS", "MISSES", "PUTS")));
        int selection = Math.max(0, Math.min(view.mapSelection(), maps.size() - 1));
        for (int i = 0; i < maps.size(); i++) {
            TuiSnapshot.MapRow map = maps.get(i);
            String name = map.name().length() > width ? map.name().substring(0, width - 1) + "~" : map.name();
            String text = String.format(
                    Locale.ROOT,
                    format,
                    name,
                    map.entries(),
                    bytes(map.bytes()),
                    map.stats() == null ? "?" : Long.toString(map.stats().hits()),
                    map.stats() == null ? "?" : Long.toString(map.stats().misses()),
                    map.stats() == null ? "?" : Long.toString(map.stats().puts()));
            boolean selected = i == selection && view.focus() == Panel.MAPS;
            lines.add(new AttributedString(text, selected ? AttributedStyle.INVERSE : AttributedStyle.DEFAULT));
        }
        return new Content(
                lines, view.focus() == Panel.MAPS ? selection + 1 : -1, Panel.MAPS.title + " (Enter: entries)");
    }

    private static List<AttributedString> entries(Entries entries) {
        List<AttributedString> lines = new ArrayList<>();
        for (String line : entries.lines()) lines.add(AttributedString.fromAnsi(line.replace('\t', ' ')));
        return lines;
    }

    private static List<AttributedString> structures(TuiSnapshot snapshot) {
        List<AttributedString> lines = new ArrayList<>();
        lines.add(new AttributedString(
                "cluster: " + snapshot.queues() + (snapshot.queues() == 1 ? " queue, " : " queues, ")
                        + snapshot.topics() + (snapshot.topics() == 1 ? " topic" : " topics")));
        if (snapshot.structures().isEmpty()) {
            lines.add(new AttributedString("(none used here yet:"));
            lines.add(new AttributedString(" counter, set, queue, topic)"));
        }
        for (TuiSnapshot.StructureRow s : snapshot.structures()) {
            // counter hits: 42, set tags: 3, queue jobs: 2/10, topic news (128): bounded ones with their capacity.
            boolean bounded = s.capacity() > 0 && s.capacity() < Integer.MAX_VALUE;
            String text = s.kind() + " " + s.name()
                    + (s.value().isEmpty() ? "" : ": " + s.value())
                    + (bounded ? (s.value().isEmpty() ? " (" + s.capacity() + ")" : "/" + s.capacity()) : "");
            lines.add(new AttributedString(text));
        }
        return lines;
    }

    private static List<AttributedString> applications(List<Application> applications) {
        List<AttributedString> lines = new ArrayList<>();
        if (applications.isEmpty()) {
            lines.add(new AttributedString("(none deployed)"));
            return lines;
        }
        // Two lines each: identifiers are long (legio-console-<digest>), the panel is narrow.
        for (Application app : applications) {
            lines.add(bold(app.id()));
            lines.add(new AttributedString(
                    "  " + app.classes() + (app.classes() == 1 ? " class, " : " classes, ") + bytes(app.bytes()) + ", "
                            + DEPLOYED.format(app.deployedAt().atZone(ZoneId.systemDefault()))));
        }
        return lines;
    }

    private static List<AttributedString> ansi(List<String> lines) {
        List<AttributedString> out = new ArrayList<>(lines.size());
        for (String line : lines) out.add(AttributedString.fromAnsi(line.replace('\t', ' ')));
        return out;
    }

    /** The panel in its frame: title in the top line, position in the bottom one when it scrolls. */
    private static List<AttributedString> frame(Panel panel, Content content, int first, Box box, View view) {
        boolean focused = view.focus() == panel;
        boolean unicode = view.unicode();
        char horizontal = unicode ? (focused ? '═' : '─') : (focused ? '=' : '-');
        char vertical = unicode ? (focused ? '║' : '│') : '|';
        String corners = unicode ? (focused ? "╔╗╚╝" : "┌┐└┘") : "++++";
        AttributedStyle frameStyle = focused && view.color()
                ? AttributedStyle.BOLD.foreground(AttributedStyle.CYAN)
                : focused ? AttributedStyle.BOLD : AttributedStyle.DEFAULT;
        int inner = Math.max(0, box.width() - 2);
        List<AttributedString> lines = new ArrayList<>(box.height());

        String title = " " + content.title() + " ";
        AttributedStringBuilder top =
                new AttributedStringBuilder().style(frameStyle).append(corners.charAt(0));
        top.append(horizontal);
        top.style(focused ? AttributedStyle.INVERSE.bold() : AttributedStyle.BOLD);
        top.append(title.length() > inner - 1 ? title.substring(0, Math.max(0, inner - 1)) : title);
        top.style(frameStyle);
        while (top.columnLength() < box.width() - 1) top.append(horizontal);
        top.append(corners.charAt(1));
        lines.add(fit(top.toAttributedString(), box.width()));

        int size = content.lines().size();
        for (int i = 0; i < box.inner(); i++) {
            int index = first + i;
            AttributedString text = index < size ? content.lines().get(index) : AttributedString.EMPTY;
            lines.add(new AttributedStringBuilder()
                    .style(frameStyle)
                    .append(vertical)
                    .style(AttributedStyle.DEFAULT)
                    .append(fit(text, inner))
                    .style(frameStyle)
                    .append(vertical)
                    .toAttributedString());
        }

        AttributedStringBuilder bottom =
                new AttributedStringBuilder().style(frameStyle).append(corners.charAt(2));
        String position = size > box.inner()
                ? " " + (first + 1) + "-" + Math.min(size, first + box.inner()) + "/" + size + " "
                : "";
        while (bottom.columnLength() < box.width() - 1 - position.length()) bottom.append(horizontal);
        bottom.append(position);
        while (bottom.columnLength() < box.width() - 1) bottom.append(horizontal);
        bottom.append(corners.charAt(3));
        if (box.height() > 1) lines.add(fit(bottom.toAttributedString(), box.width()));
        return lines;
    }

    private static AttributedString header(View view, int width) {
        AttributedStringBuilder line = new AttributedStringBuilder().style(AttributedStyle.INVERSE);
        TuiSnapshot snapshot = view.snapshot();
        line.append(" legio");
        if (snapshot != null) {
            ClusterInfo info = snapshot.info();
            line.append("  cluster '")
                    .append(info.clusterName())
                    .append("'  node ")
                    .append(address(info.localMember()))
                    .append("  ")
                    .append(Integer.toString(info.members().size()))
                    .append(info.members().size() == 1 ? " member" : " members")
                    .append("  redundancy ")
                    .append(info.redundancy().toString())
                    .append("  ")
                    .append(snapshot.state().name());
            if (snapshot.problem() != null)
                line.append("  (").append(snapshot.problem()).append(')');
        }
        String clock = snapshot == null ? "" : CLOCK.format(snapshot.at().atZone(ZoneId.systemDefault())) + " ";
        AttributedString left = fit(line.toAttributedString(), Math.max(0, width - clock.length()));
        AttributedStringBuilder full = new AttributedStringBuilder().append(left);
        full.style(AttributedStyle.INVERSE);
        while (full.columnLength() < width - clock.length()) full.append(' ');
        full.append(clock);
        return fit(full.toAttributedString(), width);
    }

    private static AttributedString status(View view) {
        if (view.status() != null) return AttributedString.fromAnsi(view.status());
        String keys;
        if (view.focus() == null) {
            keys = "Enter run  Tab complete  Up/Down history  Ctrl-R search  PgUp/PgDn output"
                    + "  Esc panels  Ctrl-D quit";
        } else if (view.focus() == Panel.MAPS && view.entries() != null) {
            keys = "Left/Right or PgUp/PgDn page  Up/Down scroll  Esc back to the maps  : command  q quit";
        } else if (view.focus() == Panel.MAPS) {
            keys = "Up/Down select  Enter entries  Tab/Left/Right panel  : or Esc command  q quit";
        } else {
            keys = "Tab/Left/Right panel  Up/Down/PgUp/PgDn/Home/End scroll  : or Esc command  q quit";
        }
        return new AttributedString(keys, AttributedStyle.DEFAULT.faint());
    }

    /** {@code text} cut or padded with spaces to exactly {@code width} columns. */
    static AttributedString fit(AttributedString text, int width) {
        if (width <= 0) return AttributedString.EMPTY;
        if (text.columnLength() > width) return text.columnSubSequence(0, width);
        if (text.columnLength() == width) return text;
        AttributedStringBuilder padded = new AttributedStringBuilder().append(text);
        padded.style(AttributedStyle.DEFAULT);
        while (padded.columnLength() < width) padded.append(' ');
        return padded.toAttributedString();
    }

    private static AttributedString bold(String text) {
        return new AttributedString(text, AttributedStyle.BOLD);
    }

    /** {@code host:port}, without the identifier {@link Member#toString()} adds. */
    static String address(Member member) {
        return member.host() + ":" + member.port();
    }

    /** {@code 512 B}, {@code 1.5 KB}, {@code 12.0 MB}. */
    static String bytes(long bytes) {
        if (bytes < 1024) return bytes + " B";
        String[] units = {"KB", "MB", "GB", "TB"};
        double value = bytes;
        int unit = -1;
        while (value >= 1024 && unit < units.length - 1) {
            value /= 1024;
            unit++;
        }
        return String.format(Locale.ROOT, "%.1f %s", value, units[unit]);
    }
}
