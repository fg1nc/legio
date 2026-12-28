package io.fginc.legio.console;

import io.fginc.legio.LegioNode;
import io.fginc.legio.cli.CommandSession;
import io.fginc.legio.cli.LegioClient;
import io.fginc.legio.console.TuiScreen.Entries;
import io.fginc.legio.console.TuiScreen.Frame;
import io.fginc.legio.console.TuiScreen.Panel;
import io.fginc.legio.console.TuiScreen.View;
import java.io.IOException;
import java.nio.charset.Charset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import org.jline.keymap.BindingReader;
import org.jline.keymap.KeyMap;
import org.jline.reader.LineReader;
import org.jline.terminal.Attributes;
import org.jline.terminal.Size;
import org.jline.terminal.Terminal;
import org.jline.terminal.Terminal.Signal;
import org.jline.terminal.Terminal.SignalHandler;
import org.jline.utils.Display;
import org.jline.utils.InfoCmp.Capability;

/**
 * The full-screen console ({@code legio-console tui}, or {@code tui} in the shell): JLine's alternate
 * screen, redrawn by a {@link Display} from {@link TuiScreen} every second and on every key, until
 * {@code q}, Ctrl-D or {@code quit}.
 *
 * <p>Three threads touch it: the caller's reads the keys and runs the commands (one at a time, as
 * the shell does: a long command holds the keys, not the panels); a refresh thread reads the cluster
 * ({@link TuiSnapshot}); a render thread redraws after a log record. Node logs go to the Logs panel
 * meanwhile, every record from INFO up, as in the log file; the console's previous log destination
 * and level come back when the screen closes. The commands are the shell's own ({@link LegioConsole}
 * built on this screen's Output panel), with the shell's history, parser and completion
 * ({@link TuiInput}).
 */
final class Tui {

    /** What a key does; the focus decides how. */
    enum Key {
        INSERT,
        ENTER,
        TAB,
        BACK_TAB,
        BACKSPACE,
        DELETE,
        LEFT,
        RIGHT,
        UP,
        DOWN,
        HOME,
        END,
        PAGE_UP,
        PAGE_DOWN,
        ESCAPE,
        CTRL_A,
        CTRL_E,
        CTRL_K,
        CTRL_U,
        CTRL_W,
        CTRL_R,
        CTRL_G,
        CTRL_C,
        CTRL_D,
        CTRL_L,
        IGNORE
    }

    /** How often the panels are read again. */
    static final long REFRESH_MILLIS = 1_000;

    private static final int OUTPUT_LINES = 2_000;
    private static final int LOG_LINES = 1_000;

    private final LegioNode legio;
    private final Terminal terminal;
    private final LineReader reader;
    private final ConsoleLogs logs;
    private final boolean color;
    private final boolean unicode;
    private final StructureWatch watch = new StructureWatch();
    private final LegioClient client;
    private final ConsoleShell shell;
    private final CommandSession session;
    private final Display display;
    private final TuiInput input;

    /** Guarded by themselves: log records arrive on any thread, and must never wait for a redraw. */
    private final Deque<String> output = new ArrayDeque<>();

    private final Deque<String> logLines = new ArrayDeque<>();

    /** The rest is guarded by {@code this}. */
    private TuiSnapshot snapshot;

    private Panel focus;
    private Panel lastPanel = Panel.MEMBERS;
    private final Map<Panel, Integer> scroll = new EnumMap<>(Panel.class);
    private int mapSelection;
    private Entries entries;
    private String status;
    private Size size;
    private Frame frame;
    private boolean cursorShown = true;

    private volatile boolean done;
    private final AtomicBoolean renderPending = new AtomicBoolean();
    private ScheduledExecutorService threads;

    /**
     * @param legio the local node, read for the panels
     * @param terminal the interactive terminal, taken over until {@link #run} returns
     * @param reader the shell's reader: history, parser and completers (it does not read meanwhile)
     * @param logs the node's logs, sent to the Logs panel meanwhile
     * @param color whether to use colors ({@link Colors})
     * @param consoles builds the console whose commands run here, on a client and an output
     */
    Tui(
            LegioNode legio,
            Terminal terminal,
            LineReader reader,
            ConsoleLogs logs,
            boolean color,
            BiFunction<LegioClient, ConsoleOutput, LegioConsole> consoles) {
        this.legio = legio;
        this.terminal = terminal;
        this.reader = reader;
        this.logs = logs;
        this.color = color;
        this.unicode = canDrawBoxes(terminal.encoding());
        this.client = watch.client(new EmbeddedClient(legio));
        LegioConsole console = consoles.apply(client, new ConsoleOutput(this::output, color));
        this.shell = console.shell();
        this.session = console.session();
        this.session.terminal(terminal);
        this.display = new Display(terminal, true);
        // The reader loads its history file at its first readLine: legio-console tui never had one.
        reader.getHistory().attach(reader);
        this.input = new TuiInput(reader);
        scroll.put(Panel.OUTPUT, TuiScreen.FOLLOW);
        scroll.put(Panel.LOGS, TuiScreen.FOLLOW);
    }

    /** Shows the screen until the user leaves it; the terminal is as it was afterwards. */
    int run() throws IOException {
        Attributes saved = terminal.enterRawMode();
        Attributes raw = terminal.getAttributes();
        // Ctrl-C clears the command line: a node must never exit without handing its data over.
        raw.setLocalFlag(Attributes.LocalFlag.ISIG, false);
        terminal.setAttributes(raw);
        LineSink previousSink = logs.sink();
        boolean previousAll = logs.showsAll();
        SignalHandler previousWinch = terminal.handle(Signal.WINCH, signal -> render());
        boolean alternate = terminal.puts(Capability.enter_ca_mode);
        terminal.puts(Capability.keypad_xmit);
        terminal.puts(Capability.clear_screen);
        terminal.flush();
        threads = Executors.newScheduledThreadPool(
                2, Thread.ofPlatform().daemon().name("legio-tui-", 0).factory());
        logs.setSink(this::log);
        logs.showAll(true);
        try {
            threads.scheduleWithFixedDelay(this::refresh, 0, REFRESH_MILLIS, TimeUnit.MILLISECONDS);
            loop();
        } finally {
            done = true; // no frame after this one, even from a late resize
            threads.shutdownNow();
            try {
                threads.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            logs.setSink(previousSink);
            logs.showAll(previousAll);
            synchronized (this) {
                terminal.handle(Signal.WINCH, previousWinch);
                terminal.puts(Capability.cursor_visible);
                terminal.puts(Capability.keypad_local);
                if (alternate) {
                    terminal.puts(Capability.exit_ca_mode);
                } else {
                    terminal.puts(Capability.clear_screen);
                }
                terminal.flush();
                terminal.setAttributes(saved);
            }
            try {
                reader.getHistory().save();
            } catch (IOException e) {
                previousSink.println("WARN  Tui: history not saved: " + e.getMessage());
            }
        }
        return 0;
    }

    /** The last frame drawn, for tests. */
    synchronized Frame frame() {
        return frame;
    }

    private void loop() {
        BindingReader keys = new BindingReader(terminal.reader());
        KeyMap<Key> map = keyMap(terminal);
        render();
        while (!done) {
            Key key = keys.readBinding(map);
            String command;
            synchronized (this) {
                if (key == null) {
                    done = true; // the end of the input
                    break;
                }
                command = handle(key, keys.getLastBinding());
            }
            if (command != null) execute(command);
            render();
        }
    }

    /** Applies a key; returns a command line to run, or null. */
    private String handle(Key key, String typed) {
        if (key == Key.CTRL_L) {
            display.clear();
            return null;
        }
        return focus == null ? onCommandLine(key, typed) : onPanel(key, typed);
    }

    private String onCommandLine(Key key, String typed) {
        String message = null;
        switch (key) {
            case INSERT -> input.insert(typed);
            case ENTER -> {
                status = null;
                return input.accept();
            }
            case TAB -> {
                if (input.text().isBlank() && !input.searching()) {
                    toPanels();
                } else {
                    List<String> candidates = input.complete();
                    if (!candidates.isEmpty()) message = String.join("  ", candidates);
                }
            }
            case BACK_TAB -> toPanels();
            case BACKSPACE -> input.backspace();
            case DELETE -> input.delete();
            case LEFT -> input.left();
            case RIGHT -> input.right();
            case HOME, CTRL_A -> input.home();
            case END, CTRL_E -> input.end();
            case CTRL_K -> input.killToEnd();
            case CTRL_U -> input.killToStart();
            case CTRL_W -> input.killWord();
            case UP -> input.previous();
            case DOWN -> input.next();
            case CTRL_R -> input.searchBackward();
            case CTRL_G -> input.cancelSearch();
            case CTRL_C -> input.clear();
            case ESCAPE -> {
                if (!input.cancelSearch()) toPanels();
            }
            case CTRL_D -> {
                if (input.text().isEmpty()) done = true;
                else input.delete();
            }
            case PAGE_UP -> scrollBy(Panel.OUTPUT, -page(Panel.OUTPUT));
            case PAGE_DOWN -> scrollBy(Panel.OUTPUT, page(Panel.OUTPUT));
            default -> {}
        }
        status = message;
        return null;
    }

    private String onPanel(Key key, String typed) {
        status = null;
        boolean paging = focus == Panel.MAPS && entries != null;
        switch (key) {
            case INSERT -> {
                if (typed.equals("q")) done = true;
                else if (typed.equals(":")) toCommandLine();
            }
            case CTRL_D -> done = true;
            case ESCAPE, BACKSPACE -> {
                if (paging) entries = null;
                else if (key == Key.ESCAPE) toCommandLine();
            }
            case CTRL_C -> toCommandLine();
            case TAB -> move(1);
            case BACK_TAB -> move(-1);
            case RIGHT -> {
                if (paging) page(1);
                else move(1);
            }
            case LEFT -> {
                if (paging) page(-1);
                else move(-1);
            }
            case UP -> {
                if (focus == Panel.MAPS && !paging) mapSelection = Math.max(0, mapSelection - 1);
                else scrollBy(focus, -1);
            }
            case DOWN -> {
                if (focus == Panel.MAPS && !paging)
                    mapSelection = Math.max(0, Math.min(mapCount() - 1, mapSelection + 1));
                else scrollBy(focus, 1);
            }
            case PAGE_UP -> {
                if (paging) page(-1);
                else scrollBy(focus, -page(focus));
            }
            case PAGE_DOWN -> {
                if (paging) page(1);
                else scrollBy(focus, page(focus));
            }
            case HOME -> {
                if (focus == Panel.MAPS && !paging) mapSelection = 0;
                scroll.put(focus, 0);
            }
            case END -> {
                if (focus == Panel.MAPS && !paging) mapSelection = Math.max(0, mapCount() - 1);
                scroll.put(focus, TuiScreen.FOLLOW);
            }
            case ENTER -> {
                if (focus == Panel.MAPS && !paging && mapCount() > 0) {
                    String map = snapshot.maps()
                            .get(Math.min(mapSelection, mapCount() - 1))
                            .name();
                    entries = fetch(map, 0);
                    scroll.put(Panel.MAPS, 0);
                } else if (!paging) {
                    toCommandLine();
                }
            }
            default -> {}
        }
        return null;
    }

    /** From the command line to the panel last used, or the Maps panel if that one is hidden now. */
    private void toPanels() {
        boolean visible = TuiScreen.layout(columns(), rows(), entries != null).containsKey(lastPanel);
        focus = visible ? lastPanel : Panel.MAPS;
    }

    private void toCommandLine() {
        lastPanel = focus;
        focus = null;
    }

    /** Tab and Shift-Tab: the next or previous visible panel. */
    private void move(int step) {
        List<Panel> visible = new ArrayList<>(
                TuiScreen.layout(columns(), rows(), entries != null).keySet());
        if (visible.isEmpty()) return;
        int at = visible.indexOf(focus);
        focus = visible.get(Math.floorMod(at + step, visible.size()));
        lastPanel = focus;
    }

    private int mapCount() {
        return snapshot == null ? 0 : snapshot.maps().size();
    }

    private int page(Panel panel) {
        TuiScreen.Box box = TuiScreen.layout(columns(), rows(), entries != null).get(panel);
        return box == null ? 1 : Math.max(1, box.inner() - 1);
    }

    private void scrollBy(Panel panel, int lines) {
        int from = frame != null && frame.scroll().containsKey(panel)
                ? frame.scroll().get(panel)
                : scroll.getOrDefault(panel, 0);
        scroll.put(panel, Math.max(0, from + lines));
    }

    /** The next or previous page of the map shown, as {@code list --offset} pages it. */
    private void page(int direction) {
        int limit = entryLimit();
        if (direction > 0 && !hasNext(entries)) return;
        int offset = Math.max(0, entries.offset() + direction * limit);
        if (offset == entries.offset()) return;
        entries = fetch(entries.map(), offset);
        scroll.put(Panel.MAPS, 0);
    }

    private static boolean hasNext(Entries entries) {
        return !entries.lines().isEmpty() && entries.lines().getLast().startsWith("(next: --offset ");
    }

    /** Entries per page: the Maps panel's height, less the line that says there is more. */
    private int entryLimit() {
        TuiScreen.Box box = TuiScreen.layout(columns(), rows(), true).get(Panel.MAPS);
        return box == null ? 10 : Math.max(1, Math.min(500, box.inner() - 1));
    }

    private Entries fetch(String map, int offset) {
        return fetch(map, offset, entryLimit());
    }

    private Entries fetch(String map, int offset, int limit) {
        List<String> lines;
        try {
            String page = io.fginc.legio.operations.MapLines.page(
                    client.services()
                            .observe()
                            .page(
                                    map,
                                    io.fginc.legio.api.Observation.MapKind.PARTITIONED,
                                    io.fginc.legio.api.Observation.Columns.ENTRIES,
                                    "",
                                    offset,
                                    limit),
                    false);
            lines = Arrays.asList(page.split("\n", -1));
        } catch (IOException | RuntimeException e) {
            lines = List.of("cannot read " + map + ": " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            lines = List.of("interrupted");
        }
        return new Entries(map, offset, lines);
    }

    /** Runs a command line as the shell would, its results in the Output panel. */
    private void execute(String line) {
        output(session.prompt() + line);
        List<String> words = CommandSession.split(line);
        if (words.isEmpty()) return;
        if (words.getFirst().equals("tui")) {
            output("tui: already on the full screen");
            return;
        }
        synchronized (this) {
            status = "running " + words.getFirst() + "...";
            scroll.put(Panel.OUTPUT, TuiScreen.FOLLOW);
        }
        render();
        try {
            shell.execute(line);
        } finally {
            synchronized (this) {
                status = null;
                scroll.put(Panel.OUTPUT, TuiScreen.FOLLOW);
                if (session.finished()) done = true;
            }
        }
    }

    /** Reads the cluster again, off the key thread; a failure shows in the hints line. */
    private void refresh() {
        try {
            TuiSnapshot next = TuiSnapshot.collect(legio, watch.watched());
            Entries shown;
            int limit;
            synchronized (this) {
                shown = entries;
                limit = entryLimit();
            }
            Entries updated = shown == null ? null : fetch(shown.map(), shown.offset(), limit);
            synchronized (this) {
                snapshot = next;
                if (entries != null
                        && updated != null
                        && entries.map().equals(updated.map())
                        && entries.offset() == updated.offset()) {
                    entries = updated;
                }
            }
        } catch (RuntimeException e) {
            synchronized (this) {
                status = "refresh failed: " + e;
            }
        }
        render();
    }

    /** A line for the Output panel. */
    private void output(String text) {
        append(output, text, OUTPUT_LINES);
    }

    /** A log record for the Logs panel, redrawn soon: records can come by the hundred. */
    private void log(String text) {
        append(logLines, text, LOG_LINES);
        ScheduledExecutorService executor = threads;
        if (executor != null && renderPending.compareAndSet(false, true)) {
            try {
                executor.schedule(
                        () -> {
                            renderPending.set(false);
                            render();
                        },
                        50,
                        TimeUnit.MILLISECONDS);
            } catch (RuntimeException closing) {
                renderPending.set(false);
            }
        }
    }

    private static void append(Deque<String> lines, String text, int max) {
        synchronized (lines) {
            for (String line : text.split("\n", -1)) {
                lines.addLast(line);
                if (lines.size() > max) lines.removeFirst();
            }
        }
    }

    private static List<String> copy(Deque<String> lines) {
        synchronized (lines) {
            return List.copyOf(lines);
        }
    }

    /** Draws the screen as it is now, from any thread. */
    synchronized void render() {
        if (done && frame != null) return;
        Size now = terminal.getSize();
        if (now == null || now.getRows() <= 0 || now.getColumns() <= 0) now = Size.of(80, 24);
        if (!now.equals(size)) {
            size = Size.of(now);
            display.clear();
            display.resize(size);
        }
        View view = new View(
                snapshot,
                focus,
                Map.copyOf(scroll),
                mapSelection,
                entries,
                copy(output),
                copy(logLines),
                input.searching() ? input.searchPrompt() : session.prompt(),
                input.text(),
                input.cursor(),
                status,
                color,
                unicode);
        frame = TuiScreen.draw(view, size.getColumns(), size.getRows());
        for (Map.Entry<Panel, Integer> shown : frame.scroll().entrySet()) {
            Panel panel = shown.getKey();
            int requested = scroll.getOrDefault(panel, 0);
            boolean follows = panel == Panel.OUTPUT || panel == Panel.LOGS;
            // Scrolled to the end of Output or Logs: follow what arrives.
            scroll.put(panel, follows && shown.getValue() < requested ? TuiScreen.FOLLOW : shown.getValue());
        }
        boolean showCursor = frame.cursorRow() >= 0;
        if (showCursor != cursorShown) {
            terminal.puts(showCursor ? Capability.cursor_visible : Capability.cursor_invisible);
            cursorShown = showCursor;
        }
        int row = showCursor ? frame.cursorRow() : size.getRows() - 1;
        display.update(frame.lines(), size.cursorPos(row, showCursor ? frame.cursorColumn() : 0));
        terminal.flush();
    }

    private int columns() {
        return size == null ? terminal.getColumns() : size.getColumns();
    }

    private int rows() {
        return size == null ? terminal.getRows() : size.getRows();
    }

    /** Frames with box-drawing characters when the terminal's encoding has them, ASCII otherwise. */
    private static boolean canDrawBoxes(Charset encoding) {
        return encoding != null && encoding.newEncoder().canEncode("─│┌┐└┘═║╔╗╚╝");
    }

    /** The keys, from the terminal's own sequences and the usual xterm ones. */
    static KeyMap<Key> keyMap(Terminal terminal) {
        KeyMap<Key> map = new KeyMap<>();
        for (char c = ' '; c < 127; c++) map.bind(Key.INSERT, Character.toString(c));
        map.setUnicode(Key.INSERT);
        map.setNomatch(Key.IGNORE);
        map.setAmbiguousTimeout(100);
        map.bind(Key.ENTER, "\r", "\n");
        map.bind(Key.TAB, "\t");
        map.bind(Key.BACKSPACE, KeyMap.del(), KeyMap.ctrl('H'));
        map.bind(Key.ESCAPE, KeyMap.esc());
        bind(map, terminal, Key.BACK_TAB, Capability.key_btab, "\033[Z");
        bind(map, terminal, Key.DELETE, Capability.key_dc, "\033[3~");
        bind(map, terminal, Key.LEFT, Capability.key_left, "\033[D", "\033OD");
        bind(map, terminal, Key.RIGHT, Capability.key_right, "\033[C", "\033OC");
        bind(map, terminal, Key.UP, Capability.key_up, "\033[A", "\033OA");
        bind(map, terminal, Key.DOWN, Capability.key_down, "\033[B", "\033OB");
        bind(map, terminal, Key.HOME, Capability.key_home, "\033[H", "\033OH", "\033[1~", "\033[7~");
        bind(map, terminal, Key.END, Capability.key_end, "\033[F", "\033OF", "\033[4~", "\033[8~");
        bind(map, terminal, Key.PAGE_UP, Capability.key_ppage, "\033[5~");
        bind(map, terminal, Key.PAGE_DOWN, Capability.key_npage, "\033[6~");
        map.bind(Key.CTRL_A, KeyMap.ctrl('A'));
        map.bind(Key.CTRL_E, KeyMap.ctrl('E'));
        map.bind(Key.CTRL_K, KeyMap.ctrl('K'));
        map.bind(Key.CTRL_U, KeyMap.ctrl('U'));
        map.bind(Key.CTRL_W, KeyMap.ctrl('W'));
        map.bind(Key.CTRL_R, KeyMap.ctrl('R'));
        map.bind(Key.CTRL_G, KeyMap.ctrl('G'));
        map.bind(Key.CTRL_C, KeyMap.ctrl('C'));
        map.bind(Key.CTRL_D, KeyMap.ctrl('D'));
        map.bind(Key.CTRL_L, KeyMap.ctrl('L'));
        return map;
    }

    private static void bind(KeyMap<Key> map, Terminal terminal, Key key, Capability capability, String... usual) {
        String sequence = KeyMap.key(terminal, capability);
        if (sequence != null && !sequence.isEmpty()) map.bind(key, sequence);
        for (String s : usual) map.bind(key, s);
    }
}
