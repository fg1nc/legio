package io.fginc.legio.console;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.jline.reader.Candidate;
import org.jline.reader.History;
import org.jline.reader.LineReader;
import org.jline.reader.ParsedLine;
import org.jline.reader.Parser;
import org.jline.reader.impl.LineReaderImpl;

/**
 * The command line of the full-screen console. A JLine {@link LineReader} draws its own line and
 * cannot share the screen with a {@link org.jline.utils.Display} that redraws every panel, so this
 * edits the line itself, with the shell's reader for everything else: its history (the same
 * {@code ~/.legio_history}, Up/Down and Ctrl-R), its parser and its completers (Tab: commands,
 * options, map names, local paths). Not thread-safe: the console's input thread owns it.
 */
final class TuiInput {

    private final LineReader reader;
    private final StringBuilder line = new StringBuilder();
    private int cursor;

    /** The history entry shown by Up/Down, or {@code history.index()} past the last for the new line. */
    private int historyIndex = -1;

    private String unsaved = "";

    /** Non-null during a Ctrl-R search: what was typed so far. */
    private StringBuilder search;

    private int searchIndex;
    private boolean searchFailed;

    TuiInput(LineReader reader) {
        this.reader = reader;
    }

    String text() {
        return line.toString();
    }

    int cursor() {
        return cursor;
    }

    boolean searching() {
        return search != null;
    }

    /** What a Ctrl-R search shows instead of the prompt, e.g. {@code (reverse-i-search)'put': }. */
    String searchPrompt() {
        return (searchFailed ? "(failing reverse-i-search)'" : "(reverse-i-search)'") + search + "': ";
    }

    void insert(String text) {
        if (search != null) {
            search.append(text);
            find(searchIndex, false);
            return;
        }
        line.insert(cursor, text);
        cursor += text.length();
    }

    void backspace() {
        if (search != null) {
            if (!search.isEmpty()) {
                search.setLength(search.length() - 1);
                find(history().last(), false);
            }
            return;
        }
        if (cursor > 0) line.deleteCharAt(--cursor);
    }

    void delete() {
        if (cursor < line.length()) line.deleteCharAt(cursor);
    }

    void left() {
        endSearch();
        if (cursor > 0) cursor--;
    }

    void right() {
        endSearch();
        if (cursor < line.length()) cursor++;
    }

    void home() {
        endSearch();
        cursor = 0;
    }

    void end() {
        endSearch();
        cursor = line.length();
    }

    /** Ctrl-K: deletes from the cursor to the end. */
    void killToEnd() {
        endSearch();
        line.setLength(cursor);
    }

    /** Ctrl-U: deletes from the start to the cursor. */
    void killToStart() {
        endSearch();
        line.delete(0, cursor);
        cursor = 0;
    }

    /** Ctrl-W: deletes the word before the cursor. */
    void killWord() {
        endSearch();
        int start = cursor;
        while (start > 0 && Character.isWhitespace(line.charAt(start - 1))) start--;
        while (start > 0 && !Character.isWhitespace(line.charAt(start - 1))) start--;
        line.delete(start, cursor);
        cursor = start;
    }

    /** Ctrl-C: empties the line. */
    void clear() {
        search = null;
        set("");
        historyIndex = -1;
    }

    /** Up: the previous history entry. */
    void previous() {
        endSearch();
        History history = history();
        if (history.isEmpty()) return;
        if (historyIndex < 0) {
            unsaved = line.toString();
            historyIndex = history.last() + 1;
        }
        if (historyIndex > history.first()) {
            set(history.get(--historyIndex));
        }
    }

    /** Down: the next history entry, then the line being typed before Up. */
    void next() {
        endSearch();
        if (historyIndex < 0) return;
        History history = history();
        if (historyIndex < history.last()) {
            set(history.get(++historyIndex));
        } else {
            historyIndex = -1;
            set(unsaved);
        }
    }

    /** Ctrl-R: starts a reverse search, or looks for an older match. */
    void searchBackward() {
        if (search == null) {
            search = new StringBuilder();
            searchIndex = history().last() + 1;
            searchFailed = false;
            return;
        }
        find(searchIndex - 1, true);
    }

    /** Ctrl-G or Escape during a search: back to the line as it was. */
    boolean cancelSearch() {
        if (search == null) return false;
        search = null;
        return true;
    }

    /** Any other key ends the search and keeps the match. */
    void endSearch() {
        search = null;
    }

    /** Enter: the line to run, added to the history; the line is emptied. */
    String accept() {
        endSearch();
        String text = line.toString();
        if (!text.isBlank()) history().add(text);
        set("");
        historyIndex = -1;
        return text;
    }

    /**
     * Tab: completes the word under the cursor with the shell's completers. A single candidate
     * replaces the word (followed by a space when complete); several extend it to their common
     * prefix and are returned so that the screen lists them.
     *
     * @return the candidates when more than one remains, empty otherwise
     */
    List<String> complete() {
        endSearch();
        ParsedLine parsed;
        try {
            parsed = reader.getParser().parse(line.toString(), cursor, Parser.ParseContext.COMPLETE);
        } catch (RuntimeException e) {
            return List.of();
        }
        List<Candidate> candidates = new ArrayList<>();
        try {
            if (!(reader instanceof LineReaderImpl impl) || impl.getCompleter() == null) return List.of();
            impl.getCompleter().complete(reader, parsed, candidates);
        } catch (RuntimeException e) {
            return List.of();
        }
        String prefix = parsed.word()
                .substring(0, Math.min(parsed.wordCursor(), parsed.word().length()));
        Set<String> values = new LinkedHashSet<>();
        boolean complete = true;
        for (Candidate candidate : candidates) {
            if (candidate.value().startsWith(prefix)) {
                if (values.add(candidate.value())) complete = candidate.complete();
            }
        }
        if (values.isEmpty()) return List.of();
        int start = cursor - parsed.wordCursor();
        int end = start + parsed.word().length();
        if (start < 0 || end > line.length()) return List.of();
        if (values.size() == 1) {
            String value = values.iterator().next();
            String quoted = value.contains(" ") ? "\"" + value + "\"" : value;
            line.replace(start, end, quoted + (complete ? " " : ""));
            cursor = start + quoted.length() + (complete ? 1 : 0);
            return List.of();
        }
        String common = commonPrefix(values);
        if (common.length() > prefix.length() && !common.contains(" ")) {
            line.replace(start, end, common);
            cursor = start + common.length();
        }
        return List.copyOf(values);
    }

    private static String commonPrefix(Set<String> values) {
        String common = null;
        for (String value : values) {
            if (common == null) {
                common = value;
            } else {
                int n = 0;
                while (n < common.length() && n < value.length() && common.charAt(n) == value.charAt(n)) n++;
                common = common.substring(0, n);
            }
        }
        return common == null ? "" : common;
    }

    /** Looks for the search text from {@code index} down to the oldest entry. */
    private void find(int index, boolean older) {
        History history = history();
        String text = search.toString();
        for (int i = Math.min(index, history.last()); i >= history.first() && !history.isEmpty(); i--) {
            if (!text.isEmpty() && history.get(i).contains(text)) {
                searchIndex = i;
                searchFailed = false;
                String found = history.get(i);
                line.setLength(0);
                line.append(found);
                cursor = found.indexOf(text);
                return;
            }
        }
        searchFailed = !text.isEmpty() || older;
    }

    private void set(String text) {
        line.setLength(0);
        line.append(text);
        cursor = line.length();
    }

    private History history() {
        return reader.getHistory();
    }
}
