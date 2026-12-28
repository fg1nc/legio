package io.fginc.legio.console;

import io.fginc.legio.cli.LineEditor;
import java.io.IOException;
import java.nio.file.Path;
import org.jline.console.impl.SystemRegistryImpl;
import picocli.shell.jline3.PicocliCommands;

/**
 * The shared line editor with additional completion for the embedded commands and local paths.
 * The editor owns the screen so node logs appear above the prompt, leaving the input intact.
 */
final class JLineTerminal implements ConsoleTerminal {
    private final LineEditor editor;

    JLineTerminal(LineEditor editor) {
        this.editor = editor;
    }

    @Override
    public void complete(ConsoleShell shell) {
        SystemRegistryImpl registry =
                new SystemRegistryImpl(editor.parser(), editor.terminal(), () -> Path.of(""), null);
        registry.setCommandRegistries(new PicocliCommands(shell.commandLine()));
        editor.addCompleter(LineEditor.completer(shell::complete));
        editor.addCompleter(registry.completer());
        editor.addCompleter(new LocalPathCompleter(shell.commandLine()));
    }

    @Override
    public String readLine(String prompt) {
        return editor.readLine(prompt);
    }

    @Override
    public LineSink sink() {
        return editor::printAbove;
    }

    @Override
    public LineEditor editor() {
        return editor;
    }

    @Override
    public boolean ownsLogs() {
        return true;
    }

    @Override
    public void close() throws IOException {
        editor.close();
    }
}
