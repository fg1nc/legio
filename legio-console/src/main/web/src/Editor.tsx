import { useEffect, useImperativeHandle, useLayoutEffect, useRef, type Ref } from "react";
import { monaco } from "./monaco";
import { suggest, type Names } from "./suggest";

export interface EditorHandle {
  text(): string;
  /** Replaces the whole query; Ctrl+Z brings the previous one back. */
  set(text: string): void;
  /** Writes at the caret, over the selection. */
  insert(text: string): void;
  /** Goes to a place of the query; lines and columns start at 1. */
  show(line: number, column: number): void;
  /** Underlines the name at this place, until the query changes. */
  mark(line: number, column: number, message: string): void;
  unmark(): void;
}

type CodeEditor = monaco.editor.IStandaloneCodeEditor;

const PLACEHOLDER = `SELECT ville, SUM(montant) AS total
FROM "https://exemple.org/ventes.parquet"
GROUP BY ville`;

const create = (element: HTMLElement): CodeEditor => monaco.editor.create(element, {
  language: "sql",
  placeholder: PLACEHOLDER,
  ariaLabel: "Requête SQL",
  automaticLayout: true,
  fixedOverflowWidgets: true,
  minimap: { enabled: false },
  wordWrap: "on",
  scrollBeyondLastLine: false,
  tabSize: 2,
  lineNumbersMinChars: 3,
  padding: { top: 8, bottom: 8 },
  wordBasedSuggestions: "off",
  scrollbar: { alwaysConsumeMouseWheel: false },
  fontSize: 13,
  lineHeight: 21,
  fontFamily: getComputedStyle(document.documentElement).getPropertyValue("--mono"),
});

const completion = (names: () => Names): monaco.languages.CompletionItemProvider => ({
  triggerCharacters: [".", '"', " "],
  async provideCompletionItems(model, position, context) {
    const text = model.getValue(), offset = model.getOffsetAt(position);
    const found = await suggest(text, text.slice(0, offset), context.triggerCharacter === " ", names());
    if (!found || model.isDisposed()) return { suggestions: [] };
    // The editor closes a quote as soon as it is opened: the name replaces both.
    const end = offset + (found.quoted && text[offset] === '"' ? 1 : 0);
    const range = monaco.Range.fromPositions(model.getPositionAt(found.start), model.getPositionAt(end));
    return { suggestions: found.items.map(({ kind, ...item }) => ({ ...item, range,
      kind: monaco.languages.CompletionItemKind[kind],
      insertTextRules: kind === "Function" ? monaco.languages.CompletionItemInsertTextRule.InsertAsSnippet : undefined })) };
  },
});

function handle(editor: CodeEditor): EditorHandle {
  const model = editor.getModel()!;
  const markers = (all: monaco.editor.IMarkerData[]) => monaco.editor.setModelMarkers(model, "legio", all);
  function replace(range: monaco.IRange, text: string) {
    editor.pushUndoStop();
    editor.executeEdits("legio", [{ range, text }], done => [monaco.Selection.fromPositions(done[0].range.getEndPosition())]);
    editor.pushUndoStop();
    editor.focus();
  }
  return {
    text: () => model.getValue(monaco.editor.EndOfLinePreference.LF),
    set: text => replace(model.getFullModelRange(), text),
    insert: text => replace(editor.getSelection()!, text),
    show(line, column) {
      const at = model.validatePosition({ lineNumber: line, column });
      editor.setPosition(at);
      editor.revealPositionInCenterIfOutsideViewport(at);
      editor.focus();
    },
    mark(line, column, message) {
      const at = model.validatePosition({ lineNumber: line, column }), word = model.getWordAtPosition(at);
      markers([{ message, severity: monaco.MarkerSeverity.Error, startLineNumber: at.lineNumber, endLineNumber: at.lineNumber,
        startColumn: word?.startColumn ?? at.column, endColumn: word?.endColumn ?? at.column + 1 }]);
    },
    unmark: () => markers([]),
  };
}

export function Editor({ ref, names, onRun }: { ref: Ref<EditorHandle>; names: Names; onRun: () => void }) {
  const element = useRef<HTMLDivElement>(null), editor = useRef<CodeEditor>(null);
  // Monaco keeps the functions it is given: they read the last names and the last callback here.
  const last = useRef({ names, onRun });
  useEffect(() => { last.current = { names, onRun }; });

  useLayoutEffect(() => {
    const created = editor.current = create(element.current!);
    const provider = monaco.languages.registerCompletionItemProvider("sql", completion(() => last.current.names));
    created.addCommand(monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter, () => last.current.onRun());
    // The search of the page, everywhere the same key; Monaco starts its two-key commands with it.
    created.addCommand(monaco.KeyMod.CtrlCmd | monaco.KeyCode.KeyK, () => document.getElementById("find")?.click());
    created.onDidChangeModelContent(() => monaco.editor.setModelMarkers(created.getModel()!, "legio", []));
    return () => {
      provider.dispose();
      created.getModel()?.dispose();
      created.dispose();
    };
  }, []);
  useImperativeHandle(ref, () => handle(editor.current!), []);

  return <div className="sql-editor" ref={element} />;
}
