import EditorWorker from "monaco-editor/editor/editor.worker?worker";

// globalAPI: window.monaco, which the tests of the page drive.
self.MonacoEnvironment = { globalAPI: true, getWorker: () => new EditorWorker() };
