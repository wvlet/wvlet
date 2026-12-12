import * as monaco from 'monaco-editor';
import {KeyCode, KeyMod} from "monaco-editor";
import {setFunctionNames} from './WvletLanguage';

type HoverResult = {content: string, startLine: number, startColumn: number, endLine: number, endColumn: number};
type CompletionResult = {label: string, kind: number, detail: string};

export class MonacoEditor {
    private id: string;
    private initialText: string;
    private lang: string;
    private editor: monaco.editor.IStandaloneCodeEditor = null;
    private action: (arg: string) => void;
    private markers: monaco.editor.IEditorDecorationsCollection = null;

    constructor(id: string, lang: string, initialText: string, action: (arg:string) => void) {
        this.id = id;
        this.lang = lang;
        this.initialText = initialText;
        this.action = action;
    }

    private static languageServicesRegistered: boolean = false;

    /**
     * Register hover and completion for the `wvlet` language, once per page. Monaco providers are
     * global per language, so every Wvlet editor on the page gets them. `hover` returns markdown
     * and a 1-origin range, or null; `complete` returns LSP-style items (`kind` is an LSP
     * CompletionItemKind number). Both take the editor text and a 0-origin UTF-16 offset.
     * `functionNames` are highlighted as functions after a dot.
     */
    static registerLanguageServices(
        hover: (text: string, offset: number, editorId: string) => HoverResult | null | Promise<HoverResult | null>,
        complete: (text: string, offset: number, editorId: string) => CompletionResult[] | Promise<CompletionResult[]>,
        functionNames: string[] = []
    ): void {
        if (MonacoEditor.languageServicesRegistered) {
            return;
        }
        MonacoEditor.languageServicesRegistered = true;
        if (functionNames.length > 0) {
            setFunctionNames(functionNames);
        }
        // LSP CompletionItemKind -> Monaco's enum, for the kinds Wvlet completions use
        const K = monaco.languages.CompletionItemKind;
        const kinds: {[lsp: number]: monaco.languages.CompletionItemKind} = {
            3: K.Function, 5: K.Field, 6: K.Variable, 7: K.Class, 14: K.Keyword, 22: K.Struct,
        };
        monaco.languages.registerHoverProvider('wvlet', {
            provideHover: (model, position) => {
                const owner = MonacoEditor.ownerOf(model);
                return Promise.resolve(hover(model.getValue(), model.getOffsetAt(position), owner))
                    .then(h => {
                        if (!h || !h.content) {
                            return null;
                        }
                        return {
                            contents: [{value: h.content}],
                            range: new monaco.Range(h.startLine, h.startColumn, h.endLine, h.endColumn),
                        };
                    })
                    .catch(() => null);
            }
        });
        monaco.languages.registerCompletionItemProvider('wvlet', {
            triggerCharacters: ['.'],
            provideCompletionItems: (model, position) => {
                const word = model.getWordUntilPosition(position);
                const range = new monaco.Range(
                    position.lineNumber, word.startColumn, position.lineNumber, word.endColumn
                );
                // A function with arguments is inserted as a call with the cursor in its
                // parentheses, unless it already has them
                const line = model.getLineContent(position.lineNumber);
                const isCalled = line.charAt(position.column - 1) === '(';
                const R = monaco.languages.CompletionItemInsertTextRule;
                const asCall = (i: {kind: number, detail: string}) =>
                    i.kind === 3 && i.detail.startsWith('(') && !isCalled;
                const owner = MonacoEditor.ownerOf(model);
                return Promise.resolve(complete(model.getValue(), model.getOffsetAt(position), owner))
                    .catch(() => [] as CompletionResult[])
                    .then(items => ({
                    suggestions: (items ?? []).map((i, index) => ({
                        label: i.label,
                        // The items come best first; Monaco would sort equal matches by label
                        sortText: String(index).padStart(5, '0'),
                        kind: kinds[i.kind] ?? K.Text,
                        detail: i.detail,
                        insertText: asCall(i) ? `${i.label}($0)` : i.label,
                        insertTextRules: asCall(i) ? R.InsertAsSnippet : R.None,
                        range: range,
                    }))
                }));
            }
        });
    }

    // The id of the editor that owns each model, so the language services can tell editors apart
    private static owners: Map<string, string> = new Map();

    private static ownerOf(model: monaco.editor.ITextModel): string {
        return MonacoEditor.owners.get(model.uri.toString()) ?? "";
    }

    /**
     * Show compile errors as squiggles: each has a 1-origin `line` and `column` and a `message`. A
     * line of 0 marks the first line. An empty array clears them.
     */
    setDiagnostics(diagnostics: {line: number, column: number, message: string}[]): void {
        const model = this.editor?.getModel();
        if (!model) {
            return;
        }
        monaco.editor.setModelMarkers(model, 'wvlet-check', diagnostics.map(d => {
            const line = Math.max(1, Math.min(d.line || 1, model.getLineCount()));
            const start = Math.max(1, d.column || 1);
            // Underline to the end of the word at the error, or the rest of the line
            const word = model.getWordAtPosition({lineNumber: line, column: start});
            const end = word && word.endColumn > start ? word.endColumn : model.getLineMaxColumn(line);
            return {
                severity: monaco.MarkerSeverity.Error,
                message: d.message,
                startLineNumber: line,
                startColumn: start,
                endLineNumber: line,
                endColumn: Math.max(end, start + 1),
            };
        }));
    }

    /** Call `handler` after each edit of the text */
    onTextChange(handler: () => void): void {
        this.editor?.onDidChangeModelContent(() => handler());
    }

    /** Replace the selection (or insert at the cursor) with `text`, and focus the editor */
    insertText(text: string): void {
        if (!this.editor) {
            return;
        }
        const sel = this.editor.getSelection();
        if (sel) {
            this.editor.executeEdits('insert', [{range: sel, text: text, forceMoveMarkers: true}]);
        }
        this.editor.focus();
    }

    hello(): void {
        console.log("Hello, MonacoEditor");
    }

    // Light and dark color themes per language: vs-wvlet / vs-wvlet-light, vs-sql / vs-sql-light
    private static themesDefined: boolean = false;

    private static defineThemes(): void {
        if (MonacoEditor.themesDefined) {
            return;
        }
        MonacoEditor.themesDefined = true;
        const rules = [
            {token: 'keyword', foreground: '58ccf0'},
            {token: 'identifier', foreground: 'f8f8f2'},
            {token: 'type.identifier', foreground: 'aaaaff'},
            {token: 'type.keyword', foreground: 'cc99cc'},
            {token: 'predefined.sql', foreground: 'cc99ee'},
            {token: 'type.string', foreground: 'f8f8f2'},
            {token: 'string', foreground: 'f4c099'},
            {token: 'string.backquoted', foreground: 'f4c0cc'},
            {token: 'string.sql', foreground: 'f4c099'},
            {token: 'comment', foreground: '7282a4'},
            {token: 'operator', foreground: 'bd93f9'},
            {token: 'function', foreground: '58ccf0'},
            {token: 'number', foreground: 'b5cea8'},
            {token: 'invalid', foreground: 'ff0000'},
        ];
        const lightRules = [
            {token: 'keyword', foreground: '0b6bcb'},
            {token: 'identifier', foreground: '1f2328'},
            {token: 'type.identifier', foreground: '5a4fcf'},
            {token: 'type.keyword', foreground: '8a3ffc'},
            {token: 'predefined.sql', foreground: '8a3ffc'},
            {token: 'type.string', foreground: '1f2328'},
            {token: 'string', foreground: 'b35900'},
            {token: 'string.backquoted', foreground: 'b3366b'},
            {token: 'string.sql', foreground: 'b35900'},
            {token: 'comment', foreground: '6a737d'},
            {token: 'operator', foreground: '7c3aed'},
            {token: 'function', foreground: '0b6bcb'},
            {token: 'number', foreground: '098658'},
            {token: 'invalid', foreground: 'd00000'},
        ];
        for (const name of ['vs-wvlet', 'vs-sql']) {
            monaco.editor.defineTheme(name, {
                base: 'vs-dark',
                inherit: true,
                colors: {'editor.background': '#202124'},
                rules: rules
            });
            monaco.editor.defineTheme(`${name}-light`, {
                base: 'vs',
                inherit: true,
                colors: {'editor.background': '#ffffff'},
                rules: lightRules
            });
        }
    }

    private static darkMode: boolean = true;

    private themeName(): string {
        const base = this.lang == 'wvlet' ? 'vs-wvlet' : 'vs-sql';
        return MonacoEditor.darkMode ? base : `${base}-light`;
    }

    /** Switch every editor between the dark and light themes */
    setDarkMode(dark: boolean): void {
        MonacoEditor.darkMode = dark;
        monaco.editor.setTheme(this.themeName());
    }

    private static languagesWarmed: boolean = false;

    /**
     * Split `text` into colored tokens with the editors' tokenizer for `lang`: per line, each
     * token's start offset and type (e.g. `keyword.wvlet`). Until the language's tokenizer has
     * loaded, a line is one token of type ''.
     */
    static tokenize(text: string, lang: string): {offset: number, type: string}[][] {
        if (!MonacoEditor.languagesWarmed) {
            MonacoEditor.languagesWarmed = true;
            // Creating a model activates the languages' lazily loaded tokenizers
            for (const l of ['wvlet', 'sql']) {
                monaco.editor.createModel('', l).dispose();
            }
        }
        return monaco.editor.tokenize(text, lang)
            .map(line => line.map(t => ({offset: t.offset, type: t.type})));
    }

    private static followingDocumentTheme: boolean = false;

    /**
     * Keep every editor's theme in step with the page: dark when the root element's `data-theme`
     * is `dark`, or when it is unset and the system prefers dark. Call once per page.
     */
    static followDocumentTheme(): void {
        if (MonacoEditor.followingDocumentTheme) {
            return;
        }
        MonacoEditor.followingDocumentTheme = true;
        const root = document.documentElement;
        const media = window.matchMedia('(prefers-color-scheme: dark)');
        const apply = () => {
            const attr = root.getAttribute('data-theme');
            MonacoEditor.darkMode = attr === 'dark' || (attr !== 'light' && media.matches);
            MonacoEditor.defineThemes();
            monaco.editor.setTheme(MonacoEditor.darkMode ? 'vs-wvlet' : 'vs-wvlet-light');
        };
        new MutationObserver(apply).observe(root, {attributes: true, attributeFilter: ['data-theme']});
        media.addEventListener('change', apply);
        apply();
    }

    /** Change the language used for syntax highlighting */
    setLanguage(lang: string): void {
        if (this.editor && lang == this.editor.getModel().getLanguageId()) {
            return;
        }
        this.lang = lang;
        if (this.editor) {
            monaco.editor.setModelLanguage(this.editor.getModel(), lang);
            monaco.editor.setTheme(this.themeName());
            this.tokenizeNow();
        }
    }

    /**
     * Color the whole text now. Monaco tokenizes the visible lines 50 ms after they appear and
     * the rest when the page is idle, so a new editor first shows plain text; while queries keep
     * the page busy (a notebook running its cells), that lasts hundreds of milliseconds.
     * Editors here are small, so tokenizing everything up front is cheap.
     */
    private tokenizeNow(): void {
        const model = this.editor?.getModel() as any;
        if (model && model.getLineCount() <= MonacoEditor.eagerTokenizeMaxLines) {
            model.tokenization?.forceTokenization?.(model.getLineCount());
        }
    }

    private static readonly eagerTokenizeMaxLines = 2000;

    /** Scroll to a 1-origin line, select it, and focus the editor */
    revealLine(line: number): void {
        if (this.editor) {
            const model = this.editor.getModel();
            const n = Math.max(1, Math.min(line, model.getLineCount()));
            this.editor.revealLineInCenter(n);
            this.editor.setSelection(new monaco.Selection(n, 1, n, model.getLineMaxColumn(n)));
            this.editor.focus();
        }
    }

    /**
     * Show a marker in the glyph margin of each given 1-origin line, with its message on hover.
     * `kind` names the CSS class `wv-line-marker--<kind>` that draws the marker. An empty list
     * clears the markers; the margin appears with the first marker and then stays, so the text
     * doesn't shift on every edit.
     */
    setLineMarkers(markers: {line: number, kind: string, message: string, clickable?: boolean}[]): void {
        if (!this.editor) {
            return;
        }
        if (markers.length > 0) {
            this.editor.updateOptions({glyphMargin: true});
        }
        const fence = '```';
        const decorations = markers.map(m => ({
            range: new monaco.Range(m.line, 1, m.line, 1),
            options: {
                glyphMarginClassName: `wv-line-marker wv-line-marker--${m.kind}${m.clickable ? ' wv-line-marker--clickable' : ''}`,
                glyphMarginHoverMessage: {value: `${fence}\n${m.message.replaceAll(fence, "'''")}\n${fence}`},
            }
        }));
        if (this.markers) {
            this.markers.set(decorations);
        } else {
            this.markers = this.editor.createDecorationsCollection(decorations);
        }
    }

    /**
     * Call `handler` with the index (in the last `setLineMarkers`) of each line marker clicked in
     * the glyph margin. Markers move with the text while it is edited, so the index, not the line,
     * identifies one. Register after `render()`.
     */
    onMarkerClick(handler: (index: number) => void): void {
        if (!this.editor) {
            return;
        }
        this.editor.onMouseDown(e => {
            const t = e.target;
            if (t.type == monaco.editor.MouseTargetType.GUTTER_GLYPH_MARGIN && t.position) {
                const line = t.position.lineNumber;
                const index = (this.markers?.getRanges() ?? []).findIndex(r => r.startLineNumber == line);
                if (index >= 0) {
                    handler(index);
                }
            }
        });
    }

    focus(): void {
        if (this.editor) {
            this.editor.focus();
        }
    }

    /**
     * Size the editor to its text, between `min` and `max` pixels, for an editor in a page that
     * scrolls (a notebook cell). The mouse wheel scrolls the page unless the editor itself has
     * more to scroll.
     */
    enableAutoHeight(min: number, max: number, lineNumbers: boolean = false): void {
        if (!this.editor) {
            return;
        }
        // A notebook cell shows no line numbers, like Jupyter's
        this.editor.updateOptions({
            scrollBeyondLastLine: false,
            lineNumbers: lineNumbers ? 'on' : 'off',
            folding: false,
            lineDecorationsWidth: 10,
            scrollbar: {vertical: 'auto', horizontal: 'auto'},
        });
        const container = document.getElementById(this.id);
        const update = () => {
            const h = Math.min(max, Math.max(min, this.editor.getContentHeight()));
            container.style.height = `${h}px`;
            this.editor.layout({width: container.clientWidth, height: h});
        };
        this.editor.onDidContentSizeChange(update);
        update();
    }

    /** Release the editor, e.g. when its page or notebook cell goes away */
    dispose(): void {
        if (this.editor) {
            MonacoEditor.owners.delete(this.editor.getModel()?.uri.toString() ?? "");
            this.editor.dispose();
            this.editor = null;
            this.markers = null;
        }
    }

    render(): void {
        MonacoEditor.defineThemes();
        const theme: string = this.themeName();

        // Use relative font size (rem) to adjust the editor font size
        var fontSize = 0.80 * parseFloat(getComputedStyle(document.documentElement).fontSize);

        this.editor = monaco.editor.create(document.getElementById(this.id), {
            value: this.initialText,
            language: this.lang,
            theme: theme,
            fontSize: fontSize,
            fontFamily: 'Monaco, Consolas, ui-monospace, SFMono-Regular, Menlo, monospace',
            minimap: {
                enabled: false
            },
            scrollbar: {
                horizontal: 'hidden',
                // Show the slider only while the pointer is over the editor
                vertical: 'auto',
                verticalScrollbarSize: 8,
                useShadows: false,
                // Only at creation: updateOptions doesn't apply it. An editor with nothing left to
                // scroll lets the page or the panel around it scroll
                alwaysConsumeMouseWheel: false,
            },
            // The cursor line is outlined only in the editor being typed in, not in every cell
            renderLineHighlightOnlyWhenFocus: true,
            // No overview ruler strip on the right edge
            overviewRulerLanes: 0,
            overviewRulerBorder: false,
            hideCursorInOverviewRuler: true,
            wordWrapBreakAfterCharacters: '.,;',
            automaticLayout: true,
            // Completion and hover popups escape the editor's box, so a one-line cell can show them
            fixedOverflowWidgets: true,
            tabSize: 2
        })

        this.markers = null;
        MonacoEditor.owners.set(this.editor.getModel().uri.toString(), this.id);
        this.tokenizeNow();
        // Tell the page which editor has the focus, e.g. to select its notebook cell
        this.editor.onDidFocusEditorText(() => this.action('focus'));

        // Add shortcut key commands
        this.editor.addAction({
            id : "describe-query",
            label : "Describe Query",
            keybindings : [
                monaco.KeyMod.Shift | KeyCode.Enter,
                monaco.KeyMod.chord(
                    monaco.KeyMod.WinCtrl | KeyCode.KeyJ,
                    monaco.KeyMod.WinCtrl | KeyCode.KeyD
                ),
            ],
            run : async (editor, args) => {
                this.action('describe-query')
            },
        })

        this.editor.addAction({
            id : "run-subquery",
            label : "Run subquery",
            keybindings : [
                monaco.KeyMod.WinCtrl | KeyCode.Enter,
            ],
            run : async (editor, args) => {
                this.action('run-subquery')
            },
        })

        this.editor.addAction({
            id: "run-query",
            label: "Run Query",
            keybindings: [
                monaco.KeyMod.CtrlCmd | KeyCode.Enter,
                monaco.KeyMod.chord(
                    monaco.KeyMod.WinCtrl | KeyCode.KeyJ,
                    monaco.KeyMod.WinCtrl | KeyCode.KeyR
                ),
            ],
            run : async (editor, args) => {
                this.action('run-query')
            },
        })

        this.editor.addAction({
            id: "run-production-query",
            label: "Run query with production mode",
            keybindings: [
                monaco.KeyMod.Shift | KeyMod.CtrlCmd | KeyCode.Enter,
            ],
            run : async (editor, args) => {
                this.action('run-production-query')
            },
        })

    };

    setReadOnly(): void {
        // disable text edit
        this.editor.updateOptions({
            readOnly: true
        });
    }

    getText(): string {
        return this.editor.getValue();
    }

    setText(newText: string): void {
        this.editor.setValue(newText)
        this.tokenizeNow();
    }

    adjustHeight(newHeight: number): void {
        if (this.editor) {
            const w = this.editor.getLayoutInfo().width;
            const h = newHeight;
            this.adjustSize(w, h);
        }
    }

    adjustSize(newWidth: number, newHeight: number): void {
        if (this.editor) {
            this.editor.layout({
                width: newWidth,
                height: newHeight
            });
        }
    }

    getSelectedText(): string {
        const sel = this.editor.getSelection();
        if (!sel || sel.isEmpty()) {
            return "";
        }
        return this.editor.getModel()?.getValueInRange(sel) ?? "";
    }

    getLinePosition(): number {
        return this.editor.getPosition().lineNumber;
    }

    getColumnPosition(): number {
        return this.editor.getPosition().column;
    }

    enableWordWrap(): void {
        this.editor.updateOptions({
            wordWrap: 'on'
        });
    }
}
