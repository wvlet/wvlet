package wvlet.lang.ui.component.monaco

import scala.scalajs.js
import scala.scalajs.js.annotation.JSGlobal

/**
  * The Scala.js facade of the Monaco editor wrapper in `MonacoEditor.ts`, which an app's `main.js`
  * imports and assigns to `window.MonacoEditor`
  */
@js.native
@JSGlobal("MonacoEditor")
class MonacoEditor(
    val id: String,
    lang: String,
    initialText: String,
    action: js.Function1[String, Unit] = { cmd =>
      // do nothing by default
    }
) extends js.Object:
  def hello(): Unit       = js.native
  def render(): Unit      = js.native
  def setReadOnly(): Unit = js.native

  /** Release the editor and its model; call when its element leaves the page */
  def dispose(): Unit                                 = js.native
  def adjustHeight(newHeight: Int): Unit              = js.native
  def adjustSize(newWidth: Int, newHeight: Int): Unit = js.native
  def getText(): String                               = js.native
  def setText(txt: String): Unit                      = js.native
  def getLinePosition(): Double                       = js.native

  /** The selected text, or an empty string when nothing is selected */
  def getSelectedText(): String        = js.native
  def getColumnPosition(): Double      = js.native
  def enableWordWrap(): Unit           = js.native
  def setDarkMode(dark: Boolean): Unit = js.native
  def setLanguage(lang: String): Unit  = js.native
  def focus(): Unit                    = js.native
  def revealLine(line: Int): Unit      = js.native

  /** Size the editor to its text, between `min` and `max` pixels (for notebook cells) */
  def enableAutoHeight(min: Int, max: Int, lineNumbers: Boolean = false): Unit = js.native

  /**
    * Show a marker in the glyph margin of lines: each element has `line` (1-origin), `kind` (CSS
    * class `wv-line-marker--<kind>`), `message` (shown on hover), and optionally `clickable` (a
    * pointer cursor, for markers handled by [[onMarkerClick]]). An empty array clears them.
    */
  def setLineMarkers(markers: js.Array[js.Dynamic]): Unit = js.native

  /** Call `handler` with the index, in the last `setLineMarkers`, of each marker clicked */
  def onMarkerClick(handler: js.Function1[Int, Unit]): Unit = js.native

  /**
    * Show compile errors as squiggles: each element has `line` and `column` (1-origin) and
    * `message`. An empty array clears them.
    */
  def setDiagnostics(diagnostics: js.Array[js.Dynamic]): Unit = js.native

  /** Call `handler` after each edit of the text */
  def onTextChange(handler: js.Function0[Unit]): Unit = js.native

  /** Replace the selection (or insert at the cursor) with `text`, and focus the editor */
  def insertText(text: String): Unit = js.native

end MonacoEditor

/** Static members of the MonacoEditor class */
@js.native
@JSGlobal("MonacoEditor")
object MonacoEditor extends js.Object:
  /**
    * Register hover and completion for the `wvlet` language on every editor of the page (only the
    * first call takes effect). Both callbacks get the editor text and a 0-origin offset: `hover`
    * returns `{content, startLine, startColumn, endLine, endColumn}` (markdown, 1-origin range) or
    * null, and `complete` returns an array of `{label, kind, detail}` with LSP item kinds.
    * `functionNames` are highlighted as function calls after a dot (`name.upper`).
    */
  def registerLanguageServices(
      hover: js.Function2[String, Int, js.Any],
      complete: js.Function2[String, Int, js.Array[js.Dynamic]],
      functionNames: js.Array[String]
  ): Unit = js.native

  /**
    * Like the other `registerLanguageServices`, for services that answer later: both callbacks also
    * get the id of the editor asked, and return a promise of the result
    */
  /**
    * Keep every editor's theme in step with the page's `data-theme` (or the system preference when
    * it is unset). Call once per page
    */
  def followDocumentTheme(): Unit = js.native

  /**
    * Split `text` into tokens with the editors' tokenizer for `lang` (`wvlet` or `sql`): per line,
    * objects with each token's start `offset` and `type`, e.g. `keyword.wvlet`
    */
  def tokenize(text: String, lang: String): js.Array[js.Array[js.Dynamic]] = js.native

  @scala.scalajs.js.annotation.JSName("registerLanguageServices")
  def registerAsyncLanguageServices(
      hover: js.Function3[String, Int, String, js.Promise[js.Any]],
      complete: js.Function3[String, Int, String, js.Promise[js.Array[js.Dynamic]]],
      functionNames: js.Array[String]
  ): Unit = js.native

end MonacoEditor
