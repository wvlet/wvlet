package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceFile
import wvlet.uni.test.UniTest

/** Text that is not a valid token fails where the mistake is, in both languages */
class LexicalErrorTest extends UniTest:

  private val q3 = "\"\"\""

  // (text with ^ before the reported position, message)
  private val both = List(
    "select ^`ab"               -> "Unclosed quoted name",
    "select ^'ab"               -> "Unclosed string literal",
    "select 1^_"                -> "A number can't end with '_'",
    "select 1^_.5"              -> "A number can't end with '_'",
    "select 1.5^_"              -> "A number can't end with '_'",
    "select 1, 1e2^_"           -> "A number can't end with '_'",
    "select ^\u201ca\u201d"     -> "Unexpected character '\u201c' (U+201C)",
    "select^\u00a01"            -> "Unexpected character U+00A0",
    "select 1 ^\u001a select 2" -> "Unexpected character U+001A",
    "select ^\ud83d\ude00"      -> "Unexpected character '\ud83d\ude00' (U+1F600)",
    "^\ufeffselect 1"           -> "Unexpected character U+FEFF",
    "select n^\u00e9"           -> "A name with '\u00e9' must be in backquotes",
    "select ^\u540d\u524d"      -> "A name with '\u540d' must be in backquotes"
  )

  private val wvletOnly = List(
    "from t\nwhere a = ^\"abc\nselect a" -> "Unclosed string literal",
    s"from t\nwhere a = ^${q3}abc\n"     -> "Unclosed multi-line string literal",
    "from t\nwhere a = s^\"abc ${x} d"   -> "Unclosed string",
    s"from sql^${q3}select $${x} a\n"    -> "Unclosed string",
    "from s^`ab"                         -> "Unclosed quoted name",
    "from s^`ab${x} c"                   -> "Unclosed quoted name",
    "from t\n^--- a doc\nselect a"       -> "Unclosed doc comment",
    "from t\n^/* a comment"              -> "Unclosed comment"
  )

  private val sqlOnly = List(
    "select ^\"abc"           -> "Unclosed quoted name",
    "select ^e'abc"           -> "Unclosed string literal",
    "select 1\n^/* a comment" -> "Unclosed comment"
  )

  private def check(marked: String, message: String, isSQL: Boolean): Unit =
    val offset = marked.indexOf('^')
    val text   = marked.replace("^", "")
    val unit   =
      if isSQL then
        CompilationUnit.fromSqlString(text)
      else
        CompilationUnit.fromWvletString(text)
    val e = intercept[WvletLangException] {
      ParserPhase.parseOnly(unit)
    }
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e.message.linesIterator.next() shouldBe s"[SYNTAX_ERROR] ${message}"
    e.sourceLocation.position shouldBe unit.sourceFile.sourceLocationAt(offset).position

  for (text, message) <- both ++ wvletOnly do
    test(s"fail in Wvlet: ${text.replace("\n", "\\n")}") {
      check(text, message, isSQL = false)
    }

  for (text, message) <- both ++ sqlOnly do
    test(s"fail in SQL: ${text.replace("\n", "\\n")}") {
      check(text, message, isSQL = true)
    }

  test("end a scan of text being typed, with an ERROR token") {
    def scan[T](scanner: ScannerBase[T], eof: T, error: T): Unit =
      val tokens = Iterator.continually(scanner.nextToken()).take(100).map(_.token).toList
      tokens shouldContain error
      tokens shouldContain eof
    val config               = ScannerConfig(reportErrorToken = true)
    def clean(t: String)     = SourceFile.fromWvletString(t.replace("^", ""))
    def isComment(m: String) = m == "Unclosed comment"
    for
      (text, message) <- both ++ wvletOnly
      if !isComment(message)
    do
      scan(WvletScanner(clean(text), config), WvletToken.EOF, WvletToken.ERROR)
    for
      (text, message) <- both ++ sqlOnly
      if !isComment(message)
    do
      scan(SqlScanner(clean(text), config), SqlToken.EOF, SqlToken.ERROR)
  }

  test("scan the text after an error as usual") {
    val scanner = WvletScanner(
      SourceFile.fromWvletString("1_ select"),
      ScannerConfig(reportErrorToken = true)
    )
    scanner.nextToken().token shouldBe WvletToken.ERROR
    val t = scanner.nextToken()
    (t.token, t.str) shouldBe (WvletToken.SELECT, "select")
  }

  test("keep a single letter outside of ASCII as a name") {
    ParserPhase.parseOnly(CompilationUnit.fromWvletString("from t select \u00e9, a"))
    ParserPhase.parseOnly(CompilationUnit.fromSqlString("select \u00e9, a from t"))
  }

  test("report the mistake that comes first, not one seen ahead") {
    // A look-ahead of several tokens reads past the `)`
    val e = intercept[WvletLangException] {
      ParserPhase.parseOnly(CompilationUnit.fromWvletString("val ) = 1_"))
    }
    e.sourceLocation.position.column shouldBe 5
    val scanner = WvletScanner(SourceFile.fromWvletString("a b 1_ c"))
    scanner.lookAhead()
    scanner.peekAhead(4).map(_.token).toList shouldBe
      List(WvletToken.IDENTIFIER, WvletToken.IDENTIFIER, WvletToken.ERROR, WvletToken.IDENTIFIER)
  }

  test("look ahead from inside an interpolated string") {
    val scanner = WvletScanner(SourceFile.fromWvletString("s\"a ${x} it's\" y"))
    Iterator.continually(scanner.nextToken()).takeWhile(_.str != "x").foreach(_ => ())
    scanner.lookAhead().token shouldBe WvletToken.R_BRACE
    scanner.peekAhead(3).map(t => (t.token, t.str)).toList shouldBe
      List(
        (WvletToken.R_BRACE, "}"),
        (WvletToken.STRING_PART, " it's"),
        (WvletToken.IDENTIFIER, "y")
      )
  }

  test("read --- in SQL as a line comment") {
    val scanner = SqlScanner(SourceFile.fromSqlString("---- a\nselect\n---\n1"))
    Iterator
      .continually(scanner.nextToken())
      .takeWhile(_.token != SqlToken.EOF)
      .map(t => (t.token, t.str))
      .toList shouldBe
      List(
        (SqlToken.COMMENT, "---- a"),
        (SqlToken.SELECT, "select"),
        (SqlToken.COMMENT, "---"),
        (SqlToken.INTEGER_LITERAL, "1")
      )
  }

  test("give tokens of a text with CR LF their own offsets and lines") {
    val lf   = "\n\nfrom t -- a\n\n\nwhere a = 'b\nc'\n  and d\n"
    val crlf = lf.replace("\n", "\r\n")
    for skipWhiteSpace <- List(true, false) do
      val src     = SourceFile.fromWvletString(crlf)
      val scanner = WvletScanner(src, ScannerConfig(skipWhiteSpace = skipWhiteSpace))
      val tokens  =
        Iterator.continually(scanner.nextToken()).takeWhile(_.token != WvletToken.EOF).toList
      for
        t <- tokens
        if t.token.isIdentifier || t.token.isKeyword
      do
        crlf.substring(t.offset, t.offset + t.length) shouldBe t.str
      tokens
        .sliding(2)
        .foreach {
          case List(a, b) =>
            (a.offset + a.length <= b.offset) shouldBe true;
          case _ =>
        }
      tokens.map(_.length).min shouldBe 1
      src.offsetToLine(tokens.find(_.str == "d").get.offset) shouldBe 7
    val e = intercept[WvletLangException] {
      ParserPhase.parseOnly(CompilationUnit.fromWvletString("from t\r\nwhere a = 1_\r\nselect a"))
    }
    e.sourceLocation.position.line shouldBe 2
    e.sourceLocation.codeLineAt shouldBe "where a = 1_"
  }

end LexicalErrorTest
