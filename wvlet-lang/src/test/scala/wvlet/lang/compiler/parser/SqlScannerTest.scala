package wvlet.lang.compiler.parser

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.uni.test.UniTest
import wvlet.lang.compiler.SourceFile

class SqlScannerTest extends UniTest:
  inline def testScanToken(txt: String, expectedToken: SqlToken): Unit =
    test(s"scan ${txt}") {
      val src     = SourceFile.fromSqlString(txt)
      val scanner = SqlScanner(src)
      val token   = scanner.nextToken()
      debug(token)
      token.token shouldBe expectedToken
      token.offset shouldBe 0
      token.str shouldBe expectedToken.str
      token.length shouldBe expectedToken.str.length

      val token2 = scanner.nextToken()
      debug(token2)
      token2.token shouldBe SqlToken.EOF
      token2.offset shouldBe token.length
      token2.str shouldBe ""
      token2.length shouldBe 0
    }

  def checkTokens(src: String, expected: (SqlToken, String)*): Unit =
    val scanner = SqlScanner(SourceFile.fromSqlString(src))
    for (expectedToken, expectedStr) <- expected do
      val token = scanner.nextToken()
      debug(token)
      token.token shouldBe expectedToken
      token.str shouldBe expectedStr
    val eof = scanner.nextToken()
    eof.token shouldBe SqlToken.EOF

  SqlToken
    .allKeywordsAndSymbols
    .foreach: t =>
      testScanToken(t.str, t)

  test("read keywords in mixed case, and keep the case of names") {
    checkTokens(
      "Select Key As Total",
      SqlToken.SELECT     -> "Select",
      SqlToken.KEY        -> "Key",
      SqlToken.AS         -> "As",
      SqlToken.IDENTIFIER -> "Total"
    )
  }

  test("read comment") {
    val src =
      """-- line comment
        |from A""".stripMargin
    val scanner = SqlScanner(SourceFile.fromSqlString(src))
    var token   = scanner.nextToken()
    debug(token)
    token.token shouldBe SqlToken.COMMENT
    token.str shouldBe "-- line comment"

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe SqlToken.FROM
    token = scanner.nextToken()
    debug(token)
    token.token shouldBe SqlToken.IDENTIFIER
    token.str shouldBe "A"
    token = scanner.nextToken()
    debug(token)
    token.token shouldBe SqlToken.EOF
  }

  test("read block comment") {
    val src =
      """/* block comment */
        |from A""".stripMargin
    val scanner = SqlScanner(SourceFile.fromSqlString(src))
    var token   = scanner.nextToken()
    debug(token)
    token.token shouldBe SqlToken.COMMENT
    token.str shouldBe "/* block comment */"

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe SqlToken.FROM
    token = scanner.nextToken()
    debug(token)
    token.token shouldBe SqlToken.IDENTIFIER
    token.str shouldBe "A"
    token = scanner.nextToken()
    debug(token)
    token.token shouldBe SqlToken.EOF
    token.offset shouldBe src.length
    token.length shouldBe 0
  }

  test("read a doubled quote inside a quoted name as one") {
    val q     = "\""
    checkTokens(s"${q}my${q}${q}col${q}", SqlToken.DOUBLE_QUOTE_STRING     -> s"my${q}col")
    checkTokens(s"${q}${q}${q}a${q}${q}${q}", SqlToken.DOUBLE_QUOTE_STRING -> s"${q}a${q}")
    checkTokens(s"`my``col`", SqlToken.BACK_QUOTED_IDENTIFIER              -> "my`col")
    checkTokens(s"`a${q}b`", SqlToken.BACK_QUOTED_IDENTIFIER               -> s"a${q}b")
    checkTokens(
      s"${q}a${q} ${q}b${q}",
      SqlToken.DOUBLE_QUOTE_STRING -> "a",
      SqlToken.DOUBLE_QUOTE_STRING -> "b"
    )
  }

  test("end a block comment at its first */") {
    for comment <- List("/**/", "/***/", "/* a **/", "/*/ a */", "/* a * b */") do
      checkTokens(s"${comment} 1", SqlToken.COMMENT -> comment, SqlToken.INTEGER_LITERAL -> "1")
  }

  test("report unclosed comments, names, and strings") {
    for (text, what) <- List(
        "/* a"  -> "comment",
        "/*/"   -> "comment",
        "`a``"  -> "quoted name",
        "\"a"   -> "quoted name",
        "'it''" -> "string literal"
      )
    do
      val e = intercept[WvletLangException] {
        SqlParser(CompilationUnit.fromSqlString(s"select 1 as x, ${text}")).parse()
      }
      e.getMessage shouldContain s"Unclosed ${what}"
    val e = intercept[WvletLangException] {
      WvletParser(CompilationUnit.fromWvletString("from [[1]] as t(a) /* note")).parse()
    }
    e.getMessage shouldContain "Unclosed comment"
  }

  test("scan >> as two GT tokens") {
    checkTokens(">>", SqlToken.GT -> ">", SqlToken.GT -> ">")
  }

  test("scan >>> as three GT tokens") {
    checkTokens(">>>", SqlToken.GT -> ">", SqlToken.GT -> ">", SqlToken.GT -> ">")
  }

  test("scan nested array type array<array<int>>") {
    checkTokens(
      "array<array<int>>",
      SqlToken.ARRAY      -> "array",
      SqlToken.LT         -> "<",
      SqlToken.ARRAY      -> "array",
      SqlToken.LT         -> "<",
      SqlToken.IDENTIFIER -> "int",
      SqlToken.GT         -> ">",
      SqlToken.GT         -> ">"
    )
  }

  test("ensure >= still works as single token") {
    checkTokens(">=", SqlToken.GTEQ -> ">=")
  }

end SqlScannerTest
