package wvlet.lang.compiler.parser

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceFile
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.PackageDef
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Random
import scala.util.Try

class SyntaxErrorRecoveryTest extends UniTest:

  private def intact(text: String, sql: Boolean = false): ParsedText = ParserPhase.parseIntact(
    if sql then
      CompilationUnit.fromSqlString(text)
    else
      CompilationUnit.fromWvletString(text)
  )

  private def statementsOf(plan: LogicalPlan): List[LogicalPlan] =
    plan match
      case p: PackageDef =>
        p.statements
      case other =>
        List(other)

  private def linesOf(p: ParsedText): List[Int] = p.syntaxErrors.map(_.sourceLocation.position.line)

  test("keep the statements around those with errors") {
    val p = intact("""model a = {
        |  from t
        |  slect x, from
        |}
        |
        |model b = { from t select y }
        |
        |from b
        |where (y = 1
        |
        |val z = 1
        |val = 2
        |def f(x: int): int = x
        |from a""".stripMargin)
    linesOf(p) shouldBe List(4, 9, 12)
    statementsOf(p.plan).map(_.nodeName) shouldBe
      List("ModelDef", "ValDef", "TopLevelFunctionDef", "Query")
  }

  test("go on after a semicolon") {
    val p = intact("from t select; from u; from; from v")
    linesOf(p).size shouldBe 2
    statementsOf(p.plan).size shouldBe 2

    val sql = intact("select 1; select from t; select 2 x y; select 3", sql = true)
    linesOf(sql).size shouldBe 2
    statementsOf(sql.plan).size shouldBe 2
  }

  test("don't go on within the statement with the error") {
    // The indented lines and the closing brace belong to the broken model
    linesOf(intact("model a = {\n  form t\n  where a\n  | from x\n}\n")) shouldBe List(2)
  }

  test("don't go on within a transaction") {
    val wv = intact("transaction {\n  from t where;\n  from u;\n}\nfrom v")
    linesOf(wv).size shouldBe 1
    statementsOf(wv.plan).size shouldBe 1

    val sql = intact("begin; selec 1; select 2; commit; select 3", sql = true)
    linesOf(sql).size shouldBe 1
    statementsOf(sql.plan).size shouldBe 1
  }

  test("read indented text") {
    val p = intact("    from t group a\n    from u\n      where a =\n    limit 1\n    from v")
    linesOf(p) shouldBe List(1, 4)
    statementsOf(p.plan).size shouldBe 1
  }

  test("go on after an unclosed quote") {
    val p = intact("from t where a = 'abc\nfrom u\n")
    linesOf(p) shouldBe List(1)
    statementsOf(p.plan).size shouldBe 1
  }

  test("report every error of a text that must be valid") {
    val e = intercept[WvletLangException] {
      ParserPhase.parseOnly(CompilationUnit.fromWvletString("from t where\nlimit 1\n\nfrom v add"))
    }
    e.sourceLocation.position.line shouldBe 2
    e.getMessage shouldContain "Expected a value after 'where', but found 'limit'"
    e.getMessage shouldContain "'add' needs at least one item after it"
    e.getMessage.split("\\[SYNTAX_ERROR\\]").length shouldBe 3
  }

  test("give up after a few errors") {
    val broken = "from t where\n;" * 1000
    val e      = intercept[WvletLangException] {
      ParserPhase.parseOnly(CompilationUnit.fromWvletString(broken))
    }
    e.getMessage.split("\\[SYNTAX_ERROR\\]").length - 1 shouldBe ParsedText.maxErrorsInMessage
    intact(broken).errors.size shouldBe 100
  }

  test("read a file of 10,000 statements") {
    val n = 10000
    statementsOf(ParserPhase.parseOnly(CompilationUnit.fromWvletString("from t\nlimit 1\n" * n)))
      .size shouldBe n
    statementsOf(ParserPhase.parseOnly(CompilationUnit.fromSqlString("select 1;\n" * n)))
      .size shouldBe n
  }

  // Every file with WVLET_PARSER_MUTATIONS=all
  private val all  = sys.env.get("WVLET_PARSER_MUTATIONS").contains("all")
  private val seed = 20261224L

  /** The text with one token deleted, inserted, or swapped with the next one, or cut off at one */
  private def mutate(text: String, tokens: IndexedSeq[(Int, Int)], random: Random): String =
    val i              = random.nextInt(tokens.size)
    val (start, end)   = tokens(i)
    val (start2, end2) = tokens((i + 1).min(tokens.size - 1))
    random.nextInt(4) match
      case 0 =>
        text.substring(0, start) + text.substring(end)
      case 1 =>
        val (s, e) = tokens(random.nextInt(tokens.size))
        s"${text.substring(0, start)}${text.substring(s, e)} ${text.substring(start)}"
      case 2 =>
        // Half-typed, in the middle of a token
        text.substring(0, (start + end + 1) / 2)
      case _ if start2 >= end =>
        text.substring(0, start) + text.substring(start2, end2) + text.substring(end, start2) +
          text.substring(start, end) + text.substring(end2)
      case _ =>
        text.substring(0, start) + text.substring(end)

  private def tokensOf(file: SourceFile): IndexedSeq[(Int, Int)] =
    val config = ScannerConfig(skipComments = true, reportErrorToken = true)
    def spans[T](next: () => TokenData[T], isEnd: T => Boolean) =
      Iterator
        .continually(next())
        .takeWhile(t => !isEnd(t.token))
        .map(t => (t.span.start, t.span.end))
        .filter((s, e) => s < e)
        .toIndexedSeq
    if file.isSQL then
      val s = SqlScanner(file, config)
      spans(() => s.nextToken(), _ == SqlToken.EOF)
    else
      val s = WvletScanner(file, config)
      spans(() => s.nextToken(), _ == WvletToken.EOF)

  test("report few errors for a mistake in one token") {
    val files =
      Files
        .walk(Path.of("spec"))
        .iterator()
        .asScala
        .map(_.toString)
        .filter(p => p.endsWith(".wv") || p.endsWith(".sql"))
        .toList
        .sorted
    val random = Random(seed)
    val sample =
      if all then
        files
      else
        random.shuffle(files).take(150)
    var numErrors = List.empty[Int]
    var problems  = List.empty[String]
    for
      path <- sample
      text = Files.readString(Path.of(path))
      name = Path.of(path).getFileName.toString
      if Try(ParserPhase.parseOnly(CompilationUnit(SourceFile.fromString(name, text)))).isSuccess
      tokens = tokensOf(SourceFile.fromString(name, text))
      if tokens.nonEmpty
      _ <- 1 to 3
    do
      val mutated                 = mutate(text, tokens, random)
      def unit                    = CompilationUnit(SourceFile.fromString(name, mutated))
      val parsed                  = ParserPhase.parseIntact(unit)
      val strict: List[Throwable] =
        try
          ParserPhase.parseOnly(unit)
          Nil
        catch
          case e: Throwable =>
            List(e)
      val problem =
        parsed.errors.find(e => !e.isInstanceOf[WvletLangException]) match
          case Some(e) =>
            Some(s"crashed with ${e}")
          case None =>
            (strict.headOption, parsed.syntaxErrors.headOption) match
              case (None, None) =>
                None
              case (Some(s: WvletLangException), Some(p))
                  if s.sourceLocation == p.sourceLocation &&
                    s.getMessage.startsWith(p.getMessage.stripTrailing) =>
                None
              case (s, p) =>
                Some(s"strict parsing gives ${s}, and recovery ${p}")
      problem.foreach(p => problems = s"${path}: ${p}\n${mutated.take(3000)}" :: problems)
      if parsed.errors.size > 3 then
        debug(s"${parsed.errors.size} errors in ${path}:\n${mutated}")
      if parsed.errors.nonEmpty then
        numErrors = parsed.errors.size :: numErrors
    end for
    problems.reverse.mkString("\n\n") shouldBe ""
    val few = numErrors.count(_ <= 3)
    info(
      s"${numErrors.size} texts with errors, ${few} of them with at most 3 (max ${numErrors.max})"
    )
    (few >= numErrors.size * 0.95) shouldBe true
  }

end SyntaxErrorRecoveryTest
