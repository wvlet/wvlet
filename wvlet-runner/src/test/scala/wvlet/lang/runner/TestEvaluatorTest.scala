package wvlet.lang.runner

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.plan.TestRelation
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import scala.collection.immutable.ListMap

/** A test must fail unless its comparison was made and held */
class TestEvaluatorTest extends UniTest:

  private def table(values: Any*): TableRows = TableRows(
    DataType.SchemaType(
      None,
      Name.NoTypeName,
      List(NamedType(Name.termName("a"), DataType.AnyType))
    ),
    values.map(v => ListMap("a" -> v)),
    values.size
  )

  private val workEnv = WorkEnv(".", logLevel = LogLevel.WARN)
  private val context =
    Compiler(CompilerOptions(sourceFolders = Nil, workEnv = workEnv))
      .compileSingleUnit(CompilationUnit.fromWvletString("select 1"))
      .context

  private def evaluate(test: String, result: QueryResult): QueryResult =
    val unit  = CompilationUnit.fromWvletString(s"from t\ntest ${test}")
    var found = Option.empty[TestRelation]
    ParserPhase
      .parseOnly(unit)
      .traverse { case t: TestRelation =>
        found = Some(t)
      }
    TestEvaluator.evaluate(found.get, result, workEnv)(using context.withCompilationUnit(unit))

  private def passes(test: String, result: QueryResult = table(1L)): Unit =
    evaluate(test, result) shouldMatch { case _: TestSuccess =>
    }

  private def fails(test: String, result: QueryResult = table(1L))(message: String): Unit =
    evaluate(test, result) shouldMatch { case f: TestFailure =>
      f.msg shouldContain message
    }

  test("fail on expressions that aren't supported") {
    fails("_.size between 5 and 6")("Unsupported test expression")
    fails("_.size")("Unsupported test expression")
    fails("_.size + 1 should be _.size + 7")("Unsupported test expression")
    fails("_.size + 1 should not be 1")("Unsupported test expression")
    fails("_.rowz should be [[1]]")("Unsupported result inspection function")
    fails("_.columns should be [a]")("Unsupported test expression")
    fails("-'a' should be 'a'")("A sign needs a number")
    fails("+'a' should be 'a'")("A sign needs a number")
    passes("_.size should be +1")
    fails("_.size should be -1")("was not equal to")
  }

  test("fail on values that can't be compared") {
    fails("_.size < 'a'")("Can't compare")
    fails("_.size <= 'a'")("Can't compare")
    fails("_.size > null")("Can't compare")
    fails("_.size >= null")("Can't compare")
    fails("_.size should contain 1")("not supported")
    fails("_.size should not contain 2")("not supported")
  }

  test("order numbers of different types") {
    passes("_.size < 1.5")
    passes("_.size >= 1")
    fails("_.size > 1.5")("was not greater than")
  }

  test("contain what equals a value") {
    // Values that `should be` takes as equal, such as decimals that arrive as text
    passes("_.rows should contain [1]", table("1.0"))
    fails("_.rows should not contain [1]", table(java.math.BigDecimal("1.0")))("contained")
    passes("_.rows should not contain [2]")
  }

  test("fail without the rows to test") {
    for (r, message) <- Seq(
        (QueryResult.empty, "No query result to test"),
        (ErrorResult(Exception("failed")), "The query failed: failed")
      )
    do
      fails("_.size should be 0", r)(message)
      fails("_.rows should be []", r)(message)
      fails("_.columns should not contain 'b'", r)(message)
      fails("_.json should be ''", r)(message)
      fails("_.output should not contain 'x'", r)(message)
    val part = table(1L).copy(totalRows = 2)
    fails("_.rows should not contain [2]", part)("only a part")
    fails("_.json should not contain '2'", part)("only a part")
    passes("_.size should be 2", part)
    fails("_.size should be 1", table(1L).copy(hasMoreRows = true))("not known")
  }

  test("compare the rows") {
    passes("_.rows should be [[1]]")
    passes("_.rows should be [[null]]", table(null))
    fails("_.rows should be [[2]]")("was not equal to")
    fails("_.rows should be [[null]]", table("null"))("was not equal to")
  }

  private def typed(tpe: DataType, values: Any*): TableRows =
    val t = table(values*)
    t.copy(
      schema = DataType.SchemaType(None, Name.NoTypeName, List(NamedType(Name.termName("a"), tpe))),
      valueSource = ValueSource.Engine
    )

  test("compare exactly by the type of the schema") {
    val dec = DataType.DecimalType.of(10, 2)
    passes("_.rows should be exactly [[1]]", typed(DataType.LongType, 1L))
    passes("_.rows should be exactly [[1.0]]", typed(dec, "1.00"))
    fails("_.rows should be exactly [[1]]", typed(dec, "1.00"))("was not exactly")
    fails("_.rows should be exactly [['1.00']]", typed(dec, "1.00"))("was not exactly")
    passes("_.rows should be exactly [['1.00']]", typed(DataType.StringType, "1.00"))
    passes("_.rows should be exactly [[-0.0::double]]", typed(DataType.DoubleType, -0.0))
    fails("_.rows should be exactly [[0.0::double]]", typed(DataType.DoubleType, -0.0))(
      "was not exactly"
    )
    passes("_.rows should be exactly [['NaN'::double]]", typed(DataType.DoubleType, Double.NaN))
    val wide = typed(DataType.UnresolvedType("hugeint"), "9223372036854775808")
    passes("_.rows should be exactly [[9223372036854775808]]", wide)
    fails("_.rows should not be exactly [[9223372036854775808]]", wide)("are the same")
    val min = typed(DataType.LongType, Long.MinValue)
    passes("_.rows should be exactly [[-9223372036854775808]]", min)
    fails("_.rows should not be exactly [[-9223372036854775808]]", min)("are the same")
    passes("_.rows should be exactly [[1e3::double]]", typed(DataType.DoubleType, 1000.0))
    passes("_.rows should be exactly [[1e3]]", typed(DataType.DoubleType, 1000.0))
    passes("_.rows should not be exactly [[1e0]]", typed(DataType.LongType, 1L))
    passes("_.rows should be exactly [[0.1::float]]", typed(DataType.FloatType, 0.1f))
    passes(
      "_.rows should be exactly [['2024-01-02'::date]]",
      typed(DataType.DateType, "2024-01-02")
    )
    passes("_.rows should be exactly [[null]]", typed(DataType.AnyType, null))
    val list = DataType.ArrayType(DataType.LongType)
    passes("_.rows should be exactly [[[1, null]]]", typed(list, Seq(1L, null)))
    fails("_.rows should be exactly [[[1, 2]]]", typed(list, Seq(2L, 1L)))("was not exactly")
  }

  test("fail both ways on values that aren't known") {
    for
      op <- Seq("should be exactly", "should not be exactly")
      t  <- Seq(
        table(1L),
        typed(DataType.AnyType, 1L),
        typed(DataType.JsonType, "1"),
        typed(DataType.LongType, "x"),
        typed(DataType.ArrayType(DataType.DateType), Seq(19724L)),
        typed(DataType.LongType, 1L).copy(valueSource = ValueSource.Text)
      )
    do
      evaluate(s"_.rows ${op} [[1]]", t) shouldMatch { case _: TestFailure =>
      }
    val int = typed(DataType.LongType, 1L)
    for op <- Seq("should be exactly", "should not be exactly") do
      fails(s"_.rows ${op} [['x'::double]]", int)("Unsupported cast")
      fails(s"_.rows ${op} [[1.25::decimal[10,1]]]", int)("Unsupported cast")
      fails(s"_.rows ${op} [1]", int)("must be a list")
      fails(s"_.rows ${op} 1", int)("needs rows")
  }

  test("reject casts that change the value") {
    val int = typed(DataType.LongType, 1L)
    for
      op <- Seq("should be exactly", "should not be exactly")
      v  <- Seq(
        "300::tinyint",
        "256::utinyint",
        "-1::utinyint",
        "(-1)::utinyint",
        "-129::tinyint",
        "3000000000::int",
        "123::decimal[2,0]",
        "1e400::double",
        "1e39::float",
        "'abc'::varchar[2]"
      )
    do
      fails(s"_.rows ${op} [[${v}]]", int)("Unsupported cast")
    for v <- Seq("-'1'::varchar", "+'1'::varchar", "+'2024-01-02'::date") do
      fails(s"_.rows should be exactly [[${v}]]", int)("A sign needs a number")
    passes(
      "_.rows should be exactly [[-'Infinity'::double]]",
      typed(DataType.DoubleType, Double.NegativeInfinity)
    )
    passes("_.rows should be exactly [[127::tinyint]]", typed(DataType.LongType, 127L))
    passes("_.rows should be exactly [[-128::tinyint]]", typed(DataType.LongType, -128L))
    passes("_.rows should be exactly [[(-128)::tinyint]]", typed(DataType.LongType, -128L))
    passes("_.rows should be exactly [[-(-5)::int]]", typed(DataType.LongType, 5L))
    passes(
      "_.rows should be exactly [[99.5::decimal[3,1]]]",
      typed(DataType.DecimalType.of(3, 1), "99.5")
    )
    passes(
      "_.rows should be exactly [[0.01::decimal[2,2]]]",
      typed(DataType.DecimalType.of(2, 2), "0.01")
    )
  }

  test("read underscores in exponents") {
    passes("_.rows should be [[1_0e3]]", table(10000.0))
  }

  test("show rows that are the same only to Scala apart") {
    evaluate("_.rows should be {['x']}", table(1L, 1.5, "1")) shouldMatch { case f: TestFailure =>
      f.msg shouldContain "unexpected: [1]"
      f.msg shouldContain "unexpected: ['1']"
    }
    evaluate("_.rows should be {['x']}", table((1 to 100000).map(_.toLong).toList)) shouldMatch {
      case f: TestFailure =>
        (f.msg.length < 1000) shouldBe true
    }
  }

  test("pair rows in any order, though equality isn't transitive") {
    val t = table("1.0", "1")
    // '1' must pair with '1', and 1 with '1.0', in every order of the rows
    passes("_.rows should be {[1], ['1']}", t)
    passes("_.rows should be {['1'], [1]}", t)
    passes("_.rows should be {[1], ['1']}", table("1", "1.0"))
    fails("_.rows should be {['1'], ['1']}", t)("1 missing, 1 unexpected")
    passes("_.rows should be {['b'], ['a'], ['b']}", table("a", "b", "b"))
    fails("_.rows should be {['b'], ['a']}", table("a", "b", "b"))("1 unexpected")
  }

  test("pair many rows") {
    val values = (1 to 300).map(_.toLong)
    passes(
      s"_.rows should be {${values.reverse.map(v => s"[${v}]").mkString(", ")}}",
      table(values*)
    )
  }

  test("summarize many unexpected rows, and show both sides") {
    val many = table((1 to 100000).map(i => s"${i}" * 100)*)
    fails("_.rows should be {['x']}", many)("1 missing, 100000 unexpected")
    fails("_.rows should be {['x']}", many)("missing: ['x']")
    val wideText = typed(DataType.StringType, (1 to 100).map(i => s"${i}" * 100)*)
    fails("_.rows should be exactly [['x']]", wideText)("was not exactly\n[['x']]")
  }

  test("keep parsing other expected values in braces") {
    fails("_.rows should be {a: 1}")("Unsupported test expression")
    fails("_.rows should be {from t}")("Unsupported test expression")
  }

  test("reject other braces") {
    for t <- Seq("{}", "{1}", "{[1], 2}", "{[1] [2]}") do
      val e = intercept[wvlet.lang.api.WvletLangException] {
        evaluate(s"_.rows should be ${t}", table(1L))
      }
      e.statusCode shouldBe wvlet.lang.api.StatusCode.SYNTAX_ERROR
  }

end TestEvaluatorTest
