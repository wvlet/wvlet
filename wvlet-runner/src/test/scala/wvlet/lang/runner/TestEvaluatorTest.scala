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
    Seq(QueryResult.empty, ErrorResult(Exception("failed"))).foreach { r =>
      fails("_.size should be 0", r)("No query result to test")
      fails("_.rows should be []", r)("No query result to test")
      fails("_.columns should not contain 'b'", r)("No query result to test")
      fails("_.json should be ''", r)("No query result to test")
      fails("_.output should not contain 'x'", r)("No query result to test")
    }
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

end TestEvaluatorTest
