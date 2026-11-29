package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.uni.test.UniTest

import java.sql.DriverManager

/**
  * Expressions matched before they are bound (ORDER BY keys with select items, grouping sets, the
  * conjuncts of OR branches) are told apart by what they mean, not by their SQL text. The expected
  * rows are DuckDB's for the query as written, not for the generated SQL, which could lose the same
  * part
  */
class EngineSourceKeyTest extends UniTest:
  private val conformance = EngineConformance("spec/basic", Nil, _ => ())
  private val duckdb      = DriverManager.getConnection("jdbc:duckdb:")

  override def afterAll: Unit =
    conformance.close()
    duckdb.close()

  // The second string has two spaces
  private val t = "(values (1, 'a b'), (2, 'a  b'), (3, 'c')) as t(k, s)"
  private val u = s"(select k, 4 - k as j, s from ${t}) as u"

  private def engineRows(source: SourceFile): Seq[String] =
    // A failure, not an error, so that the other tests still run
    try
      val unit     = CompilationUnit(source)
      val compiler = Compiler(
        CompilerOptions(
          sourceFolders = Nil,
          workEnv = WorkEnv("spec/basic"),
          dbType = DBType.DuckDB
        )
      )
      val r         = compiler.compileSingleUnit(unit)
      given Context = r.context
      val rel       = EngineTPCHBench.queryOf(unit).getOrElse(fail("no query"))
      conformance
        .engine
        .execute(rel)
        .rows
        .map(r => r.indices.map(i => String.valueOf(r(i))).mkString("|"))
        .toSeq
    catch
      case e: Exception =>
        fail(s"${e.getMessage}\n${source.getContentAsString}")

  private def duckdbRows(q: String): Seq[String] =
    val rs = duckdb.createStatement().executeQuery(q)
    val n  = rs.getMetaData.getColumnCount
    val b  = Seq.newBuilder[String]
    while rs.next() do
      b += (1 to n).map(i => String.valueOf(rs.getObject(i))).mkString("|")
    b.result()

  private def check(q: String): Unit =
    val expected = duckdbRows(q)
    expected.isEmpty shouldBe false
    engineRows(SourceFile.fromString("q.sql", q)) shouldBe expected

  test("sort by a string that differs from the select item's in whitespace") {
    check(s"select k, replace(s, 'a b', 'z') as r from ${t} order by replace(s, 'a  b', 'z'), k")
    check(s"select k, s = 'a b' as e from ${t} order by s = 'a  b', k")
  }

  test("group by strings that differ in whitespace") {
    check(s"""select s = 'a b' as e, s = 'a  b' as f, count(*) as n from ${t}
         |group by grouping sets ((s = 'a b'), (s = 'a  b')) order by e, f, n""".stripMargin)
    check(
      s"select count(*) as n from ${t} group by rollup (replace(s, 'a b', 'x'), replace(s, 'a  b', 'x')) order by n"
    )
  }

  test("sort by a call whose argument compares another column") {
    check(s"select k, j, coalesce(k = 1, false) as x from ${u} order by coalesce(j = 1, false), k")
  }

  test("group by calls whose arguments compare different columns") {
    check(s"""select coalesce(k = 1, false) as x, count(*) as n from ${u}
         |group by grouping sets ((coalesce(k = 1, false)), (coalesce(j = 1, false)))
         |order by x, n""".stripMargin)
  }

  test("factor OR branches whose calls compare different columns") {
    // The constant EXISTS keeps the condition in Planner.factorOr
    check(s"""select k from ${u}
         |where ((coalesce(k = 1, false) and s = 'a b') or (coalesce(j = 1, false) and s = 'c'))
         |  and true = (exists (select 1)) order by k""".stripMargin)
  }

  // Over a Distinct, a sort key that matches no select item is an error
  test("still match a sort key written in another way") {
    check(s"""select distinct ("k" * 2) % 5 as x from ${t} order by (k * 2) % 5""")
    check(s"select distinct upper(s) as x from ${t} order by (upper(s))")
  }

  // Grouping sets that don't match are two keys, each NULL in the other's rows
  test("still match grouping sets written in another way") {
    check(s"""select upper(s) as x, count(*) as n from ${t}
         |group by grouping sets ((upper(s)), ((upper("s")))) order by x, n""".stripMargin)
  }

  test("match a template with the call it stands for") {
    engineRows(
      SourceFile.fromString(
        "q.wv",
        """from [[1, 'b'], [2, 'a'], [3, 'b']] as t(k, s)
          |select distinct sql"upper(${s})" as x
          |order by upper(s) desc""".stripMargin
      )
    ) shouldBe Seq("B", "A")
  }

end EngineSourceKeyTest
