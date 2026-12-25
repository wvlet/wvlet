package wvlet.lang.cli

import wvlet.uni.test.UniTest

import java.io.ByteArrayOutputStream

/** What `wvlet run` prints for a query that ends in a `group by` */
class GroupByDisplayTest extends UniTest:
  private val defs =
    """val t(k, s, n) = [['a', 'x', 1], ['a', 'x', 2], ['b', 'y', 3]]
      |val u(k, w) = [['a', 10], ['b', 20]]
      |""".stripMargin

  private def run(target: String, query: String, options: String*): String =
    val out = ByteArrayOutputStream()
    Console.withOut(out) {
      WvletMain.main(Array("run", "-t", target) ++ options ++ Array(s"${defs}${query}"))
    }
    out.toString

  for target <- List("duckdb", "wvlet") do
    test(s"show any value of each column of a group on ${target}") {
      val shown = run(target, "from t\ngroup by k\norder by k")
      shown shouldContain "arbitrary(s)"
      shown shouldNotContain " _ "
    }

    test(s"tell apart the columns of a join that share a name on ${target}") {
      val shown = run(target, "from t as a\njoin u as b on a.k = b.k\ngroup by a.k")
      shown shouldContain "arbitrary(a.k)"
      shown shouldContain "arbitrary(b.k)"
      shown shouldContain "arbitrary(w)"
    }

    test(s"return the rows of each group to a test and to a file format on ${target}") {
      run(target, "from t\ngroup by k\ntest _.columns = ['k', '_']") shouldContain " _ "
      run(target, "from t\ngroup by k", "--format", "csv") shouldContain "k,_"
    }

    test(s"show the type of the rows of each group on ${target}") {
      run(target, "from t\ngroup by k\nselect k, _ as items, n as ns") shouldContain "array(record("
    }

    test(s"show each of two keys that share a name on ${target}") {
      val shown = run(
        target,
        "from t as a\nleft join { from u | where w = 10 } as b on a.k = b.k\ngroup by a.k, b.k"
      )
      val rows = shown.linesIterator.map(_.replace(" ", "")).filter(_.startsWith("│")).toList
      rows.exists(_.startsWith("│a│a│")) shouldBe true
      rows.exists(_.startsWith("│b││")) shouldBe true
    }

  end for

end GroupByDisplayTest
