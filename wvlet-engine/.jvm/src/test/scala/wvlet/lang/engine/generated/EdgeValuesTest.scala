/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.generated

import wvlet.uni.test.UniTest

/**
  * Every value of [[EdgeTables]], and NULL, in the steps that read a value by its type. The rows of
  * the generated queries are drawn at random, and leave some of the values out
  */
class EdgeValuesTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private val rows: Vector[EdgeRow] =
    val columns = EdgeTables.columns.toVector.map(c => c.values :+ None)
    Vector.tabulate(columns.map(_.size).max)(i =>
      EdgeRow(
        EdgeTables
          .columns
          .toVector
          .zip(columns)
          .map { (c, values) =>
            if c.name == "id" then
              Some(i.toString)
            else
              values(i % values.size)
          }
      )
    )

  private val source                     = Source.Table("t1", "a")
  private def col(c: EdgeColumn): E      = E.Col("a", c.name, c.t, c.use)
  private val id: (String, E)            = "id" -> col(EdgeTables.column("id"))
  private val compared: List[EdgeColumn] = EdgeTables
    .columns
    .filter(c => c.name != "id" && c.use == Use.Any)

  private def select(items: (String, E)*): Query = Query(
    source,
    None,
    Body.Select(items.toList, distinct = false)
  )

  /** The same rows as DuckDB on every route and storage */
  private def check(queries: Seq[Query]): Unit =
    runner.withTables(Map("t1" -> rows)) {
      val differences =
        for
          q       <- queries
          route   <- Route.values.toSeq
          storage <- Storage.values.toSeq
          outcome = runner.compare(q, route, storage)
          if outcome != Outcome.Compared
        yield s"${route.label}/${storage.label}: ${OracleSql.print(q)}: ${outcome}"
      differences shouldBe Nil
    }

  test("return each value") {
    check(EdgeTables.columns.filter(_.name != "id").map(c => select(id, "x" -> col(c))))
  }

  test("sort each value") {
    check(
      for
        c    <- compared
        desc <- Seq(false, true)
      yield select("x" -> col(c), id).copy(order =
        List(SortKey("x", desc, nullsFirst = desc), SortKey("id", desc = false, nullsFirst = false))
      )
    )
  }

  test("group by each value, and find the smallest and the largest") {
    val count = "n" -> Agg("count", None, distinct = false, T.Int64)
    check(
      compared.map(c =>
        Query(source, None, Body.Aggregate(List("x" -> col(c)), List(count), having = None))
      ) ++
        compared
          .filter(_.t != T.Bool)
          .map(c =>
            val aggs = List("min", "max").map(f => f -> Agg(f, Some(col(c)), distinct = false, c.t))
            Query(source, None, Body.Aggregate(Nil, aggs, having = None))
          )
    )
  }

  test("keep the rows that compare with each value") {
    check(
      for
        c  <- compared
        v  <- c.values.toList
        op <- Seq("=", "<=", ">=")
      yield select(id).copy(where = Some(E.Cmp(op, col(c), E.Const(Lit(v, c.t)))))
    )
  }

end EdgeValuesTest
