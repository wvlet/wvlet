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

/** A column of every generated table, with the values its rows take (None is NULL) */
case class EdgeColumn(name: String, t: T, use: Use, values: Vector[Option[String]])

case class EdgeRow(values: Vector[Option[String]])

/**
  * Tables of edge values. All have the same columns; `t1` and `t2` differ in their rows, `one` has
  * one row and `none` has none
  */
object EdgeTables:
  private def column(name: String, t: T, values: String*): EdgeColumn = EdgeColumn(
    name,
    t,
    Use.Any,
    values.toVector.map(Some(_))
  )

  val columns: List[EdgeColumn] = List(
    // The row number, which makes an order total
    EdgeColumn("id", T.Int32, Use.Any, Vector(Some("0"))),
    // Few distinct values, safe to add and multiply: keys of joins and groups
    column("k", T.Int32, "0", "1", "-1", "2", "3"),
    column("i", T.Int32, "2147483647", "-2147483648", "0", "1", "-1", "2147483646", "65536"),
    column(
      "l",
      T.Int64,
      "9223372036854775807",
      "-9223372036854775808",
      "0",
      "1",
      "9007199254740992",
      "9007199254740993",
      "-2147483649",
      "4294967296"
    ),
    // Dyadic fractions: sums of these are exact in any order
    column("f", T.Float64, "0.5", "-0.25", "0", "1", "2", "1024.125"),
    column(
      "d",
      T.Float64,
      "NaN",
      "Infinity",
      "-Infinity",
      "0",
      "1.7976931348623157E308",
      "-1.7976931348623157E308",
      "4.9E-324",
      "0.1",
      "9007199254740993"
    ),
    // The sign of zero: compared only by known differences
    column("z", T.Float64, "-0.0", "0.0").copy(use = Use.ReturnOnly),
    column("p", T.Dec9, "0.00", "1.00", "-1.00", "0.01", "99.99", "2.50"),
    column(
      "m",
      T.Dec18,
      "99999999999999.9999",
      "-99999999999999.9999",
      "0.0000",
      "0.0001",
      "-0.0001",
      "1.5000"
    ),
    column(
      "n",
      T.Dec38,
      "9999999999999999999999999999.9999999999",
      "-9999999999999999999999999999.9999999999",
      "0.0000000000",
      "0.0000000001",
      "922337203685477580.7000000000"
    ),
    column("s", T.Str, "", " ", "a", "A", "ab", "é", "日本", "😀", "it's", "100%", "a_b"),
    column(
      "t",
      T.Date,
      "1970-01-01",
      "1969-12-31",
      "0001-01-01",
      "9999-12-31",
      "2024-02-29",
      "1900-03-01"
    ),
    column(
      "u",
      T.Timestamp,
      "1970-01-01 00:00:00",
      "1969-12-31 23:59:59.999999",
      "0001-01-01 00:00:00",
      "9999-12-31 23:59:59.999999",
      "2024-02-29 12:00:00",
      "2038-01-19 03:14:08"
    ),
    column("b", T.Bool, "true", "false")
  )

  /**
    * Random values, which leave some out (EdgeValuesTest has all), and NULL in a fifth of the rows
    */
  private def rows(seed: Int, n: Int): Vector[EdgeRow] =
    val r = scala.util.Random(seed)
    Vector.tabulate(n) { i =>
      EdgeRow(
        columns
          .toVector
          .map { c =>
            if c.name != "id" && r.nextInt(5) == 0 then
              None
            else if c.name == "id" then
              Some(i.toString)
            else
              c.values((i + r.nextInt(3)) % c.values.size)
          }
      )
    }

  val tables: Map[String, Vector[EdgeRow]] = Map(
    "t1"   -> rows(11, 17),
    "t2"   -> rows(12, 9),
    "one"  -> rows(13, 1),
    "none" -> Vector.empty
  )

  /** Values of the type, for constants */
  def valuesOf(t: T): List[Option[String]] =
    t match
      case T.SumDec9 =>
        valuesOf(T.Dec9)
      case T.SumDec18 =>
        valuesOf(T.Dec18)
      case _ =>
        columns.filter(c => c.t == t && c.use == Use.Any).flatMap(_.values)

  def column(name: String): EdgeColumn = columns.find(_.name == name).get

end EdgeTables
