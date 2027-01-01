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
package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.*
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.*
import wvlet.lang.model.plan.SetOperation
import wvlet.uni.test.UniTest

import java.sql.DriverManager
import scala.util.Using

/** Flow over a set operation with a text branch beside a number sees a text column on DuckDB */
class SetOperationTypeTest extends UniTest:
  // The driver isn't registered by itself in sbt's JVM, where these tests run
  Class.forName("org.duckdb.DuckDBDriver")
  private val duckdb = DriverManager.getConnection("jdbc:duckdb:")

  override def afterAll: Unit = duckdb.close()

  private def rows(sql: String): List[String] =
    Using.resource(duckdb.createStatement()) { st =>
      Using.resource(st.executeQuery(sql)) { rs =>
        Iterator.continually(rs.next()).takeWhile(identity).map(_ => rs.getString(1)).toList
      }
    }

  private def fromWv(text: String, dbType: DBType = DBType.DuckDB): String =
    val unit     = CompilationUnit(SourceFile.fromString("q.wv", text))
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("target"), dbType = dbType)
    )
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

  test("should concatenate + over a column that a text branch makes text") {
    for (q, expected) <- List(
        "from [[1]] as t(x) concat { from [['2']] as t(x) } select x + 1 as y order by y" ->
          List("11", "21"),
        "from [['2']] as t(x) concat { from [[1]] as t(x) } select x + 1 as y order by y" ->
          List("11", "21"),
        "from [[true]] as t(x) concat { from [['a']] as t(x) } select x + '!' as y order by y" ->
          List("a!", "true!"),
        // NULL is an empty string in flow's +
        "from [[null]] as t(x) concat { from [['a']] as t(x) } select x + 'b' as y order by y" ->
          List("ab", "b"),
        // Numbers alone stay numbers
        "from [[1]] as t(x) concat { from [[2]] as t(x) } select x + 1 as y order by y" ->
          List("2", "3")
      )
    do
      val sql = fromWv(q)
      (sql, rows(sql)) shouldBe (sql, expected)
  }

  test("should take the number type that holds the values of all inputs") {
    for (q, expected) <- List(
        "from [[1]] as t(x) concat { from [[2.7]] as t(x) } select x.to_int as y order by y" ->
          List("1", "2"),
        "from [[2.7]] as t(x) concat { from [[1]] as t(x) } select x.to_int as y order by y" ->
          List("1", "2"),
        "from [[1, 2.7]] as t(a, b) unpivot v for k in (a, b) select v.to_int as y order by y" ->
          List("1", "2"),
        "from [[1]] as t(x) full join { from [[2.7]] as u(x) } on x select x.to_int as y order by y" ->
          List("1", "2"),
        "from [[1]] as t(x) right join { from [[2.7]] as u(x) } on x select x.to_int as y" ->
          List("2")
      )
    do
      val sql = fromWv(q)
      (sql, rows(sql)) shouldBe (sql, expected)
  }

  test("should unpivot the columns of the names in any case") {
    val t   = "from [[1, 10, 20]] as t(id, Jan, Feb)"
    val sql = fromWv(
      s"${t} unpivot v for m in (jan, FEB) exclude id select v.to_double as v order by v"
    )
    (sql, rows(sql)) shouldBe (sql, List("10.0", "20.0"))
    val all = fromWv(s"${t} unpivot v for m in (jan, feb) exclude id, m order by v")
    (all, rows(all)) shouldBe (all, List("10", "20"))
  }

  private def schema(types: DataType*): SchemaType = SchemaType(
    None,
    Name.typeName("t"),
    types.toList.zipWithIndex.map((t, i) => NamedType(Name.termName(s"c${i}"), t))
  )

  test("should type a VARCHAR(n) or CHAR(n) branch beside a number as text") {
    val merged = SetOperation.mergeTypes(
      schema(IntType, IntType),
      List(schema(VarcharType(None), CharType(None)))
    )
    merged.fields.map(_.dataType) shouldBe List(StringType, StringType)
    // Text branches alone keep the first branch's type
    SetOperation
      .mergeTypes(schema(VarcharType(None)), List(schema(StringType)))
      .fields
      .map(_.dataType) shouldBe List(VarcharType(None))
  }

  test("should widen the number types of branches") {
    def merged(types: DataType*): DataType =
      SetOperation
        .mergeTypes(schema(types.head), types.tail.map(schema(_)).toList)
        .fields
        .head
        .dataType
    merged(IntType, LongType) shouldBe LongType
    merged(DecimalType.of(2, 1), LongType) shouldBe DecimalType.of(20, 1)
    merged(NullType, IntType, DoubleType) shouldBe DoubleType
    merged(DateType, NullType) shouldBe DateType
  }

  test("should keep the first branch's type when a branch has columns not known yet") {
    val open = OpenProjectedType(Name.typeName("o"), schema(IntType).fields, schema(IntType))
    SetOperation.mergeTypes(open, List(schema(StringType))) shouldBeTheSameInstanceAs open
    val head = schema(IntType)
    SetOperation.mergeTypes(head, List(open)) shouldBeTheSameInstanceAs head
  }

  test("should cast a branch that isn't text to varchar for Trino only") {
    val q     = "from [[1, 'a']] as t(x, y) concat { from [['2', 'b']] as t(x, y) }"
    val trino = fromWv(q, DBType.Trino)
    trino shouldContain "cast(_c0 as varchar) as x"
    // The text branch and the column that is text on both sides stay as they are
    (trino.split("cast\\(").size - 1, trino) shouldBe (1, trino)
    fromWv(q).contains("cast(") shouldBe false
  }

end SetOperationTypeTest
