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
package wvlet.lang.engine

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.Connection
import java.sql.DriverManager
import scala.util.Random
import scala.util.Using

/**
  * The engine writes nested columns to Parquet files with their types: DuckDB makes a file, the
  * engine copies it, and DuckDB finds the same types and rows in both
  */
class NestedParquetWriteTest extends UniTest:
  Class.forName("org.duckdb.DuckDBDriver")
  private val dir              = Paths.get("target/engine-test/nested-parquet-write").toAbsolutePath
  private val conn: Connection = DriverManager.getConnection("jdbc:duckdb:")
  Files.createDirectories(dir)

  override def afterAll: Unit = conn.close()

  private def query(sql: String): Seq[Seq[String]] =
    Using.resource(conn.createStatement()) { st =>
      Using.resource(st.executeQuery(sql)) { rs =>
        val n = rs.getMetaData.getColumnCount
        Iterator
          .continually(rs)
          .takeWhile(_.next())
          .map(r => (1 to n).map(r.getString))
          .toIndexedSeq
      }
    }

  /** Checks the engine's copy of the rows of `select` */
  private def checkCopy(name: String, select: String): Unit =
    val file = dir.resolve(s"${name}.parquet").toString
    val copy = dir.resolve(s"${name}-copy.parquet").toString
    Using.resource(conn.createStatement())(_.execute(s"copy (${select}) to '${file}'"))
    val source = ParquetSource(file, file)
    val cols   = source.schema.fields.map(_.name)
    DataFileWriter.write(copy, source.schema, source.scan(ScanSpec(Some(cols))))
    def types(path: String) = query(
      s"select column_name, column_type from (describe select * from '${path}')"
    )
    types(copy) shouldBe types(file)
    def missing(a: String, b: String) = query(
      s"select * from '${a}' except all select * from '${b}' limit 3"
    )
    (select, missing(file, copy), missing(copy, file)) shouldBe (select, Nil, Nil)
    query(s"select count(*) from '${copy}'") shouldBe query(s"select count(*) from '${file}'")

  test("copy lists, structs and maps with NULL and empty values at each level") {
    checkCopy(
      "levels",
      """select 1 as id, [1, 2, NULL]::int[] as l, {'a': 1, 'b': 'x'} as s, MAP {'k': 1.5::double} as m,
        |  [[1], [], NULL]::int[][] as ll, [{'d': [date '2024-01-01'], 'c': 1.25::decimal(30, 2)}, NULL] as ls,
        |  {'l': [{'x': NULL::int}], 'm': MAP {1: ['a', NULL]}} as deep
        |union all select 2, NULL, NULL, NULL, NULL, NULL, NULL
        |union all select 3, [], {'a': NULL, 'b': NULL}, MAP {}, [], [], {'l': NULL, 'm': NULL}
        |union all select 4, [NULL], {'a': 2, 'b': ''}, MAP {'z': NULL, 'a': 2}, [[NULL]], [{'d': [], 'c': NULL}], NULL"""
        .stripMargin
    )
  }

  test("copy more rows than a batch holds") {
    checkCopy(
      "many",
      """select i, range(i % 5) as l, {'a': i, 'l': [i::varchar, NULL]} as s,
        |  case when i % 7 > 0 then MAP {i: [i % 3 = 0]} end as m
        |from range(300000) t(i)""".stripMargin
    )
  }

  test("copy random nested values") {
    for seed <- 1 to 20 do
      val rnd = Random(seed)
      // A DuckDB type with a way to make literals of it
      def scalar(): (String, () => String) =
        rnd.nextInt(12) match
          case 0 =>
            ("INTEGER", () => s"${rnd.nextInt()}")
          case 1 =>
            ("BIGINT", () => s"${rnd.nextLong() / 2}")
          case 2 =>
            ("VARCHAR", () => s"'${rnd.shuffle(List("a", "é", " ", "日", "''")).mkString}'")
          case 3 =>
            ("DATE", () => s"date '2000-01-01' + ${rnd.nextInt(9000)}")
          case 4 =>
            ("TIMESTAMP", () => s"make_timestamp(${rnd.nextLong(4000000000000000L)})")
          case 5 =>
            ("DECIMAL(9,2)", () => s"${rnd.nextInt(100000) - 50000}.${10 + rnd.nextInt(90)}")
          case 6 =>
            ("DECIMAL(38,5)", () => s"${rnd.nextLong()}.12345")
          case 7 =>
            ("DOUBLE", () => s"${rnd.nextInt(1000)}.5")
          case 8 =>
            ("TIME", () => s"time '${10 + rnd.nextInt(10)}:01:02.${rnd.nextInt(1000)}'")
          case 9 =>
            ("BLOB", () => s"unhex('0${rnd.nextInt(10)}ff')")
          case 10 =>
            ("TIMESTAMP WITH TIME ZONE", () => s"to_timestamp(${rnd.nextInt()})")
          case _ =>
            ("BOOLEAN", () => s"${rnd.nextBoolean()}")
      def orNull(v: () => String): String =
        if rnd.nextInt(5) == 0 then
          "NULL"
        else
          v()
      def nested(depth: Int): (String, () => String) =
        rnd.nextInt(
          if depth == 0 then
            1
          else
            4
        ) match
          case 1 =>
            val (t, v) = nested(depth - 1)
            (s"${t}[]", () => List.fill(rnd.nextInt(4))(orNull(v)).mkString("[", ", ", "]"))
          case 2 =>
            val fields = List.tabulate(1 + rnd.nextInt(3))(i => (s"f${i}", nested(depth - 1)))
            (
              fields.map((n, f) => s"${n} ${f._1}").mkString("STRUCT(", ", ", ")"),
              () => fields.map((n, f) => s"'${n}': ${orNull(f._2)}").mkString("{", ", ", "}")
            )
          case 3 =>
            val (t, v) = nested(depth - 1)
            (
              s"MAP(INTEGER, ${t})",
              () =>
                List
                  .tabulate(rnd.nextInt(4))(i => s"${i}: ${orNull(v)}")
                  .mkString("MAP {", ", ", "}")
            )
          case _ =>
            scalar()
      val columns = List.fill(3)(nested(3))
      val rows    =
        List.fill(20)(
          columns
            .zipWithIndex
            .map { case ((t, v), i) =>
              s"(${orNull(v)})::${t} as c${i}"
            }
            .mkString("select ", ", ", "")
        )
      checkCopy(s"random-${seed}", rows.mkString(" union all "))
  }

  test("name the column that a Parquet file can't hold") {
    def write(t: PType) =
      intercept[WvletLangException](
        DataFileWriter.write(
          dir.resolve("unsupported.parquet").toString,
          Schema(Vector(Field("c", t))),
          Nil
        )
      ).getMessage
    write(PType.ListT(PType.AnyT)) shouldContain "Column c of type any[] can't be written"
    write(PType.StructT(Nil)) shouldContain "Column c of type struct() can't be written"
    write(PType.MapT(PType.ListT(PType.Int32), PType.Int32)) shouldContain "can't be written"
  }

  test("table formats still reject nested columns") {
    val schema = Schema(Vector(Field("c", PType.ListT(PType.Int32))))
    intercept[WvletLangException](DataFileWriter.parquetBytes(schema, Nil)).getMessage shouldContain
      "Column c of type int[] can't be written"
  }

end NestedParquetWriteTest
