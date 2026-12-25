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
package wvlet.lang.runner.connector

import wvlet.lang.compiler.Name
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.duckdb.DuckDBConnector
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.Batch
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.uni.test.UniTest

/**
  * DuckDB parts read through a temporary Parquet file give the same values as text rows, and fall
  * back to text rows for columns whose Parquet values would differ
  */
class ParquetPartTransportTest extends UniTest:
  given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val db = DuckDBConnector(WorkEnv())

  override def afterAll: Unit = db.close()

  // Column name -> DuckDB type, each with a value, an edge value, and a null
  private val columns = Seq(
    "i8"   -> "tinyint",
    "i16"  -> "smallint",
    "i32"  -> "integer",
    "i64"  -> "bigint",
    "f32"  -> "real",
    "f64"  -> "double",
    "d4"   -> "decimal(4, 1)",
    "d18"  -> "decimal(18, 3)",
    "d38"  -> "decimal(38, 10)",
    "b"    -> "boolean",
    "dt"   -> "date",
    "ts"   -> "timestamp",
    "tstz" -> "timestamptz",
    "s"    -> "varchar",
    "u"    -> "uuid",
    "j"    -> "json",
    "h"    -> "hugeint"
  )

  db.execute("set timezone = 'UTC'")
  db.execute(s"""create table typed as select * from (values
      |  (1::tinyint, 2::smallint, 3::integer, 4::bigint, 1.1::real, 2.2::double,
      |   123.4::decimal(4, 1), 123456789012345.678::decimal(18, 3),
      |   1234567890123456789012345678.0123456789::decimal(38, 10), true, date '2026-01-02',
      |   timestamp '2026-01-02 03:04:05.678901', timestamptz '2026-01-02 03:04:05+09:00', '東京',
      |   uuid '0c2f9a8e-6c4b-4c55-9a0e-5d2a8f3b1c7d', '{"a": [1, 2]}'::json, 12345::hugeint),
      |  ((-128)::tinyint, (-32768)::smallint, (-2147483648)::integer, (-9223372036854775808)::bigint,
      |   (-0.5)::real, 1e300::double, (-999.9)::decimal(4, 1), (-0.001)::decimal(18, 3),
      |   (-0.0000000001)::decimal(38, 10), false, date '1970-01-01', timestamp '1969-12-31 23:59:59.999999',
      |   timestamptz '1970-01-01 00:00:00+00:00', 'it''s', uuid '00000000-0000-0000-0000-000000000000',
      |   '[]'::json, (-1)::hugeint),
      |  (null, null, null, null, null, null, null, null, null, null, null, null, null, null, null,
      |   null, null)
      |) as t(${columns.map(_._1).mkString(", ")})""".stripMargin)

  private def fields(names: Seq[String]): Seq[NamedType] = names.map { n =>
    NamedType(Name.termName(n), DataType.parse(columns.toMap.apply(n)))
  }

  private def source(names: Seq[String], parquet: Boolean): JdbcFragmentSource =
    RemoteFragmentSource
      .ofSQL(db, "typed_t", "select * from typed", fields(names), None, parquet = parquet)
      .asInstanceOf[JdbcFragmentSource]

  private def rows(batches: Seq[Batch]): Seq[Seq[Option[Any]]] = batches.flatMap { b =>
    (0 until b.size).map { i =>
      (0 until b.numColumns).map { c =>
        val v = b.column(c)
        Option.when(!v.isNull(i))(v.get(i))
      }
    }
  }

  private def scan(s: JdbcFragmentSource, names: Seq[String]): Seq[Seq[Option[Any]]] =
    try rows(s.scan(ScanSpec(columns = Some(names))).toSeq)
    finally s.close()

  private val exactColumns = Seq(
    "i8",
    "i16",
    "i32",
    "i64",
    "f64",
    "d4",
    "d18",
    "d38",
    "b",
    "dt",
    "ts",
    "s"
  )

  test("should read the same values through Parquet as through text rows") {
    val expected = scan(source(exactColumns, parquet = false), exactColumns)
    val s        = source(exactColumns, parquet = true)
    val actual   = scan(s, exactColumns)
    s.readsParquet shouldBe true
    actual.size shouldBe 3
    actual.map(_.map(_.map(_.toString))) shouldBe expected.map(_.map(_.map(_.toString)))
  }

  test("should read each column as text rows gives it, falling back where Parquet differs") {
    columns
      .map(_._1)
      .foreach { c =>
        val expected = scan(source(Seq(c), parquet = false), Seq(c))
        val actual   = scan(source(Seq(c), parquet = true), Seq(c))
        debug(s"${c}: ${actual}")
        actual.map(_.map(_.map(_.toString))) shouldBe expected.map(_.map(_.map(_.toString)))
      }
  }

  test("should fall back to text rows for a real column declared as double") {
    val declared               = Seq(NamedType(Name.termName("f32"), DataType.DoubleType))
    def read(parquet: Boolean) = RemoteFragmentSource
      .ofSQL(db, "real_t", "select f32 from typed", declared, None, parquet = parquet)
      .asInstanceOf[JdbcFragmentSource]
    val s      = read(parquet = true)
    val actual = scan(s, Seq("f32"))
    s.readsParquet shouldBe false
    actual.map(_.map(_.map(_.toString))) shouldBe
      scan(read(parquet = false), Seq("f32")).map(_.map(_.map(_.toString)))
  }

  test("should count rows of a scan with no columns") {
    val s = source(exactColumns, parquet = true)
    try s.scan(ScanSpec(columns = Some(Nil))).map(_.size).sum shouldBe 3
    finally s.close()
  }

end ParquetPartTransportTest
