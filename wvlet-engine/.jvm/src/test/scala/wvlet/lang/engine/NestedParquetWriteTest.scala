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
import wvlet.lang.engine.catalog.IcebergWarehouse
import wvlet.lang.engine.catalog.JsonSource
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.vector.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.Connection
import java.sql.DriverManager
import scala.collection.immutable.ListMap
import scala.util.Random
import scala.util.Using
import scala.util.control.NonFatal

/**
  * The engine writes nested columns to Parquet files and Iceberg tables with their types: DuckDB
  * makes a file, the engine copies it, and DuckDB finds the same types and rows in all of them
  */
class NestedParquetWriteTest extends UniTest:
  Class.forName("org.duckdb.DuckDBDriver")
  private val dir              = Paths.get("target/engine-test/nested-parquet-write").toAbsolutePath
  private val conn: Connection = DriverManager.getConnection("jdbc:duckdb:")
  Files.createDirectories(dir)

  override def afterAll: Unit =
    conn.close()
    FileSystem.deleteRecursively(IOPath.parse(dir.toString))

  // Whether DuckDB reads Iceberg tables here, whose extension it downloads
  private lazy val readsIceberg =
    try
      Using.resource(conn.createStatement()) { st =>
        st.execute("install iceberg")
        st.execute("load iceberg")
        st.execute("set unsafe_enable_version_guessing = true")
      }
      true
    catch
      case NonFatal(e) =>
        warn(s"DuckDB's iceberg extension is not available: ${e.getMessage}")
        false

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

  /** The last step of a test with [[checkCopy]], which then left out the reads of Iceberg */
  private def ignoreWithoutIceberg(): Unit =
    if !readsIceberg then
      ignore("DuckDB's iceberg extension is not available")

  /** Checks the engine's copy of the rows of `select` */
  private def checkCopy(name: String, select: String): Unit =
    val file = dir.resolve(s"${name}.parquet").toString
    val copy = dir.resolve(s"${name}-copy.parquet").toString
    Using.resource(conn.createStatement())(_.execute(s"copy (${select}) to '${file}'"))
    val source = ParquetSource(file, file)
    val cols   = source.schema.fields.map(_.name)
    DataFileWriter.write(copy, source.schema, source.scan(ScanSpec(Some(cols))))
    checkSame(select, s"'${file}'", s"'${copy}'")
    // Two snapshots, so that the second write finds the table's field ids
    val w     = IcebergWarehouse(Files.createTempDirectory(dir, "iceberg").toString)
    val rows  = source.scan(ScanSpec(Some(cols))).toSeq
    val bare  = source.schema.mapFields(_.noQualifier)
    val table = w.pathOf("t")
    w.create("t", bare, Map.empty, replace = false)
    w.append("t", bare, rows)
    w.table("t").schema.types shouldBe bare.types
    val back = dir.resolve(s"${name}-iceberg.parquet").toString
    DataFileWriter.write(back, bare, w.table("t").scan(ScanSpec(Some(cols))))
    checkSame(select, s"'${file}'", s"'${back}'")
    if readsIceberg then
      checkSame(select, s"'${file}'", s"iceberg_scan('${table}')")
    checkLStore(select, file, bare, rows)

  // Two versions of an L-Store table, the second one read by the types the catalog keeps
  private def checkLStore(select: String, file: String, schema: Schema, rows: Seq[Batch]): Unit =
    val root = Files.createTempDirectory(dir, "lstore").toString
    val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    w.create("t", schema, Map.empty, replace = false)
    w.append("t", schema, rows)
    val reopened = new LogWarehouse(root, LogWarehouse.open(root))
    reopened.table("t").schema.types shouldBe schema.types
    val back = s"${root}/back.parquet"
    val cols = Some(schema.fields.map(_.name))
    DataFileWriter.write(back, schema, reopened.table("t").scan(ScanSpec(cols)))
    checkSame(select, s"'${file}'", s"'${back}'")
    if readsIceberg then
      val exported = reopened.exportIceberg("t").path
      checkSame(select, s"'${file}'", s"iceberg_scan('${exported}')")

  private def checkSame(select: String, expected: String, actual: String): Unit =
    def types(from: String) = query(
      s"select column_name, column_type from (describe select * from ${from})"
    )
    types(actual) shouldBe types(expected)
    def missing(a: String, b: String) = query(
      s"select * from ${a} except all select * from ${b} limit 3"
    )
    (select, missing(expected, actual), missing(actual, expected)) shouldBe (select, Nil, Nil)
    query(s"select count(*) from ${actual}") shouldBe query(s"select count(*) from ${expected}")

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
    ignoreWithoutIceberg()
  }

  test("copy more rows than a batch holds") {
    checkCopy(
      "many",
      """select i, range(i % 5) as l, {'a': i, 'l': [i::varchar, NULL]} as s,
        |  case when i % 7 > 0 then MAP {i: [i % 3 = 0]} end as m
        |from range(300000) t(i)""".stripMargin
    )
    ignoreWithoutIceberg()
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
    end for
    ignoreWithoutIceberg()
  }

  test("copy a JSON file with arrays as DuckDB does") {
    val json = dir.resolve("arrays.json")
    Files.writeString(
      json,
      """{"id": 1, "tags": ["a", "é"], "n": [1, null], "d": [1, 2.5], "o": [{"x": 1}, {"y": ["q"]}], "ll": [[1], [2, 3]], "s": {"a": 1, "l": [true]}}
        |{"id": 2, "tags": [], "n": null, "d": [], "o": [], "ll": [[], null], "s": {"a": 2.5, "l": []}}
        |{"id": 3, "tags": [null], "d": [3], "o": null, "s": null}
        |""".stripMargin
    )
    val expected = dir.resolve("arrays-duckdb.parquet")
    val actual   = dir.resolve("arrays.parquet")
    Using.resource(conn.createStatement())(_.execute(s"copy (from '${json}') to '${expected}'"))
    val source = JsonSource("arrays", json.toString)
    DataFileWriter.write(actual.toString, source.schema, source.scan(ScanSpec()))
    checkSame("arrays.json", s"'${expected}'", s"'${actual}'")
  }

  test("save the empty arrays and nulls of a JSON file as text without values") {
    val json   = dir.resolve("empty-arrays.json").toString
    val actual = dir.resolve("empty-arrays.parquet").toString
    Files.writeString(Paths.get(json), """{"e": [], "n": [null], "s": {"a": null}}""")
    val source = JsonSource("empty", json)
    DataFileWriter.write(actual, source.schema, source.scan(ScanSpec()))
    query(s"select typeof(e), typeof(n), typeof(s), e, n, s from '${actual}'") shouldBe
      Seq(Seq("VARCHAR[]", "VARCHAR[]", "STRUCT(a VARCHAR)", "[]", "[NULL]", "{'a': NULL}"))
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

  test("keep the ids of struct fields when a table's columns change") {
    val point                 = PType.StructT(List("x" -> PType.Int32, "y" -> PType.Str))
    val schema                = Schema(Vector(Field("id", PType.Int64), Field("p", point)))
    def row(id: Long, p: Any) = Batch(
      Array(Vec.fromValues(PType.Int64, Seq(id)), Vec.fromValues(point, Seq(p))),
      1
    )
    val w = IcebergWarehouse(Files.createTempDirectory(dir, "iceberg").toString)
    w.create("t", schema, Map.empty, replace = false)
    w.append("t", schema, Seq(row(1, ListMap("x" -> 1, "y" -> "a"))))
    w.alter("t", Seq(TableAlteration.RenameColumn("p", "q")), () => Nil, rewriteFiles = false)
    val list = PType.ListT(point)
    w.alter("t", Seq(TableAlteration.AddColumn(Field("l", list))), () => Nil, rewriteFiles = false)
    val now = w.table("t").schema.mapFields(_.noQualifier)
    now shouldBe Schema(Vector(Field("id", PType.Int64), Field("q", point), Field("l", list)))
    w.append(
      "t",
      now,
      Seq(
        Batch(
          row(2, null).columns :+ Vec.fromValues(list, Seq(Seq(ListMap("x" -> 3, "y" -> null)))),
          1
        )
      )
    )
    w.table("t")
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.row(_).toSeq))
      .toSeq
      .sortBy(_.head.toString) shouldBe
      Seq(
        Seq(1L, ListMap("x" -> 1, "y" -> "a"), null),
        Seq(2L, null, Seq(ListMap("x" -> 3, "y" -> null)))
      )
  }

  test("keep nested values of an L-Store table over column changes, deletes and partition sets") {
    val point         = PType.StructT(List("x" -> PType.Int32, "Y z" -> PType.ListT(PType.Str)))
    val schema        = Schema(Vector(Field("id", PType.Int64), Field("p", point)))
    val list          = PType.ListT(point)
    def value(i: Int) = ListMap("x" -> i, "Y z" -> Seq(s"s${i}", null))
    def batch(s: Schema, rows: Seq[Any]*) = Seq(
      Batch(
        s.fields.indices.map(i => Vec.fromValues(s(i).ptype, rows.map(_(i)))).toArray,
        rows.size
      )
    )
    val root = Files.createTempDirectory(dir, "lstore").toString
    // Every write lists its files in a partition set
    val w = new LogWarehouse(root, LogWarehouse.openOrCreate(root), maxInlineFileBytes = 1)
    def rows(): Seq[Seq[Any]] =
      val now = new LogWarehouse(root, LogWarehouse.open(root))
      now.checkNow().issues shouldBe Nil
      now
        .table("t")
        .scan(ScanSpec())
        .flatMap(b => (0 until b.size).map(b.row(_).toSeq))
        .toSeq
        .sortBy(_.head.toString)
    w.create("t", schema, Map.empty, replace = false)
    w.append("t", schema, batch(schema, Seq(1L, value(1)), Seq(2L, null)))
    w.alter("t", Seq(TableAlteration.RenameColumn("p", "q")), () => Nil, rewriteFiles = false)
    w.alter("t", Seq(TableAlteration.AddColumn(Field("l", list))), () => Nil, rewriteFiles = false)
    val now = w.table("t").schema.mapFields(_.noQualifier)
    now shouldBe Schema(Vector(Field("id", PType.Int64), Field("q", point), Field("l", list)))
    w.append("t", now, batch(now, Seq(3L, value(3), Seq(value(4), null))))
    rows() shouldBe
      Seq(Seq(1L, value(1), null), Seq(2L, null, null), Seq(3L, value(3), Seq(value(4), null)))
    val key = Schema(Vector(Field("id", PType.Int64)))
    w.upsertByKey("t", now, Seq("id"), batch(key, Seq(1L)), batch(now, Seq(1L, null, Nil)))
    w.catalog.compact(stateHash = true)
    rows() shouldBe
      Seq(Seq(1L, null, Nil), Seq(2L, null, null), Seq(3L, value(3), Seq(value(4), null)))
    w.alter("t", Seq(TableAlteration.DropColumn("q")), () => Nil, rewriteFiles = false)
    rows() shouldBe Seq(Seq(1L, Nil), Seq(2L, null), Seq(3L, Seq(value(4), null)))
  }

  test("reject a file whose field ids don't cover its nested fields") {
    val schema  = Schema(Vector(Field("c", PType.ListT(PType.Int32)), Field("d", PType.Int32)))
    val pschema = DataFileWriter.parquetSchemaOf(schema)
    DataFileWriter.fieldIdsOf(DataFileWriter.withFieldIds(pschema, Seq(4, 6, 5))) shouldBe
      Seq(4, 6, 5)
    intercept[IllegalArgumentException](DataFileWriter.withFieldIds(pschema, Seq(4, 5)))
    intercept[IllegalArgumentException](DataFileWriter.withFieldIds(pschema, Seq(4, 5, 6, 7)))
  }

end NestedParquetWriteTest
