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

import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.duckdb.DuckDBConnector
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.JsonRows
import wvlet.lang.engine.catalog.KeyFilter
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.Blob
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.api.Span
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.TableScan
import wvlet.lang.model.plan.Limit
import wvlet.lang.model.plan.Project
import wvlet.lang.model.expr.BackQuotedIdentifier
import wvlet.lang.model.expr.LongLiteral
import wvlet.lang.model.expr.SingleColumn
import wvlet.lang.model.expr.UnquotedIdentifier
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.runner.federation.FederationPart
import wvlet.uni.test.UniTest

import scala.util.control.NonFatal

/**
  * Reading a connector's table as an engine table through [[RemoteFragmentSource]]. DuckDB stands
  * in for a JDBC connector (e.g. Snowflake)
  */
class RemoteFragmentSourceTest extends UniTest:
  given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val db = DuckDBConnector(WorkEnv())

  override def afterAll: Unit = db.close()

  private val exact = "123456789012345678.0123456789"

  db.execute(s"""create table amounts as select * from (values
       |  (1, 'a', ${exact}::decimal(38, 10)),
       |  (2, null, null)
       |) as t(id, name, amount)""".stripMargin)

  private val fields = Seq(
    NamedType(Name.termName("id"), DataType.IntType),
    NamedType(Name.termName("name"), DataType.StringType),
    NamedType(
      Name.termName("amount"),
      DataType.DecimalType(DataType.IntConstant(38), DataType.IntConstant(10))
    )
  )

  private def amounts = RemoteFragmentSource.ofTable(db, "amounts_t", List("amounts"), fields)

  private def amountText(v: Any): String = BigDecimal(v.toString).bigDecimal.toPlainString

  test("should keep a decimal(38,10) column exact") {
    val source = amounts
    source.schema.types shouldBe IndexedSeq(PType.Int32, PType.Str, PType.Decimal(38, 10))
    val b = source.scan(ScanSpec()).toSeq.head
    b.size shouldBe 2
    amountText(b.column(2).get(0)) shouldBe exact
    b.column(2).isNull(1) shouldBe true
  }

  test("should keep a decimal(38,10) column typed without a compile-time schema") {
    val source = RemoteFragmentSource.ofTable(db, "amounts_t", List("amounts"), Nil)
    source.schema.names shouldBe IndexedSeq("id", "name", "amount")
    source.schema.types(2) shouldBe PType.Decimal(38, 10)
    amountText(source.scan(ScanSpec()).toSeq.head.column(2).get(0)) shouldBe exact

    // JSON-lines staging carries decimals as JSON strings, so it reads the column as text
    val viaJson =
      SourceTableStaging.streamTableAsJsonRows(db, List("amounts")) { rows =>
        JsonRows.toMemTable("amounts_json", rows, None)
      }
    viaJson.schema.types(viaJson.schema.names.indexOf("amount")) shouldBe PType.Str
  }

  test("should read only the requested columns, in the requested order") {
    val b = amounts.scan(ScanSpec(columns = Some(Seq("amount", "id")))).toSeq.head
    b.columns.length shouldBe 2
    amountText(b.column(0).get(0)) shouldBe exact
    b.column(1).get(1) shouldBe 2
  }

  test("should read the bytes of a blob column") {
    db.execute("create table blobs as select 'a\\x00c'::blob as b union all select null")
    val declared = Seq(NamedType(Name.termName("b"), DataType.parse("blob")))
    Seq(Nil, declared).foreach { fields =>
      val source = RemoteFragmentSource.ofTable(db, "blobs_t", List("blobs"), fields)
      source.schema.types shouldBe IndexedSeq(PType.BinaryT)
      val b      = source.scan(ScanSpec()).toSeq.head.column(0)
      val values = (0 until b.size).filterNot(b.isNull).map(b.get)
      values shouldBe Seq(Blob.wrap(Array('a'.toByte, 0.toByte, 'c'.toByte)))
    }
  }

  test("should count the rows of a scan of no columns") {
    amounts.scan(ScanSpec(columns = Some(Nil))).map(_.size).sum shouldBe 2
  }

  test("should run the query only when the scan is read") {
    val source = RemoteFragmentSource.ofTable(db, "missing_t", List("no_such_table"), fields)
    val it     = source.scan(ScanSpec())
    intercept[Exception](it.hasNext)
  }

  test("should close a scan stopped before its end") {
    db.execute(
      s"create table many as select i from range(${3 * ResultSetBatches.batchSize}) as t(i)"
    )
    val source = RemoteFragmentSource.ofTable(
      db,
      "many_t",
      List("many"),
      Seq(NamedType(Name.termName("i"), DataType.LongType))
    )
    val it = source.scan(ScanSpec())
    it.next().size shouldBe ResultSetBatches.batchSize
    source.close()
    // A closed scan fails or ends
    val more =
      try
        it.map(_.size).sum
      catch
        case NonFatal(_) =>
          0
    more shouldBe 0
  }

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  // Run a query on an engine holding `source` as a table
  private def runOn(source: RemoteFragmentSource, query: String): EngineResult =
    val engine = WvletEngine()
    engine.catalog.register(source)
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    r.reportAllErrors
    given Context                                = r.context
    def find(e: ExecutionPlan): Option[Relation] =
      e match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.iterator.flatMap(find).nextOption()
        case _ =>
          None
    engine.execute(find(unit.executionPlan).get)

  test("should sum a decimal(38,10) column exactly on the engine") {
    val rows = runOn(amounts, "from amounts_t | agg amount.sum as total").rows.toSeq
    amountText(rows.head(0)) shouldBe exact
  }

  // A part whose scans keep their query instead of running it
  private class RecordedPart(val fragment: String, val dialect: DBType, part: FederationPart)
      extends SqlFragmentSource(
        declared = Some(Schema(part.fields.map(f => Field(f.name.name, PType.Int64)).toIndexedSeq)),
        budget = None,
        estimate = () => RemoteEstimate.unknown,
        sendsKeys = true,
        storedNames = part.storedNames(dialect)
      ):
    val name                                      = "recorded"
    val site                                      = part.site
    val queries                                   = List.newBuilder[String]
    override protected def resultSchema(): Schema = schema
    override protected def open(query: String, schema: Schema): OpenedFragment =
      queries += query
      OpenedFragment(Iterator.empty, () => (), () => ())

  test("should ask Snowflake for the columns a part names by the names it stores") {
    def column(name: String) = NamedType(Name.termName(name), DataType.LongType)
    val orders               = TableScan(
      TableName(Some("db"), Some("public"), "orders"),
      SchemaType(None, Name.typeName("orders"), List("A", "lower").map(column)),
      Nil,
      Span.NoSpan,
      connectorName = Some("sf")
    )
    val a        = UnquotedIdentifier("A", Span.NoSpan)
    val selected = Project(
      orders,
      List(
        a,
        UnquotedIdentifier("b1", Span.NoSpan),
        UnquotedIdentifier("lower", Span.NoSpan),
        BackQuotedIdentifier("Date", DataType.LongType, Span.NoSpan),
        BackQuotedIdentifier("a.b", DataType.LongType, Span.NoSpan),
        UnquotedIdentifier("order", Span.NoSpan)
      ).map(SingleColumn(_, a, Span.NoSpan)),
      Span.NoSpan
    )
    def queryOf(body: Relation, dialect: DBType, key: String): String =
      val part   = FederationPart("sf", body, body.relationType.fields)
      val source = RecordedPart(
        GenSQL.generateFragmentSQL(body, dialect)(using Context.NoContext),
        dialect,
        part
      )
      source.scan(ScanSpec(keyFilters = Seq(KeyFilter(key, 1, 9, None)))).hasNext shouldBe false
      source.queries.result().head.replaceAll("\\s+", " ")

    val sql = queryOf(
      Limit(selected, LongLiteral(5, "5", Span.NoSpan), Span.NoSpan),
      DBType.Snowflake,
      "b1"
    )
    sql shouldContain """A as b1, A as lower, A as "Date", A as "a.b", A as "order" from"""
    sql shouldContain """select "A", "B1", "LOWER", "Date", "a.b", "order" from ("""
    sql shouldContain """where "B1" between 1 and 9"""
    // The columns of a table keep the names of the catalog
    queryOf(orders, DBType.Snowflake, "lower") shouldContain """select "A", "lower" from ("""
    // Names match in any case there
    queryOf(selected, DBType.DuckDB, "b1") shouldContain
      """select "A", "b1", "lower", "Date", "a.b", "order" from ("""
  }

  test("should end a query whose limit stops the scan early") {
    val source = amounts
    runOn(source, "from amounts_t | limit 1 | select id").rows.size shouldBe 1
    source.close()
  }

end RemoteFragmentSourceTest
