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
package wvlet.lang.compiler

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableColumn
import wvlet.lang.catalog.Catalog.TableDef
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.parser.DataTypeParser
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.model.plan.PackageDef
import wvlet.uni.test.TestControl

import scala.util.Try

/** Compiles a text as `wvlet compile` does, and tells a crash of the compiler from an error */
object CompiledText extends TestControl:
  val dialects: List[DBType] = List(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive)

  /** An input that takes longer hangs. Scala Native is about 10 times slower in CI */
  val slowInputMillis: Long =
    if isScalaNative then
      20000
    else
      2000

  /**
    * Whether the text only needs more stack than this platform has. The JVM's tests show which
    * lengths must work there; Node.js and Scala Native may end earlier in the same error
    */
  def needsMoreStack(e: Throwable): Boolean =
    !isScalaJVM && Option(e.getMessage).exists(_.contains("Max expression depth limit"))

  /** How far a text got */
  enum Reached:
    case Nothing,
      Typer,
      Sql

  private val tables: List[(String, String)] = List(
    "customer" ->
      "c_custkey bigint, c_name varchar, c_address varchar, c_nationkey bigint, c_phone varchar, c_acctbal decimal(15,2), c_mktsegment varchar, c_comment varchar",
    "orders" ->
      "o_orderkey bigint, o_custkey bigint, o_orderstatus varchar, o_totalprice decimal(15,2), o_orderdate date, o_orderpriority varchar, o_clerk varchar, o_shippriority int, o_comment varchar",
    "lineitem" ->
      "l_orderkey bigint, l_partkey bigint, l_suppkey bigint, l_linenumber int, l_quantity decimal(15,2), l_extendedprice decimal(15,2), l_discount decimal(15,2), l_tax decimal(15,2), l_returnflag varchar, l_linestatus varchar, l_shipdate date, l_commitdate date, l_receiptdate date, l_shipinstruct varchar, l_shipmode varchar, l_comment varchar",
    "nation" -> "n_nationkey bigint, n_name varchar, n_regionkey bigint, n_comment varchar",
    "region" -> "r_regionkey bigint, r_name varchar, r_comment varchar",
    "part"   ->
      "p_partkey bigint, p_name varchar, p_mfgr varchar, p_brand varchar, p_type varchar, p_size int, p_container varchar, p_retailprice decimal(15,2), p_comment varchar",
    "t" ->
      "id bigint, a int, b varchar, c double, x int, y int, name varchar, time timestamp, ts timestamp(3) with time zone, d date, tags array(varchar), m map(varchar,int), s row(a int, b varchar), j json, ok boolean, v decimal(10,2)",
    "u"     -> "id bigint, a int, b varchar, k varchar, x double",
    "users" -> "id bigint, name varchar, age int, email varchar, created_at timestamp",
    "A"     -> "id int, x int, name varchar",
    "b"     -> "id int, y int, tags array(int)"
  )

  private def catalogOf(dbType: DBType): Catalog =
    val catalog = InMemoryCatalog("memory", Nil, dbType)
    catalog.createSchema(Catalog.TableSchema(None, "main"), Catalog.CreateMode.FAIL_IF_EXISTS)
    tables.foreach { (name, columns) =>
      val cols = DataTypeParser
        .parse(s"row(${columns})")
        .typeParams
        .map { p =>
          val c = p.asInstanceOf[wvlet.lang.model.DataType.NamedType]
          TableColumn(c.name.name, c.dataType)
        }
      catalog.createTable(
        TableDef(TableName(None, Some("main"), name), cols),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
    }
    catalog

  def unitOf(text: String, isSql: Boolean): CompilationUnit =
    if isSql then
      CompilationUnit.fromSqlString(text)
    else
      CompilationUnit.fromWvletString(text)

  def parses(text: String, isSql: Boolean): Boolean =
    Try(ParserPhase.parseOnly(unitOf(text, isSql))).isSuccess

  /** A compiler that knows the tables of the tests */
  def compilerOf(dbType: DBType): Compiler =
    val compiler = Compiler(
      CompilerOptions(
        workEnv = WorkEnv("."),
        sourceFolders = Nil,
        catalog = Some("memory"),
        schema = Some("main"),
        dbType = dbType,
        logDiagnostics = false
      )
    )
    compiler.setDefaultCatalog(catalogOf(dbType))
    compiler

  /** Throws the error that ends the compilation */
  def compile(text: String, isSql: Boolean, dbType: DBType, onReached: Reached => Unit): Unit =
    val compiler = compilerOf(dbType)
    val unit     = unitOf(text, isSql)
    val result   = compiler.compileSingleUnit(unit)
    result.failureReport.values.foreach(e => throw e)
    onReached(Reached.Typer)
    val ctx = result
      .context
      .withCompilationUnit(unit)
      .withDebugRun(false)
      .newContext(Symbol.NoSymbol)
    var firstError: Option[Throwable] = None
    def isOver: Boolean               = firstError.exists {
      case w: WvletLangException =>
        w.statusCode.name.endsWith("LIMIT_EXCEEDED")
      case _ =>
        false
    }
    // Every statement is tried, unless one is too large: each would take as long
    def generate(body: => String): Unit =
      if !isOver then
        try
          if body.nonEmpty then
            onReached(Reached.Sql)
        catch
          case e: Throwable =>
            if firstError.forall(!isCrash(_)) then
              firstError = Some(e)
    generate(GenSQL.generateSQL(unit)(using ctx))
    // Definitions make no SQL of their own
    unit.resolvedPlan match
      case p: PackageDef =>
        p.statements
          .foreach {
            case m: ModelDef if m.params.isEmpty =>
              generate(GenSQL.generateSQLFromRelation(m.child)(using ctx).sql)
            case f: FlowDef =>
              f.stages
                .foreach(
                  _.body.foreach(q => generate(GenSQL.generateSQLFromRelation(q)(using ctx).sql))
                )
            case _ =>
          }
      case _ =>
    firstError.foreach(e => throw e)

  end compile

  private def causes(e: Throwable): List[Throwable] =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(20).toList

  /**
    * Whether an error is a mistake of the compiler. `isUserError` is true for some of these codes.
    * Most texts of the tests nest a few levels, so one that is too deep means an endless recursion
    */
  def isCrash(e: Throwable, isDeepText: Boolean = false): Boolean = causes(e).exists {
    case w: WvletLangException =>
      w.statusCode match
        case code if code.isBug =>
          true
        case StatusCode.EXPRESSION_DEPTH_LIMIT_EXCEEDED =>
          !isDeepText
        case _ =>
          false
    case _ =>
      true
  }

end CompiledText
