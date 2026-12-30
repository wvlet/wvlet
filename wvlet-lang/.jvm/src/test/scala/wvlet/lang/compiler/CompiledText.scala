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
import wvlet.lang.compiler.parser.ScannerConfig
import wvlet.lang.compiler.parser.SqlScanner
import wvlet.lang.compiler.parser.SqlToken
import wvlet.lang.compiler.parser.WvletScanner
import wvlet.lang.compiler.parser.WvletToken
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.model.plan.PackageDef

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Random
import scala.util.Try

/** Compiles a text as `wvlet compile` does, and tells a crash of the compiler from an error */
object CompiledText:
  val dialects: List[DBType] = List(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive)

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

  /** Throws the error that ends the compilation */
  def compile(text: String, isSql: Boolean, dbType: DBType, onReached: Reached => Unit): Unit =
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
    val unit   = unitOf(text, isSql)
    val result = compiler.compileSingleUnit(unit)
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
        case StatusCode.INTERNAL_ERROR | StatusCode.NON_RETRYABLE_INTERNAL_ERROR | StatusCode
              .UNEXPECTED_STATE =>
          true
        case StatusCode.EXPRESSION_DEPTH_LIMIT_EXCEEDED =>
          !isDeepText
        case _ =>
          false
    case _ =>
      true
  }

end CompiledText

/** Changes texts by whole tokens and expressions, so that most of them still parse */
class TextMutator(texts: IndexedSeq[String], isSql: Boolean):
  import TextMutator.*

  private case class Source(text: String, tokens: IndexedSeq[Token], parts: IndexedSeq[String])

  private val sources: IndexedSeq[Source] = texts
    .map(t => Source(t, tokensOf(t, isSql), partsOf(t, isSql)))
    .filter(_.tokens.nonEmpty)

  private def pick[A](xs: IndexedSeq[A], random: Random): A = xs(random.nextInt(xs.size))

  def next(random: Random): String =
    var text = pick(sources, random).text
    (0 to random.nextInt(4)).foreach { _ =>
      val tokens = tokensOf(text, isSql)
      if tokens.nonEmpty then
        text = change(text, tokens, random)
    }
    text

  private def change(text: String, tokens: IndexedSeq[Token], random: Random): String =
    def replace(start: Int, end: Int, by: String): String =
      s"${text.substring(0, start)}${by}${text.substring(end)}"
    val other = pick(sources, random)
    val i     = random.nextInt(tokens.size)
    val t     = tokens(i)
    random.nextInt(10) match
      case 0 =>
        replace(t.start, t.end, "")
      case 1 =>
        // The same name twice, or a definition that reads itself
        val names = tokens.filter(_.kind == "name")
        if names.isEmpty then
          text
        else
          val n = pick(names, random)
          val m = pick(names, random)
          // A name must stay one when a function of that name takes no arguments
          replace(
            n.start,
            n.end,
            if random.nextInt(4) == 0 then
              "ulid_string"
            else
              m.text
          )
      case 2 | 3 =>
        // Another token of the same kind
        val same = other.tokens.filter(_.kind == t.kind)
        if same.isEmpty then
          text
        else
          replace(t.start, t.end, pick(same, random).text)
      case 4 =>
        replace(t.start, t.start, s"${pick(other.tokens, random).text} ")
      case 5 | 6 =>
        // An expression or a query of another text, in the place of one of this
        val parts = spansOf(text, isSql)
        if parts.isEmpty || other.parts.isEmpty then
          text
        else
          val (s, e) = pick(parts, random)
          replace(s, e, pick(other.parts, random))
      case 7 =>
        // An expression around itself
        val parts = spansOf(text, isSql)
        if parts.isEmpty then
          text
        else
          val (s, e)   = pick(parts, random)
          val (s2, e2) = pick(parts, random)
          replace(s, e, text.substring(s2, e2))
      case 8 =>
        // A step of another query
        val lines = other.text.linesIterator.filter(_.trim.nonEmpty).toIndexedSeq
        val at    =
          text.indexOf('\n', t.start) match
            case -1 =>
              text.length
            case n =>
              n
        replace(at, at, s"\n${pick(lines, random)}")
      case _ =>
        val lines = text.linesIterator.toIndexedSeq
        val n     = random.nextInt(lines.size)
        lines.patch(n, Nil, 1).mkString("\n")
    end match

  end change

end TextMutator

object TextMutator:
  case class Token(start: Int, end: Int, kind: String, text: String)

  def tokensOf(text: String, isSql: Boolean): IndexedSeq[Token] =
    val file   = CompiledText.unitOf(text, isSql).sourceFile
    val config = ScannerConfig(skipComments = true, reportErrorToken = true)
    def kindOf(isName: Boolean, isLiteral: Boolean, isKeyword: Boolean): String =
      if isName then
        "name"
      else if isLiteral then
        "literal"
      else if isKeyword then
        "keyword"
      else
        "symbol"
    val spans: Iterator[(Int, Int, String)] =
      if isSql then
        val s = SqlScanner(file, config)
        Iterator
          .continually(s.nextToken())
          .takeWhile(_.token != SqlToken.EOF)
          .map(t =>
            (
              t.span.start,
              t.span.end,
              kindOf(t.token.isIdentifier, t.token.isLiteral, t.token.isKeyword)
            )
          )
      else
        val s = WvletScanner(file, config)
        Iterator
          .continually(s.nextToken())
          .takeWhile(_.token != WvletToken.EOF)
          .map(t =>
            (
              t.span.start,
              t.span.end,
              kindOf(t.token.isIdentifier, t.token.isLiteral, t.token.isKeyword)
            )
          )
    spans
      .filter((s, e, _) => s < e && e <= text.length)
      .map((s, e, k) => Token(s, e, k, text.substring(s, e)))
      .toIndexedSeq

  end tokensOf

  /** The places of the expressions and relations of a text that parses */
  def spansOf(text: String, isSql: Boolean): IndexedSeq[(Int, Int)] = Try {
    ParserPhase
      .parseOnly(CompiledText.unitOf(text, isSql))
      .collectAllNodes
      .map(n => (n.span.start, n.span.end))
      .filter((s, e) => s < e && e <= text.length && e - s < 400)
      .distinct
      .toIndexedSeq
  }.getOrElse(IndexedSeq.empty)

  def partsOf(text: String, isSql: Boolean): IndexedSeq[String] = spansOf(text, isSql).map((s, e) =>
    text.substring(s, e)
  )

  def specs(extension: String, folders: List[String], maxSize: Long = 3000): IndexedSeq[String] =
    folders
      .flatMap { folder =>
        val files = Files.walk(Path.of(folder))
        try
          files
            .iterator()
            .asScala
            .filter(p => p.toString.endsWith(extension) && Files.size(p) < maxSize)
            .toList
            .sorted
        finally files.close()
      }
      .map(p => Files.readString(p))
      .toIndexedSeq

end TextMutator
