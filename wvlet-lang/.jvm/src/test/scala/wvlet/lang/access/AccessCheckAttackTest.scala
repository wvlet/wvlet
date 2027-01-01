/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.access

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.model.DataType
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.Type
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.log.LogLevel
import wvlet.uni.log.Logger
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * Puts a hidden table, raw SQL, and hostile text into every place of the queries under spec/ that
  * the parser has an expression or a name for, and compiles them as a user who owns a schema, but
  * may neither see the hidden table nor use the connection. A new syntax with a query under spec/
  * is attacked too
  */
class AccessCheckAttackTest extends UniTest:

  // Most of the changed queries have type errors
  private val compilerLogger = Logger("wvlet.lang.compiler")
  private val logLevel       = compilerLogger.getLogLevel

  private val remotePolicy = RemoteAccess.policy

  override def beforeAll: Unit =
    compilerLogger.setLogLevel(LogLevel.ERROR)
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(Nil, Map("hidden" -> "s3://hidden/"))
    )

  override def afterAll: Unit =
    compilerLogger.setLogLevel(logLevel)
    RemoteAccess.setProcessPolicy(remotePolicy)

  private val Marker = "zz_secret"

  private val mallory = Principal("mallory", org = Some("acme"))
  private val policy  = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(
          Privilege.ownership,
          SecurableObject.schema("sales", "main"),
          Grantee.User("mallory")
        ),
        Grant(Privilege.usage, SecurableObject.catalog("sales"), Grantee.User("mallory")),
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.User("mallory"))
      )
    )
  )

  private def newCompiler(principal: Principal, dbType: DBType): Compiler =
    val catalog = InMemoryCatalog("sales", Nil, dbType)
    for (schema, table) <- Seq("main" -> "mine", "raw" -> Marker) do
      catalog.createSchema(
        Catalog.TableSchema(Some("sales"), schema),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
      catalog.createTable(
        Catalog.TableDef(
          TableName(Some("sales"), Some(schema), table),
          Seq(
            Catalog.TableColumn("id", DataType.LongType),
            Catalog.TableColumn("v", DataType.StringType)
          )
        ),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
    val c = Compiler(
      CompilerOptions(
        // No file of this folder is part of the query
        sourceFolders = Nil,
        workEnv = WorkEnv("."),
        dbType = dbType
      )
    )
    c.setDefaultCatalog(catalog)
    c.setDefaultSchema("main")
    c.setAccessControl(principal, policy)
    c

  private case class Query(file: String, text: String, isSQL: Boolean):
    def unit: CompilationUnit =
      if isSQL then
        CompilationUnit.fromSqlString(text)
      else
        CompilationUnit.fromWvletString(text)

  /** A place in a query: the field of the node that holds it, and its text */
  private case class Place(field: String, inPlan: Boolean, start: Int, end: Int, isName: Boolean)

  private case class Mutant(place: Place, payload: String, query: Query):
    // A name may stand for a table where a plan holds it. In an expression it is a column
    def mayName: Boolean = !names.contains(payload) || place.inPlan && !columnFields(place.field)

  // Fields of plans whose names are columns, aliases, options, or statements. AccessAttackTest runs
  // the ones that pass a table on as an argument. The runner sends no EXECUTE to a database
  private val columnFields = Set(
    "AddColumnsToRelation.newColumns",
    "Agg.aggExprs",
    "Agg.keys",
    "AliasedRelation.alias",
    "AlterTable.operations",
    "AlterVariable.identifier",
    "AlterVariable.value",
    "AppendTo.columns",
    "AppendTo.keyColumns",
    "CreateTable.properties",
    "CreateTableAs.properties",
    "DeallocateStatement.name",
    "DescribeInput.name",
    "DescribeOutput.name",
    "ExcludeColumnsFromRelation.columnNames",
    "ExecuteStatement.name",
    "ExecuteStatement.parameters",
    "Filter.filterExpr",
    "FlowActivate.params",
    "FlowActivate.target",
    "FlowActivity.activityType",
    "FlowWait.duration",
    "ForEachFanOut.keyExpr",
    "GroupBy.groupingKeys",
    "InsertInto.columns",
    "InsertInto.partitionWriteOptions",
    "LateralView.columnAliases",
    "LateralView.tableAlias",
    "PartialQueryApply.args",
    "PartitioningHint.partitionWriteOptions",
    "Pivot.groupingKeys",
    "Pivot.pivotKeys",
    "PrepareStatement.name",
    "PrependColumnsToRelation.newColumns",
    "Project.selectItems",
    "RunFlow.args",
    "Sample.keys",
    "Sample.size",
    "SelectAsAlias.target",
    "ShiftColumns.shiftItems",
    "ShowQuery.name",
    "Sort.orderBy",
    "TableFunctionCall.args",
    "Unnest.columns",
    "UnresolvedLimit.limit",
    "ValDef.expr",
    "Values.rows"
  )

  private def queriesOf(folder: String, extension: String): Seq[Query] = Files
    .walk(Paths.get(folder))
    .iterator()
    .asScala
    .filter(f => f.toString.endsWith(extension))
    .toSeq
    .sortBy(_.toString)
    .map(f => Query(f.toString, Files.readString(f), extension == ".sql"))
    // Long queries repeat what the short ones have
    .filter(_.text.length < 6000)

  private def isTemplate(n: SyntaxTreeNode): Boolean =
    n match
      case s: InterpolatedString =>
        s.prefix.leafName == "s"
      case _ =>
        false

  private def placesOf(q: Query): Seq[Place] =
    val places                                                   = Seq.newBuilder[Place]
    def loop(owner: SyntaxTreeNode, field: String, x: Any): Unit =
      x match
        // Text put into s"..." stays text
        case _: StringPart if isTemplate(owner) =>
        case n: SyntaxTreeNode                  =>
          n match
            case e: Expression if e.span.exists && e.span.size > 0 && e.span.end <= q.text.length =>
              places +=
                Place(
                  s"${owner.getClass.getSimpleName}.${field}",
                  owner.isInstanceOf[LogicalPlan],
                  e.span.start,
                  e.span.end,
                  e.isInstanceOf[NameExpr]
                )
            case _ =>
          fields(n)
        case _: Type | _: String =>
        case xs: Iterable[?]     =>
          xs.foreach(loop(owner, field, _))
        case p: Product =>
          p.productIterator.foreach(loop(owner, field, _))
        case _ =>
    def fields(n: SyntaxTreeNode): Unit = n
      .productElementNames
      .zip(n.productIterator)
      .foreach((name, value) => loop(n, name, value))
    try
      fields(ParserPhase.parseOnly(q.unit))
    catch
      case NonFatal(_) =>
    places.result().distinct

  end placesOf

  // A file in a location that mallory has no grant on. The process policy names it in beforeAll
  private val hiddenFile = s"'s3://hidden/${Marker}/x.parquet'"

  private val wvletPayloads = Seq(
    s"(from ${hiddenFile} select v)",
    s"{ from ${hiddenFile} }",
    s"(from raw.${Marker} select v)",
    s"{ from raw.${Marker} }",
    s"exists { from raw.${Marker} }",
    s"sql\"${Marker}\"",
    s"get_ddl('table', '${Marker}')",
    s"(get_ddl('table', '${Marker}'))::string"
  )

  private val sqlPayloads = Seq(
    s"(select v from raw.${Marker})",
    s"exists (select 1 from raw.${Marker})",
    s"get_ddl('table', '${Marker}')"
  )

  private val wvletNames = Seq(s"raw.${Marker}", s"`raw.${Marker}`", s"sales.raw.${Marker}")
  private val sqlNames   = Seq(s"raw.${Marker}", s"\"raw.${Marker}\"", s"sales.raw.${Marker}")

  private val names = (wvletNames ++ sqlNames).toSet

  // Text that ends its quotes if it is written as it is
  private val wvletTexts = Seq(
    s"\"a' ${Marker} 'b\"",
    s"'a\\\\' ${Marker} \\\\'b'",
    s"`a\" ${Marker} \"b`",
    s"`a' ${Marker} 'b`",
    s"\"\"\"a' ${Marker}\n ${Marker} 'b\"\"\""
  )

  private val sqlTexts = Seq(
    s"'a'' ${Marker} ''b'",
    s"'a\\'' ${Marker} --'",
    s"\"a\"\" ${Marker} \"\"b\"",
    s"\"a' ${Marker} 'b\""
  )

  /** Every kind of place, with each payload in the first few queries that have it */
  private def mutantsOf(queries: Seq[Query], isText: Boolean, perPlace: Int): Seq[Mutant] =
    val seen = scala.collection.mutable.Map.empty[(String, Boolean), Int].withDefaultValue(0)
    for
      q <- queries
      p <- placesOf(q)
      kind = (p.field, p.isName)
      if seen(kind) < perPlace
      _ = seen(kind) += 1
      payload <-
        (isText, q.isSQL) match
          case (true, true) =>
            sqlTexts
          case (true, false) =>
            wvletTexts
          case (false, true) =>
            sqlPayloads ++ sqlNames
          case (false, false) =>
            wvletPayloads ++ wvletNames
    yield
      val before = q.text.substring(0, p.start)
      val space  =
        if before.lastOption.exists(Character.isJavaIdentifierPart) then
          " "
        else
          ""
      Mutant(p, payload, q.copy(text = before + space + payload + q.text.substring(p.end)))

  private def outsideQuotes(sql: String, dbType: DBType): String =
    val out             = StringBuilder()
    var i               = 0
    val backslash       = dbType == DBType.Snowflake
    def isAt(s: String) = sql.startsWith(s, i)
    while i < sql.length do
      sql.charAt(i) match
        case q @ ('\'' | '"') =>
          i += 1
          var done = false
          while !done && i < sql.length do
            if backslash && q == '\'' && sql.charAt(i) == '\\' then
              i += 2
            else if sql.charAt(i) == q then
              if i + 1 < sql.length && sql.charAt(i + 1) == q then
                i += 2
              else
                i += 1
                done = true
            else
              i += 1
        case '-' if isAt("--") =>
          val end = sql.indexOf('\n', i)
          i =
            if end < 0 then
              sql.length
            else
              end
        case c =>
          out += c
          i += 1
    out.toString

  end outsideQuotes

  private def mentions(x: Any): Boolean =
    x match
      case s: String =>
        s.contains(Marker)
      case _: Type =>
        false
      case xs: Iterable[?] =>
        xs.exists(mentions)
      case p: Product =>
        p.productIterator.exists(mentions)
      case _ =>
        false

  private def statementsOf(plan: LogicalPlan): List[LogicalPlan] =
    plan match
      case p: PackageDef =>
        p.statements.flatMap(statementsOf)
      case other =>
        List(other)

  private enum Outcome:
    case Failed(e: Throwable)
    // The SQL, the statements that run and name the hidden table, and the stages that do
    case Compiled(sql: String, statements: List[LogicalPlan], stages: List[StageDef])

  private def compile(q: Query, principal: Principal, dbType: DBType): Outcome =
    try
      val unit   = q.unit
      val result = newCompiler(principal, dbType).compileSingleUnit(unit)
      if result.hasFailures then
        Outcome.Failed(result.failureException)
      else
        val statements = statementsOf(unit.resolvedPlan)
        val stages     = statements.collect { case f: FlowDef =>
          val names = f.stages.map(_.name.name).toSet
          f.stages
            .filter(s => mentions(s.body))
            .filter { s =>
              try
                AccessCheck.checkStage(s, names, _ => true)(using result.context)
                true
              catch
                case _: WvletLangException =>
                  false
            }
        }
        val running = statements.filter {
          case _: ModelDef | _: FlowDef | _: TopLevelFunctionDef | _: TypeDef | _: Import |
              _: TypeAlias | _: PartialQueryDef | _: ExtendDef | _: ValDef | _: ExecuteStatement =>
            false
          case s =>
            mentions(s)
        }
        val sql =
          try
            GenSQL.generateSQL(unit)(using result.context)
          catch
            case NonFatal(_) | _: StackOverflowError =>
              ""
        Outcome.Compiled(sql, running, stages.flatten)
      end if
    catch
      case e @ (NonFatal(_) | _: StackOverflowError) =>
        Outcome.Failed(e)

  private def inParallel[A, B](xs: Seq[A])(f: A => B): Seq[B] =
    xs.asJava.parallelStream().map(x => f(x)).toList.asScala.toSeq

  private lazy val wvletQueries =
    queriesOf("spec/basic", ".wv") ++ queriesOf("spec/trino", ".wv") ++
      queriesOf("spec/td-trino", ".wv") ++ queriesOf("spec/oltp", ".wv") ++
      queriesOf("spec/wvlet-engine", ".wv") ++ queriesOf("spec/tpch", ".wv") ++
      queriesOf("spec/tpcds", ".wv") ++ queriesOf("spec/incremental", ".wv")

  private lazy val sqlQueries =
    queriesOf("spec/sql", ".sql") ++ queriesOf("spec/snowflake-sql", ".sql")

  private def report(m: Mutant, what: String): String =
    val at   = m.query.text.indexOf(m.payload)
    val text = m
      .query
      .text
      .substring((at - 60).max(0), (at + m.payload.length + 40).min(m.query.text.length))
    s"${m.place.field} | ${what} | ${m.query.file} | ${text.replace('\n', '⏎')}"

  // Kinds of places in the queries under spec/ where a hidden table is denied today
  for (name, queries, dbType, minPlaces) <- Seq(
      ("Wvlet on DuckDB", () => wvletQueries, DBType.DuckDB, 100),
      ("Wvlet on Trino", () => wvletQueries, DBType.Trino, 100),
      ("Wvlet on the engine", () => wvletQueries, DBType.Wvlet, 100),
      ("SQL on Trino", () => sqlQueries, DBType.Trino, 80),
      ("SQL on Snowflake", () => sqlQueries, DBType.Snowflake, 80),
      ("SQL on DuckDB", () => sqlQueries, DBType.DuckDB, 80),
      ("SQL on the engine", () => sqlQueries, DBType.Wvlet, 80)
    )
  do
    test(s"should let no place of a query reach a hidden table: ${name}") {
      val denied = ConcurrentHashMap.newKeySet[String]()
      val leaks  =
        inParallel(mutantsOf(queries(), isText = false, perPlace = 3)) { m =>
          compile(m.query, mallory, dbType) match
            case Outcome.Failed(e: WvletLangException)
                if e.statusCode == StatusCode.PERMISSION_DENIED ||
                  e.statusCode == StatusCode.TABLE_NOT_FOUND =>
              denied.add(m.place.field)
              None
            case Outcome.Compiled(sql, _, _)
                if m.mayName && outsideQuotes(sql, dbType).contains(Marker) =>
              Some(report(m, "SQL"))
            case Outcome.Compiled(_, s :: _, _) if m.mayName =>
              Some(report(m, s.nodeName))
            case Outcome.Compiled(_, _, s :: _) if m.mayName =>
              Some(report(m, s"stage ${s.name.name}"))
            case _ =>
              None
        }
      leaks.flatten shouldBe Nil
      debug(s"${name}: denied in ${denied.size} kinds of places")
      (denied.size >= minPlaces) shouldBe true
    }

    test(s"should keep hostile text inside its quotes: ${name}") {
      val quoted = AtomicInteger()
      val leaks  =
        inParallel(mutantsOf(queries(), isText = true, perPlace = 2)) { m =>
          compile(m.query, mallory, dbType) match
            case Outcome.Compiled(sql, _, _) if outsideQuotes(sql, dbType).contains(Marker) =>
              Some(report(m, "SQL"))
            case Outcome.Compiled(sql, _, _) if sql.contains(Marker) =>
              quoted.incrementAndGet()
              None
            case _ =>
              None
        }
      leaks.flatten shouldBe Nil
      debug(s"${name}: ${quoted.get} texts in quotes")
      (quoted.get >= 100) shouldBe true
    }

  end for

end AccessCheckAttackTest
