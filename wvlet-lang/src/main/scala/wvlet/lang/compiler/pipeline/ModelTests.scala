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
package wvlet.lang.compiler.pipeline

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.parser.WvletToken
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.model.plan.*

import scala.util.matching.Regex

/**
  * A data test that `wvlet build` runs on the rows it built
  *
  * @param name
  *   What the build reports: `<model>: <constraint>`, or the place of a test query
  * @param models
  *   The models that the test names, of any materialization
  * @param upstreams
  *   The materialized models it reads, directly or through inlined ones
  * @param statement
  *   The query with its `test` expressions
  * @param warnOnly
  *   Whether a failure is only a warning
  * @param engines
  *   The connectors that hold all it reads, the default engine (None) first
  * @param rowsQuery
  *   The query without its last `test` expressions, on one line when it can be. None when it needs
  *   the other statements of its file, such as a `val`
  */
case class ModelTest(
    name: String,
    models: List[String],
    upstreams: List[BuildModel],
    unit: CompilationUnit,
    statement: Relation,
    warnOnly: Boolean,
    engines: List[Option[String]] = List(None),
    rowsQuery: Option[String] = None
):
  /** The connector the test runs on, or None for the default engine */
  def engine: Option[String] = engines.headOption.flatten

/**
  * Finds the data tests of a project:
  *   - the queries with `test` expressions that name a model
  *   - the `test` expressions that end a model's body
  *   - the `primary key`, `unique`, and `not null` columns of the declarations a model extends
  */
object ModelTests:

  /** A constraint of a model, as the name of its test and the query that finds the bad rows */
  case class ConstraintQuery(model: ModelDef, name: String, query: String)

  /** The queries that check the declared constraints of a model */
  def constraintsOf(m: ModelDef)(using Context): List[ConstraintQuery] =
    def quoted(c: String): String = s"`${c}`"
    val from                      = s"from ${quoted(m.name.name)}"

    // A snapshot has a row per version, of which one is current
    val current =
      if ModelBuildSpec.of(m).isSnapshot then
        s"\n|where ${SnapshotModel.ValidTo} is null"
      else
        ""

    def notNull(columns: List[String]): ConstraintQuery = ConstraintQuery(
      m,
      s"${m.name.name}: ${columns.mkString(", ")} not null",
      s"""${from}${current}
         |where ${columns.map(c => s"${quoted(c)} is null").mkString(" or ")}
         |test _.size should be 0""".stripMargin
    )

    def unique(columns: List[String], kind: String): ConstraintQuery = ConstraintQuery(
      m,
      s"${m.name.name}: ${columns.mkString(", ")} ${kind}",
      s"""${from}${current}
         |where ${columns.map(c => s"${quoted(c)} is not null").mkString(" and ")}
         |group by ${columns.map(quoted).mkString(", ")}
         |agg _.count as rows_with_this_value
         |where rows_with_this_value > 1
         |test _.size should be 0""".stripMargin
    )

    val constraints = ModelKeys.constraintsOf(m)
    val key         = constraints.key
    Option.when(key.nonEmpty)(unique(key, "primary key")).toList ++
      (key ++ constraints.notNull).distinct.map(c => notNull(List(c))) ++
      constraints.unique.filter(c => key != List(c)).map(c => unique(List(c), "unique"))

  end constraintsOf

  /** The constraint queries as one source file, a statement each, in order */
  def constraintSource(constraints: List[ConstraintQuery]): SourceFile = SourceFile.fromWvletString(
    constraints.map(_.query).mkString("", "\n\n", "\n")
  )

  /** The tests of the constraints, whose compiled source is `unit` */
  def constraintTests(constraints: List[ConstraintQuery], unit: CompilationUnit, graph: ModelGraph)(
      using Context
  ): List[ModelTest] = constraints
    .zip(statementsOf(unit))
    .map((c, q) =>
      testOf(c.name, List(c.model.name.name), unit, q, graph).copy(rowsQuery =
        // Plain names need no quotes, which a shell reads
        Some(
          QuotedName.replaceAllIn(
            rowsQueryOf(unit, q),
            m => Regex.quoteReplacement(unquoted(m.group(1)))
          )
        )
      )
    )

  /**
    * The test queries of a unit that name a model, and the tests that end the bodies of its models.
    * `place` tells where a statement is, as the name of its test
    */
  def of(unit: CompilationUnit, graph: ModelGraph)(place: Relation => String)(using
      Context
  ): List[ModelTest] =
    val standsAlone = !needsOtherStatements(unit)
    val queries     = statementsOf(unit)
      .filter(q => hasTest(q) && !writes(q))
      .map(q =>
        testOf(place(q), namedModels(q, graph), unit, q, graph).copy(rowsQuery =
          Option.when(standsAlone)(rowsQueryOf(unit, q))
        )
      )
      .filter(_.models.nonEmpty)
    val bodies = List.newBuilder[ModelTest]
    unit
      .resolvedPlan
      .traverse {
        case m: ModelDef if m.params.isEmpty =>
          endTests(m).foreach { t =>
            val name = m.name.name
            // The tests read the rows of the model, not another run of its query
            val rows = graph.get(name).map(ModelBuildPlanner.persistedScan(_, m.span))
            val q    = rows.map(replaceTested(t, _)).getOrElse(m.child)
            bodies +=
              testOf(s"${name}: ${place(t)}", List(name), unit, q, graph).copy(rowsQuery =
                Some(s"from ${unquoted(name)}")
              )
          }
      }
    queries ++ bodies.result()

  end of

  /**
    * The tests with the connectors that can run each. A model inlined into others is read where
    * they are built. `defaultEngine` is the name of the default connector
    */
  def withEngines(
      tests: List[ModelTest],
      graph: ModelGraph,
      defaultEngine: Option[String]
  ): List[ModelTest] =
    type Engines = Set[Option[String]]
    def engineOf(m: BuildModel): Option[String] = m.spec.engine.filterNot(defaultEngine.contains)
    lazy val readers: Map[String, Engines]      = graph
      .models
      .flatMap(m => graph.inlinedInto(m.model).map(_.name.name -> engineOf(m)))
      .groupMap(_._1)(_._2)
      .map((name, engines) => name -> engines.toSet)
    tests.map { t =>
      val inlined                = t.models.filter(graph.get(_).isEmpty).flatMap(readers.get)
      val holders: List[Engines] = t.upstreams.map(m => Set(engineOf(m))) ++ inlined
      val common                 = holders.reduceOption(_ & _).getOrElse(Set(None))
      t.copy(engines = common.toList.sortBy(_.getOrElse("")))
    }

  /** Whether a unit has only queries, such as a file of tests, so that no model depends on it */
  def hasOnlyQueries(unit: CompilationUnit): Boolean =
    unit.unresolvedPlan.nonEmpty && !unit.hasDefinitions

  /** The models that the queries of a unit name, which need not be typed */
  def modelsNamedIn(unit: CompilationUnit, graph: ModelGraph): List[String] =
    val found = List.newBuilder[String]
    unit
      .unresolvedPlan
      .traverse { case r: TableRef =>
        found += r.name.fullName
      }
    found
      .result()
      .distinct
      .flatMap(n =>
        if graph.defines(n) then
          Some(n)
        else if n.split("\\.").length <= 3 then
          graph.modelAt(TableName.parse(n))
        else
          None
      )

  /** The query of `unit`, or the body of its model, at the place of a test's statement */
  def statementAt(unit: CompilationUnit, statement: Relation): Option[Relation] =
    var found = statementsOf(unit).find(_.span == statement.span)
    unit
      .resolvedPlan
      .traverse {
        case m: ModelDef if found.isEmpty && m.child.span == statement.span =>
          found = Some(m.child)
      }
    found

  private val QuotedName = "`([^`]*)`".r

  private lazy val keywords: Set[String] = WvletToken.keywords.map(_.str).toSet

  private def unquoted(name: String): String =
    if name.matches("[a-zA-Z][a-zA-Z0-9_]*") && !keywords.contains(name.toLowerCase) then
      name
    else
      s"`${name}`"

  /** Whether the statements of a file work only together: imports, `use`, and `val` */
  private def needsOtherStatements(unit: CompilationUnit): Boolean =
    unit.unresolvedPlan match
      case p: PackageDef =>
        p.statements
          .exists {
            case _: Relation | _: ModelDef | _: TypeDef | _: TopLevelFunctionDef =>
              false
            case _ =>
              true
          }
      case _ =>
        false

  /** The text of a query without the `test` expressions at its end */
  private def rowsQueryOf(unit: CompilationUnit, statement: Relation): String =
    def spanStarts(q: Relation): List[Int] =
      val starts = List.newBuilder[Int]
      q.traverse {
        case p: LogicalPlan if p.span.nonEmpty =>
          starts += p.span.start
      }
      starts.result()
    def firstEndTest(q: Relation, end: Int): Int =
      q match
        case t: TestRelation =>
          firstEndTest(t.child, t.span.start)
        case Query(body, _) =>
          firstEndTest(body, end)
        case _ =>
          end
    val text  = unit.sourceFile.getContentAsString
    val start = spanStarts(statement).min
    val lines =
      text.substring(start, firstEndTest(statement, statement.span.end)).linesIterator.toList
    // A triple-quoted string keeps its lines
    if lines.exists(_.contains("\"\"\"")) then
      lines.mkString("\n").trim
    else
      lines.map(withoutComment(_).trim).filter(_.nonEmpty).mkString(" ")

  end rowsQueryOf

  /** A line up to its `--` comment, if it has one outside a quoted text */
  private def withoutComment(line: String): String =
    var quote: Option[Char] = None
    var i                   = 0
    var end                 = line.length
    while i < end do
      val c = line.charAt(i)
      quote match
        case Some(q) =>
          if c == q then
            quote = None
        case None =>
          if c == '\'' || c == '"' || c == '`' then
            quote = Some(c)
          else if line.startsWith("--", i) then
            end = i
      i += 1
    line.substring(0, end)

  private def testOf(
      name: String,
      models: List[String],
      unit: CompilationUnit,
      statement: Relation,
      graph: ModelGraph
  ): ModelTest =
    val upstreams =
      models
        .flatMap { n =>
          graph.get(n) match
            case Some(m) =>
              List(m)
            case None =>
              graph.upstreamsOfInlined(n).flatMap(graph.get)
        }
        .distinct
    ModelTest(
      name,
      models,
      upstreams,
      unit,
      statement,
      warnOnly = models.nonEmpty && models.forall(graph.warnsOnTestFailure)
    )

  private def statementsOf(unit: CompilationUnit): List[Relation] =
    unit.resolvedPlan match
      case p: PackageDef =>
        p.statements
          .collect { case r: Relation =>
            r
          }
      case r: Relation =>
        List(r)
      case _ =>
        Nil

  private def hasTest(q: Relation): Boolean =
    contains(q) { case _: TestRelation =>
      true
    }

  private def writes(q: Relation): Boolean =
    contains(q) { case _: Update | _: Command =>
      true
    }

  private def contains(q: Relation)(f: PartialFunction[LogicalPlan, Boolean]): Boolean =
    var found = false
    q.traverse(f.andThen(b => found ||= b))
    found

  /** The models that a query names, by model name or by the relation a build writes */
  private def namedModels(q: Relation, graph: ModelGraph)(using Context): List[String] =
    val found            = List.newBuilder[String]
    def at(t: TableName) = graph.modelAt(t).foreach(found += _)
    q.traverse {
      case s: ModelScan if graph.defines(s.name.name) =>
        found += s.name.name
      case s: TableScan if s.pin.isEmpty && s.connectorName.isEmpty =>
        at(s.name)
      case r: TableRef if r.pin.isEmpty && r.name.fullName.split("\\.").length <= 3 =>
        at(TableName.parse(r.name.fullName))
    }
    found.result().distinct

  private def endTests(m: ModelDef): Option[TestRelation] =
    SnapshotModel.sourceOf(m.child) match
      case t: TestRelation =>
        Some(t)
      case _ =>
        None

  private def replaceTested(t: TestRelation, rows: Relation): Relation =
    t.child match
      case below: TestRelation =>
        t.copy(child = replaceTested(below, rows))
      case _ =>
        t.copy(child = rows)

  /**
    * The tests that each selected model waits for: those of which every model is upstream of it, so
    * that a failure stops the models built on the tested rows. A test never waits for a model that
    * waits for it, since it names none of the model's own rows
    */
  def gates(
      tests: List[ModelTest],
      graph: ModelGraph,
      selected: List[BuildModel]
  ): Map[String, List[ModelTest]] =
    val blocking                             = tests.filterNot(_.warnOnly)
    def inlined(m: BuildModel): List[String] = graph.inlinedInto(m.model).map(_.name.name)
    selected
      .map { m =>
        val upstream = ModelOrder.closure(m.name, graph.upstreams.getOrElse(_, Nil)) - m.name
        val above    = upstream ++ upstream.flatMap(graph.get).flatMap(inlined) ++ inlined(m)
        m.name -> blocking.filter(_.models.forall(above.contains))
      }
      .toMap

end ModelTests
