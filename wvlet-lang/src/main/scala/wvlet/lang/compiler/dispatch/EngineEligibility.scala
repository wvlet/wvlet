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
package wvlet.lang.compiler.dispatch

import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.lsp.StdLibReference
import wvlet.lang.compiler.pipeline.IncrementalSources
import wvlet.lang.model.DataType
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.lang.api.Span

/**
  * Whether a query may run on a connector with the same result
  *
  * @param reasons
  *   why it may not, empty when it may
  */
case class EngineVerdict(connector: String, reasons: List[String]):
  def isEligible: Boolean = reasons.isEmpty

/**
  * Tells which other connectors return the same rows for a query. It allows only what it knows: a
  * plan node, expression, function, or type that isn't listed here keeps the query where it is
  */
object EngineEligibility:

  /** The property naming the connectors that read the same tables, set by who owns the profile */
  val SharedTables = "sharedTables"

  /**
    * Functions whose results depend on nothing but the values they get, read through for every
    * engine. The examples that `AgreedFunctions` measures have few rows and valid values, so they
    * don't show an estimate, the order of a list, a failed cast, or letters outside ASCII
    */
  private val reviewedFunctions: Set[String] = Set(
    "sum",
    "count",
    "count_distinct",
    "min",
    "max",
    "is_null",
    "starts_with",
    "length",
    "year",
    "quarter",
    "month",
    "day",
    "diff_days",
    // With the arguments that `methodReason` allows
    "in",
    "not_in",
    "between",
    "like",
    "extract"
  )

  private val aggregates = Set("sum", "count", "count_distinct", "min", "max")

  // Every engine takes these fields of a date
  private val dateFields = Set("year", "quarter", "month", "day")

  /** Those that every engine also has as a function of SQL. The others are methods of the stdlib */
  private val sqlFunctions: Set[String] = Set(
    "sum",
    "count",
    "min",
    "max",
    "length",
    "year",
    "quarter",
    "month",
    "day"
  )

  /** The functions that were reviewed and whose measured results are those of the Wvlet engine */
  def agreedFunctions(dbType: DBType): Set[String] =
    val measured =
      dbType match
        case DBType.Wvlet =>
          AgreedFunctions.trino ++ AgreedFunctions.hive
        case DBType.Trino =>
          AgreedFunctions.trino
        case DBType.Hive =>
          AgreedFunctions.hive
        case _ =>
          Set.empty
    measured.intersect(reviewedFunctions)

  /** The verdict for each of the `connectors` but `origin`, where the compiled `unit` runs now */
  def of(unit: CompilationUnit, origin: ConnectorConfig, connectors: Seq[ConnectorConfig])(using
      ctx: Context
  ): List[EngineVerdict] =
    val query = QueryFacts(unit, origin)
    connectors
      .filter(_.name != origin.name)
      .map(to => EngineVerdict(to.name, query.reasonsAgainst(to)))
      .toList

  private def groupOf(c: ConnectorConfig): Option[String] = c
    .properties
    .get(SharedTables)
    .map(_.toString.trim)
    .filter(_.nonEmpty)

  // A connector without a catalog is registered under its own name
  private def catalogOf(c: ConnectorConfig): String = c.catalog.getOrElse(c.name)

  private lazy val stdlibNames: Set[String] = StdLibReference.entries.map(_.name.toLowerCase).toSet

  private val systemSchemas = Set("information_schema", "pg_catalog", "sys", "system")

  private val comparedEngines = Set(DBType.Wvlet, DBType.Trino, DBType.Hive)

  // The rows of a group, which only its functions read, and a column without a name
  private val unnamed = Set("_", "*", NameExpr.EmptyName.leafName)

  private def nodesOf(n: SyntaxTreeNode): Iterator[SyntaxTreeNode] =
    Iterator.single(n) ++ n.childNodes.iterator.flatMap(nodesOf)

  /** What a query reads, calls, and has, with the reasons that hold for every other connector */
  private class QueryFacts(unit: CompilationUnit, origin: ConnectorConfig)(using ctx: Context):
    private val units = (unit :: ctx.global.getAllCompilationUnits).distinct.filterNot(_.isPreset)

    private def modelsNamed(name: String, plan: CompilationUnit => LogicalPlan): List[ModelDef] =
      units
        .flatMap(u => nodesOf(plan(u)))
        .collect {
          case m: ModelDef if m.name.name == name =>
            m
        }

    private def queriesOf(plan: LogicalPlan): List[LogicalPlan] =
      plan match
        case p: PackageDef =>
          p.statements.flatMap(queriesOf)
        // A definition counts where it is used
        case _: ModelDef | _: Import | _: TopLevelFunctionDef | _: TypeDef =>
          Nil
        case other =>
          List(other)

    private val typedQueries = queriesOf(unit.resolvedPlan)

    private val models: List[String] =
      def loop(todo: List[String], done: List[String]): List[String] =
        todo match
          case Nil =>
            done
          case m :: rest if done.contains(m) =>
            loop(rest, done)
          case m :: rest =>
            val body = modelsNamed(m, _.resolvedPlan)
            loop(body.flatMap(scannedModels) ++ rest, m :: done)
      loop(typedQueries.flatMap(scannedModels), Nil)

    private def scannedModels(p: LogicalPlan): List[String] =
      nodesOf(p)
        .collect { case m: ModelScan =>
          m.name.name
        }
        .toList

    // The typer replaces the calls of stdlib functions, so names are read from the parsed plans
    private val parsed: List[SyntaxTreeNode] = (
      queriesOf(unit.unresolvedPlan) ++
        models.flatMap(modelsNamed(_, _.unresolvedPlan)).map(_.child)
    ).flatMap(nodesOf)

    private val typedRoots =
      typedQueries ++ models.flatMap(modelsNamed(_, _.resolvedPlan)).map(_.child)

    private val typed: List[SyntaxTreeNode] = typedRoots.flatMap(nodesOf)

    private val scans = typed.collect { case t: TableScan =>
      t
    }

    private val names: Set[String] =
      parsed
        .collect { case n: NameExpr =>
          n.leafName.toLowerCase
        }
        .toSet

    private val columnTypes: Map[String, Set[DataType]] =
      typed
        .collect { case r: Relation =>
          r.relationType.fields
        }
        .flatten
        .groupMap(_.name.name.toLowerCase)(_.dataType)
        .view
        .mapValues(_.toSet)
        .toMap

    /** The types of the columns that the query names or returns */
    private val readTypes: List[(String, DataType)] = (names -- unnamed)
      .toList
      .sorted
      .flatMap(n => columnTypes.getOrElse(n, Set.empty).map(n -> _)) ++
      typedQueries
        .collect { case r: Relation =>
          r.relationType.fields.map(f => f.name.name.toLowerCase -> f.dataType)
        }
        .flatten

    private val definitions = units.flatMap(u => nodesOf(u.unresolvedPlan))

    private val defined: Set[String] =
      definitions
        .collect { case f: FunctionDef =>
          f.name.name.toLowerCase
        }
        .toSet

    /** Names that stand for something written elsewhere, which the checks of the text don't see */
    private val written: Set[String] =
      definitions
        .collect {
          case v: ValDef =>
            v.name.name.toLowerCase
          case a: SelectAsAlias =>
            a.target.leafName.toLowerCase
        }
        .toSet

    /** A name that some function has counts as a call, since methods need no parentheses */
    private val calls: Set[String] =
      val applied = parsed.collect { case FunctionApply(n: NameExpr, _, _, _, _, _) =>
        n.leafName.toLowerCase
      }
      applied.toSet ++ names.intersect(stdlibNames) ++
        // A project's own def may hide the stdlib's
        names.intersect(defined).map(n => s"${n} of this project")

    private val ctes: Set[String] =
      parsed
        .collect { case w: WithQuery =>
          w.queryDefs.map(_.alias.leafName.toLowerCase)
        }
        .flatten
        .toSet

    private val aliases: Set[String] =
      parsed
        .collect { case a: AliasedRelation =>
          a.alias.leafName.toLowerCase :: a.columnNames.toList.flatten.map(_.name.name.toLowerCase)
        }
        .flatten
        .toSet

    private val tableNames: Set[String] = scans.map(_.name.name.toLowerCase).toSet

    /** The types of the stored columns by name */
    private val storedTypes: Map[String, Set[DataType]] =
      scans
        .flatMap(_.relationType.fields)
        .groupMap(_.name.name.toLowerCase)(_.dataType)
        .view
        .mapValues(_.toSet)
        .toMap

    /** The names given to other values than the column of that name, each with its expression */
    private def definitionsIn(nodes: List[SyntaxTreeNode]): List[(String, Expression)] = nodes
      .collect {
        case c: SingleColumn if c.nameExpr.nonEmpty && !isColumn(c.expr, c.nameExpr.leafName) =>
          c.nameExpr.leafName.toLowerCase -> c.expr
        case k: UnresolvedGroupingKey if k.name.nonEmpty && !isColumn(k.child, k.name.leafName) =>
          k.name.leafName.toLowerCase -> k.child
        case a: Alias if !isColumn(a.expr, a.nameExpr.leafName) =>
          a.nameExpr.leafName.toLowerCase -> a.expr
      }

    /** The names that the query gives to values other than the column of that name */
    private val computedNames: Set[String] = definitionsIn(parsed).map(_._1).toSet

    /**
      * Every value that the query gives a name, None when the typed plan lacks one of the text. A
      * scope isn't told apart from another, so a name stands for all of its values
      */
    private val definedValues: Map[String, Option[List[Expression]]] =
      val inText      = definitionsIn(parsed).groupMap(_._1)(_._2)
      val typedValues = definitionsIn(typed).groupMap(_._1)(_._2)
      val renamed     = parsed.exists {
        case a: AliasedRelation =>
          a.columnNames.isDefined
        case _ =>
          false
      }
      (inText.keySet ++ typedValues.keySet)
        .map { n =>
          val values = typedValues.getOrElse(n, Nil)
          n -> Option.when(!renamed && values.size >= inText.getOrElse(n, Nil).size)(values)
        }
        .toMap

    /**
      * What holds for each name: `stored` of the type of each stored column of that name, and
      * `computed` of each expression that the query gives it. None when one of them isn't known, or
      * when the name is computed from itself, which is a name of another scope
      */
    private class Meanings[A](stored: DataType => Option[A], computed: Expression => Option[A]):
      // None while the name is looked up, so a cycle finds nothing, and neither do the names on it
      private val found = scala.collection.mutable.Map.empty[String, Option[List[A]]]

      def of(name: String): Option[List[A]] =
        val n = name.toLowerCase
        found.getOrElse(
          n, {
            found(n) = None
            val types  = storedTypes.getOrElse(n, Set.empty).toList
            val result =
              definedValues.getOrElse(n, Some(Nil)) match
                case Some(values) if types.nonEmpty || values.nonEmpty =>
                  val all = types.map(stored) ++ values.map(computed)
                  Option.when(all.forall(_.isDefined))(all.flatten)
                case _ =>
                  None
            found(n) = result
            result
          }
        )

    private val kindsOfNames  = Meanings[String](t => Some(kindOf(t)), e => Some(kindOf(e)))
    private val digitsOfNames = Meanings[Digits](digitsOf(_), digitsOf(_))

    private def isColumn(e: Expression, name: String): Boolean =
      e match
        case k: UnresolvedGroupingKey =>
          isColumn(k.child, name)
        case n: NameExpr =>
          n.leafName.equalsIgnoreCase(name)
        case _ =>
          false

    private val scannedNames: Set[String] =
      scans.flatMap(_.relationType.fields).map(_.name.name.toLowerCase).toSet

    private val anywhere: List[String] =
      List(
        statementReasons,
        parsed.flatMap(syntaxReason),
        nameReasons,
        parsed.flatMap(sourceReason),
        typed.flatMap(typedSourceReason),
        volatileReasons(typed),
        scans.flatMap(scanReason),
        readTypes.flatMap(typeReason),
        typed.flatMap(limitReason),
        typed.flatMap(comparisonReason),
        typed.flatMap(decimalReason),
        typed.flatMap(overflowReason),
        typed.flatMap(argumentReason),
        typed.flatMap(conditionReason),
        typed.flatMap(duplicateReason),
        typed.flatMap(setOperationReason),
        parsed.flatMap(callReason),
        parsed.flatMap(groupReason),
        subQueryReasons,
        aliasReasons,
        largeSumReasons,
        typed.flatMap(textComparisonReason),
        parsed.flatMap(constantReason),
        datePartReasons,
        parsed.flatMap(orderReason),
        sumReasons
      ).flatten.distinct

    /** Every name must be a column, a table, or a function, or nothing here has checked it */
    private def nameReasons: List[String] =
      // The parts of `catalog.schema.table`
      val qualifiers =
        scans.flatMap(s => s.name.catalog.toList ++ s.name.schema).map(_.toLowerCase).toSet
      val known =
        columnTypes.keySet ++ calls ++ defined ++ ctes ++ aliases ++ tableNames ++ qualifiers ++
          models.map(_.toLowerCase) ++ unnamed.map(_.toLowerCase)
      names.intersect(written).toList.sorted.map(n => s"uses ${n}, which is defined elsewhere") ++
        (names -- known -- written)
          .filterNot(_.matches("_[0-9]+"))
          .toList
          .sorted
          .map(n => s"uses ${n}, which isn't known")

    /** What the text reads must be a table, a model, or a part of the query */
    private def sourceReason(n: SyntaxTreeNode): Option[String] =
      n match
        case t: TableRef =>
          val name = t.name.leafName.toLowerCase
          val bare = t.name.nameParts.size == 1
          if bare &&
            (ctes.contains(name) || models.exists(_.equalsIgnoreCase(name))) ||
            tableNames.contains(name)
          then
            None
          else
            Some(s"reads ${t.name.fullName}, which isn't a known table")
        case w: WithQuery if w.isRecursive =>
          Some("has a recursive query")
        case _ =>
          None

    private def typedSourceReason(n: SyntaxTreeNode): Option[String] =
      n match
        case t: TableRef
            if t.name.nameParts.size > 1 || !ctes.contains(t.name.leafName.toLowerCase) =>
          Some(s"reads ${t.name.fullName}, which isn't a known table")
        case m: ModelScan if m.connector.isDefined =>
          Some(s"reads model ${m.name.name}, which is pinned to a connector")
        case m: ModelScan
            if ctx.findModelOf(m).exists(ctx.global.builtModelOf(m, _, None).isDefined) =>
          Some(s"reads the stored rows of model ${m.name.name}")
        case r: Relation if r.relationType.hasUnknownColumns =>
          Some("reads columns that aren't known")
        case _ =>
          None

    private def statementReasons: List[String] =
      val read = models.map(m => m -> modelsNamed(m, _.resolvedPlan))
      typedQueries match
        case List(_: Query) if scans.isEmpty =>
          List("reads no shared table")
        case List(_: Query) =>
          read.collect {
            case (m, ds) if ds.size != 1 =>
              s"reads model ${m}, which has no single definition"
            case (m, List(d)) if d.connector.isDefined =>
              s"reads model ${m}, which is pinned to a connector"
            case (m, List(d)) if d.config.nonEmpty =>
              s"reads model ${m}, which may be stored"
          }
        case _ =>
          List("isn't a single query")

    private def scanReason(t: TableScan): Option[String] =
      val name = t.name.fullName
      if t.name.schema.exists(s => systemSchemas.contains(s.toLowerCase)) then
        Some(s"reads ${name}, which describes the engine itself")
      else if t.pin.isDefined then
        Some(s"reads a version of ${name}")
      else if t.connectorName.isDefined then
        Some(s"reads ${name} through the name of a connector")
      else if t.name.catalog.exists(c => !origin.catalog.contains(c)) then
        Some(s"reads ${name}, which is outside the catalog of ${origin.name}")
      else
        None

    private def typeReason(name: String, t: DataType): Option[String] =
      t match
        case DataType.IntType | DataType.LongType | DataType.BooleanType | DataType.StringType |
            DataType.DateType | _: DataType.VarcharType =>
          None
        case DataType.DecimalType(_: DataType.IntConstant, _: DataType.IntConstant) =>
          None
        // What the typer gives `sum`, `min`, and `max`. A type of a table that isn't known has the
        // same form
        case DataType.GenericType(a, Nil) if a.name == "A" && !scannedNames.contains(name) =>
          None
        case t if !t.isResolved && !scannedNames.contains(name) && kindOfName(name) != "other" =>
          None
        case other =>
          Some(s"reads ${name} of type ${other}")

    private def limitReason(n: SyntaxTreeNode): Option[String] =
      n match
        case Limit(s: Sort, _, _)
            if sortsUniquely(s) ||
              sortsEveryColumn(s) &&
              (!s.readsInput || !s.relationType.fields.exists(hidesColumn)) =>
          None
        // A single row
        case l: Limit if uniqueColumns(l.child).exists(_.isEmpty) =>
          None
        case _: Limit =>
          Some("has a limit without an order of all columns, so engines may keep other rows")
        case _ =>
          None

    private def sortsEveryColumn(s: Sort): Boolean =
      val keys =
        s.orderBy
          .map(_.sortKey)
          .collect { case n: Identifier =>
            n.leafName.toLowerCase
          }
          .toSet
      val columns = s.relationType.fields.map(_.name.name.toLowerCase)
      // Two columns of one name can't be told apart here
      columns.nonEmpty && columns.distinct == columns && columns.forall(keys.contains)

    /** Whether a sort of SQL may read a stored column by the name of this other value */
    private def hidesColumn(f: DataType.NamedType): Boolean =
      val name = f.name.name.toLowerCase
      storedTypes.contains(name) && definedValues.contains(name)

    /** No two groups have the same keys, so an order by all of them leaves no ties */
    private def sortsUniquely(s: Sort): Boolean =
      val sorted =
        s.orderBy
          .map(_.sortKey)
          .collect {
            case n: Identifier =>
              n.leafName.toLowerCase
            case DotRef(_: Identifier, n, _, _) =>
              n.leafName.toLowerCase
          }
          .toSet
      uniqueColumns(s.child).exists(_.subsetOf(sorted))

    /** The columns that tell each row of the relation from the others, empty for a single row */
    private def uniqueColumns(r: Relation): Option[Set[String]] =
      // The keys that the select list returns under their own names
      def returned(keys: Set[String], items: List[Attribute]): Option[Set[String]] =
        val own =
          items
            .collect {
              case c: SingleColumn if isColumn(c.expr, c.nameExpr.leafName) =>
                c.nameExpr.leafName.toLowerCase
            }
            .toSet
        Option.when(keys.subsetOf(own))(keys)
      r match
        case b: BracedRelation =>
          uniqueColumns(b.child)
        case f: Filter if keysOf(f).isEmpty =>
          uniqueColumns(f.child)
        // It drops rows, so what told them apart still does
        case d: Distinct =>
          uniqueColumns(d.child)
        case s: (Project | Agg) =>
          groupsOf(s.child) match
            case Some(g) =>
              val keys = g
                .groupingKeys
                .collect {
                  case k: UnresolvedGroupingKey if k.name.nonEmpty =>
                    k.name.leafName.toLowerCase
                  case UnresolvedGroupingKey(_, n: NameExpr, _) =>
                    n.leafName.toLowerCase
                }
              if keys.distinct.size == g.groupingKeys.size then
                returned(keys.toSet, s.selectItems)
              else
                None
            case None if s.selectItems.exists(hasAggregateCall) =>
              Some(Set.empty)
            case None if s.isInstanceOf[Project] =>
              uniqueColumns(s.child).flatMap(returned(_, s.selectItems))
            case None =>
              None
        case _ =>
          None
      end match

    end uniqueColumns

    private def groupsOf(r: LogicalPlan): Option[GroupBy] =
      r match
        case g: GroupBy =>
          Some(g)
        case f: Filter =>
          groupsOf(f.child)
        case _ =>
          None

    /** As `hasAggregate`, also for the calls that the typer has inlined */
    private def hasAggregateCall(e: SyntaxTreeNode): Boolean =
      e match
        // Its aggregates are over other rows
        case _: Relation | _: SubQueryExpression =>
          false
        case s: InterpolatedString if aggregates.exists(f => templateOf(s).startsWith(s"${f}(")) =>
          true
        case x =>
          aggregated(x).isDefined || x.childNodes.exists(hasAggregateCall)

    /** Trino refuses to compare a string with a number, and Hive casts one of them */
    private def comparisonReason(n: SyntaxTreeNode): Option[String] =
      def compared(es: Expression*): Option[String] =
        val kinds  = es.map(kindOf).distinct.filterNot(_ == "generic")
        val values = es.toList.flatMap(operandsOf)
        if kinds.size > 1 || kinds.contains("other") then
          Some("compares values of different or unknown types")
        else if kinds.contains("number") && !values.forall(isWhole) &&
          !mostDigits(values).exists(_.precision <= 38)
        then
          Some("compares decimals that may not fit in 38 digits")
        else
          None
      n match
        case Eq(l, r, _) =>
          compared(l, r)
        case NotEq(l, r, _) =>
          compared(l, r)
        case LessThan(l, r, _) =>
          compared(l, r)
        case LessThanOrEq(l, r, _) =>
          compared(l, r)
        case GreaterThan(l, r, _) =>
          compared(l, r)
        case GreaterThanOrEq(l, r, _) =>
          compared(l, r)
        case Between(x, a, b, _) =>
          compared(x, a, b)
        case NotBetween(x, a, b, _) =>
          compared(x, a, b)
        case InRelation(x, r, span) =>
          compared(x, SubQueryExpression(r, span))
        case Like(x, _, _, _) if kindOf(x) != "string" =>
          Some("has a like of something but a string")
        case NotLike(x, _, _, _) if kindOf(x) != "string" =>
          Some("has a like of something but a string")
        case i: IfExpr =>
          compared(i.onTrue, i.onFalse)
        case c: CaseExpr =>
          compared((c.whenClauses.map(_.result) ++ c.elseClause)*)
        case In(x, list, _) =>
          compared((x :: list)*)
        // The inlined `x.in(...)`, `x.not_in(...)`, `x.between(...)`, and `x.like(...)`
        case s: InterpolatedString
            if Set("in", "not in", "between", "like", "not like").exists(o =>
              templateOf(s).trim.startsWith(s"${o} ") || templateOf(s).trim == o
            ) =>
          compared(argumentsOf(s)*)
        case NotIn(x, list, _) =>
          compared((x :: list)*)
        case _ =>
          None
      end match

    end comparisonReason

    private def operandsOf(e: Expression): List[Expression] =
      e match
        case _: NullLiteral =>
          Nil
        case ParenthesizedExpression(c, _) =>
          operandsOf(c)
        case ListExpr(es, _) =>
          es.flatMap(operandsOf)
        case other =>
          List(other)

    private def isWhole(e: Expression): Boolean =
      e match
        case q: SubQueryExpression =>
          firstTypeOf(q.query).exists(t => t == DataType.IntType || t == DataType.LongType)
        case _ =>
          isWholeNumber(e)

    /** The Wvlet engine takes a number for a condition, and Trino refuses it */
    private def conditionReason(n: SyntaxTreeNode): Option[String] =
      val conditions =
        n match
          case f: Filter =>
            List(f.filterExpr)
          case JoinOn(e, _) =>
            List(e)
          case And(l, r, _) =>
            List(l, r)
          case Or(l, r, _) =>
            List(l, r)
          case Not(e, _) =>
            List(e)
          case i: IfExpr =>
            List(i.cond)
          case w: WhenClause =>
            List(w.condition)
          case f: FunctionApply =>
            f.filter.toList
          case _ =>
            Nil
      Option.unless(conditions.forall(isCondition))("has a condition that isn't a boolean")

    private def isCondition(e: Expression): Boolean =
      e match
        case ParenthesizedExpression(c, _) =>
          isCondition(c)
        case _: NullLiteral =>
          false
        case _: ConditionalExpression =>
          true
        case _ =>
          kindOf(e) == "boolean"

    /** Hive converts an argument of another type, where the other engines fail */
    private def argumentReason(n: SyntaxTreeNode): Option[String] =
      n match
        case FunctionApply(f: Identifier, List(arg), _, _, _, _) =>
          val kind    = kindOf(arg.value)
          val accepts =
            f.leafName.toLowerCase match
              case "length" =>
                kind == "string"
              case "year" | "quarter" | "month" | "day" =>
                kind == "date"
              case "min" | "max" =>
                kind != "other"
              case _ =>
                true
          Option.when(!accepts)(s"calls ${f.leafName} with arguments that aren't known to agree")
        case _ =>
          None

    /** Hive refuses a subquery with two columns of one name */
    private def duplicateReason(n: SyntaxTreeNode): Option[String] =
      n match
        // `select *` over the join merges them in its type, but not in SQL
        case r: Relation if clearSources.contains(r.span) =>
          None
        case j: Join =>
          def columns(r: Relation) = r.relationType.fields.map(_.name.name.toLowerCase)
          Option.when(columns(j.left).intersect(columns(j.right)).nonEmpty)(
            "joins relations that share a column name"
          )
        // Without a column, the SQL would be `select *`
        case e: ExcludeColumnsFromRelation if e.relationType.fields.isEmpty =>
          Some("excludes every column")
        case r: Relation =>
          val columns = r.relationType.fields.map(_.name.name.toLowerCase)
          Option.when(columns.distinct.size != columns.size)("has two columns of one name")
        case _ =>
          None

    /**
      * Joins, with the filters and groups over them, under a select where every name has one table
      * that it can mean. No engine then sees two columns of one name
      */
    private lazy val clearSources: Set[Span] =
      def spansOf(r: Relation): List[Span] =
        r match
          case f: Filter =>
            f.span :: spansOf(f.child)
          case g: GroupBy =>
            g.span :: spansOf(g.child)
          case j: Join =>
            j.span :: (spansOf(j.left) ++ spansOf(j.right))
          case _ =>
            Nil
      def keysIn(g: GroupBy): List[Expression] = g
        .groupingKeys
        .map {
          case UnresolvedGroupingKey(_, e, _) =>
            e
          case other =>
            other
        }
      // The keys, and the conditions over the groups
      def namesOverGroups(r: Relation): List[Expression] =
        r match
          case f: Filter =>
            f.filterExpr :: namesOverGroups(f.child)
          case g: GroupBy =>
            keysIn(g)
          case _ =>
            Nil
      // `group by a.v as id` would make `b.id` look like the key
      def renamesKey(g: GroupBy): Boolean = g
        .groupingKeys
        .exists {
          case UnresolvedGroupingKey(n, e: NameExpr, _) =>
            n.nonEmpty && !n.leafName.equalsIgnoreCase(e.leafName)
          case _ =>
            true
        }
      // The conditions, keys, and tables below a select. Braces would become a subquery
      def sourceOf(r: Relation): Option[(List[(String, String)], List[Expression])] =
        r match
          case f: Filter =>
            sourceOf(f.child).map((ts, es) => (ts, f.filterExpr :: es))
          case g: GroupBy =>
            sourceOf(g.child).map((ts, es) => (ts, keysIn(g) ++ es))
          case j: Join if !nodesOf(j).exists(_.isInstanceOf[BracedRelation]) =>
            plainSource(j)
          case _ =>
            None
      // Spans are places in one file
      if models.nonEmpty then
        Set.empty
      else
        parsed
          .collect {
            case p: Project
                if !p.selectItems.exists(_.isInstanceOf[AllColumns | AllColumnsWithModifiers]) =>
              (p.child, p.selectItems)
            case a: Agg =>
              (a.child, a.aggExprs)
          }
          .flatMap { (source, items) =>
            sourceOf(source) match
              case Some((tables, es)) =>
                val scope  = Scope(tables)
                val values = items.map {
                  case c: SingleColumn =>
                    c.expr
                  case other =>
                    other
                }
                // Keys are known by their names, so in groups a name must have one table
                val inGroups =
                  keysOf(source).isEmpty ||
                    !groupsOf(source).exists(renamesKey) && {
                      val owners = (namesOverGroups(source) ++ values)
                        .flatMap(nodesOf)
                        .collect { case n: NameExpr =>
                          scope.ownerOf(n).map(n.leafName.toLowerCase -> _)
                        }
                        .flatten
                        .distinct
                      owners.map(_._1).distinct.size == owners.size
                    }
                if inGroups && (es ++ values).forall(scope.knows) then
                  spansOf(source)
                else
                  Nil
              case None =>
                Nil
          }
          .toSet
      end if

    end clearSources

    /**
      * Engines match the columns of both sides by their places. Only equal names and types make the
      * checks of a column by its name hold for both
      */
    private def setOperationReason(n: SyntaxTreeNode): Option[String] =
      def isPlain(r: Relation): Boolean =
        r match
          case b: BracedRelation =>
            isPlain(b.child)
          case _: Sort | _: Limit | _: WithQuery =>
            false
          case _ =>
            true
      n match
        case o: (Concat | Intersect | Except) =>
          val sides = o.children.map(_.relationType.fields)
          val same  =
            sides.map(_.map(f => (f.name.name.toLowerCase, f.dataType))).distinct.size == 1 &&
              sides
                .head
                .forall { f =>
                  val name = f.name.name.toLowerCase
                  // `max` has one open type for whole numbers and decimals
                  typeReason(name, f.dataType).isEmpty && kindOfName(name) != "other" && (
                    digitsOf(f.dataType).isDefined || kindOfName(name) != "number" ||
                      digitsOfNames.of(name).exists(_.distinct.size == 1)
                  )
                }
          Option.when(!same || !o.children.forall(isPlain))(
            "combines relations whose columns differ, or that have an order"
          )
        case _ =>
          None

    /** Outside an aggregate, engines read a column that isn't a key as a list, or once per row */
    private def groupReason(n: SyntaxTreeNode): Option[String] =
      def check(keys: Set[String], es: Seq[SyntaxTreeNode]): Option[String] =
        if es.exists(nestsAggregates) then
          Some("has an aggregate of an aggregate")
        else if es.flatMap(columnsOutsideAggregates).forall(keys.contains) then
          None
        else
          Some("reads a column of a group outside an aggregate")
      n match
        case a: Agg =>
          check(keysOf(a.child).getOrElse(Set.empty), a.aggExprs)
        case p: Project if keysOf(p.child).isDefined =>
          if p.selectItems.exists(_.isInstanceOf[AllColumns | AllColumnsWithModifiers]) then
            Some("reads a column of a group outside an aggregate")
          else
            check(keysOf(p.child).get, p.selectItems)
        case p: Project if p.selectItems.exists(hasAggregate) =>
          check(Set.empty, p.selectItems)
        case f: Filter if keysOf(f.child).isDefined =>
          check(keysOf(f.child).get, List(f.filterExpr))
        case r: Relation if !r.isInstanceOf[Project] =>
          if r.children
              .exists {
                case c: Relation =>
                  keysOf(c).isDefined;
                case _ =>
                  false
              }
          then
            Some("has groups without aggregates")
          else if ownExpressions(r).exists(hasAggregate) && !sortsSingleRow(r) then
            Some("has an aggregate outside agg and select")
          else
            None
        case _ =>
          None

    end groupReason

    private def sortsSingleRow(r: Relation): Boolean =
      r match
        case Sort(p: Project, keys, _, _) =>
          // An aggregate of a selected value would be over the single row
          val selected =
            p.selectItems
              .collect { case c: SingleColumn =>
                c.nameExpr.leafName.toLowerCase
              }
              .toSet
          keysOf(p.child).isEmpty && p.selectItems.exists(hasAggregate) &&
          !keys
            .filter(hasAggregate)
            .flatMap(nodesOf)
            .exists {
              case n: NameExpr =>
                selected.contains(n.leafName.toLowerCase)
              case _ =>
                false
            }
        case _ =>
          false

    /** The names of the keys, if the rows of the relation are groups */
    private def keysOf(r: LogicalPlan): Option[Set[String]] =
      r match
        case g: GroupBy =>
          Some(
            g.groupingKeys
              .map {
                case k if k.name.nonEmpty =>
                  k.name.leafName.toLowerCase
                case UnresolvedGroupingKey(_, n: NameExpr, _) =>
                  n.leafName.toLowerCase
                case _ =>
                  NameExpr.EmptyName.leafName
              }
              .toSet
          )
        case f: Filter =>
          keysOf(f.child)
        case _ =>
          None

    private def ownExpressions(r: Relation): List[SyntaxTreeNode] =
      r.childNodes.filterNot(_.isInstanceOf[Relation]).toList

    private def aggregated(n: SyntaxTreeNode): Option[List[SyntaxTreeNode]] =
      def isTable(e: Expression) =
        e match
          case i: Identifier =>
            val name = i.leafName.toLowerCase
            aliases.contains(name) || tableNames.contains(name)
          case _ =>
            false
      n match
        case FunctionApply(f: Identifier, args, _, filter, _, _)
            if aggregates.contains(f.leafName.toLowerCase) =>
          Some(args ++ filter)
        case FunctionApply(DotRef(q, f, _, _), args, _, filter, _, _)
            if aggregates.contains(f.leafName.toLowerCase) && !isTable(q) =>
          Some(q :: args ++ filter)
        case DotRef(q, f, _, _) if aggregates.contains(f.leafName.toLowerCase) && !isTable(q) =>
          Some(List(q))
        case _ =>
          None

    private def hasAggregate(n: SyntaxTreeNode): Boolean =
      n match
        case _: Relation =>
          false
        case _ =>
          aggregated(n).isDefined || n.childNodes.exists(hasAggregate)

    private def nestsAggregates(n: SyntaxTreeNode): Boolean =
      n match
        case _: Relation =>
          false
        case _ =>
          aggregated(n) match
            case Some(inputs) =>
              inputs.exists(hasAggregate)
            case None =>
              n.childNodes.exists(nestsAggregates)

    private def columnsOutsideAggregates(n: SyntaxTreeNode): List[String] =
      n match
        case _: Relation =>
          Nil
        case _ if aggregated(n).isDefined =>
          Nil
        case c: SingleColumn =>
          columnsOutsideAggregates(c.expr)
        case FunctionApply(f: Identifier, args, _, filter, _, _) =>
          (args ++ filter).flatMap(columnsOutsideAggregates)
        // A method of a column, or a column of a table
        case DotRef(q, f, _, _) if reviewedFunctions.contains(f.leafName.toLowerCase) =>
          columnsOutsideAggregates(q)
        case d: DotRef =>
          List(d.name.leafName.toLowerCase)
        case i: NameExpr =>
          List(i.leafName.toLowerCase)
        case _ =>
          n.childNodes.flatMap(columnsOutsideAggregates).toList

    private def isText(e: Expression) = operandsOf(e).map(kindOf).contains("string")

    /**
      * Trino orders text by bytes of UTF-8. The Wvlet engine does by UTF-16 units, and so does Hive
      * for some comparisons, which differs for characters outside the basic plane
      */
    private def textComparisonReason(n: SyntaxTreeNode): Option[String] =
      val compares =
        n match
          case LessThan(l, r, _) =>
            isText(l) || isText(r)
          case LessThanOrEq(l, r, _) =>
            isText(l) || isText(r)
          case GreaterThan(l, r, _) =>
            isText(l) || isText(r)
          case GreaterThanOrEq(l, r, _) =>
            isText(l) || isText(r)
          case Between(x, _, _, _) =>
            isText(x)
          case NotBetween(x, _, _, _) =>
            isText(x)
          case s: InterpolatedString if templateOf(s).trim.startsWith("between") =>
            argumentsOf(s).exists(isText)
          case _ =>
            false
      Option.when(compares)("compares the order of texts, which engines do by other units")

    /** Hive sorts text, and finds its extremes, as Trino does */
    private lazy val textOrder: List[String] =
      val extremes = typed.collect {
        case FunctionApply(f: NameExpr, args, _, _, _, _)
            if Set("min", "max").contains(f.leafName.toLowerCase) =>
          args.map(_.value)
        case s: InterpolatedString if Set("min(", "max(").exists(templateOf(s).startsWith) =>
          argumentsOf(s)
      }
      val sorts = typed.exists {
        case o: SortItem =>
          !Set("number", "date", "boolean").contains(kindOf(o.sortKey))
        case _ =>
          false
      }
      val usesExtremes = calls.contains("min") || calls.contains("max")
      Option
        .when(sorts || usesExtremes && (extremes.isEmpty || extremes.flatten.exists(isText)))(
          "orders text, which the Wvlet engine does by other units"
        )
        .toList

    /** Hive ignores some conditions on constants */
    private def constantReason(n: SyntaxTreeNode): Option[String] =
      def leaves(e: Expression): List[Expression] =
        e match
          case And(l, r, _) =>
            leaves(l) ++ leaves(r)
          case Or(l, r, _) =>
            leaves(l) ++ leaves(r)
          case Not(c, _) =>
            leaves(c)
          case ParenthesizedExpression(c, _) =>
            leaves(c)
          case other =>
            List(other)
      def readsRows(e: Expression): Boolean =
        hasAggregate(e) ||
          nodesOf(e).exists {
            case i: Identifier =>
              columnTypes.contains(i.leafName.toLowerCase)
            case _ =>
              false
          }
      n match
        case f: Filter if !leaves(f.filterExpr).forall(readsRows) =>
          Some("has a condition that reads no column")
        case _ =>
          None

    private def callReason(n: SyntaxTreeNode): Option[String] =
      n match
        case FunctionApply(DotRef(_, f, _, _), args, _, _, _, _) if !takes(f.leafName, args) =>
          Some(s"calls ${f.leafName} with arguments that aren't known to agree")
        case FunctionApply(f: Identifier, args, _, _, _, _) if !takesInSQL(f.leafName, args) =>
          Some(s"calls ${f.leafName} with arguments that aren't known to agree")
        case _ =>
          None

    /** Whether the engines agree on the method for these arguments */
    private def takes(method: String, args: List[FunctionArg]): Boolean =
      val values = args.map(_.value)
      isPlain(args) && {
        method.toLowerCase match
          case "like" =>
            values match
              case List(s: StringLiteral) =>
                !s.unquotedValue.exists(_.isSurrogate)
              case _ =>
                false
          // Hive finds an empty prefix at no position of an empty string
          case "starts_with" =>
            values match
              case List(s: StringLiteral) =>
                s.unquotedValue.nonEmpty
              case _ =>
                false
          case "extract" =>
            values match
              case List(s: StringLiteral) =>
                dateFields.contains(s.unquotedValue)
              case _ =>
                false
          case "diff_days" =>
            values match
              case List(d) =>
                isDateValue(d)
              case _ =>
                false
          case "in" | "not_in" =>
            values.nonEmpty && (
              values.forall(isPresentLiteral) ||
                values.size == 1 && values.head.isInstanceOf[SubQueryExpression]
            )
          case "between" =>
            values.nonEmpty && values.forall(isPresentLiteral)
          case _ =>
            values.isEmpty
      }

    end takes

    private def takesInSQL(function: String, args: List[FunctionArg]): Boolean =
      val name = function.toLowerCase
      args match
        case List(arg) =>
          isPlain(List(arg.copy(isDistinct = false))) &&
          (!arg.isDistinct || name == "count") &&
          (!arg.value.isInstanceOf[Attribute] || name == "count" && !arg.isDistinct)
        case _ =>
          false

    private def isPlain(args: List[FunctionArg]): Boolean = args.forall(a =>
      a.name.isEmpty && !a.isDistinct && a.orderBy.isEmpty
    )

    private def isPresentLiteral(e: Expression): Boolean =
      e match
        case _: NullLiteral =>
          false
        case _: Literal =>
          true
        case _ =>
          false

    private def isDateValue(e: Expression): Boolean =
      e match
        case n: NameExpr =>
          columnTypes.get(n.leafName.toLowerCase).contains(Set(DataType.DateType))
        case Cast(s: StringLiteral, DataType.DateType, false, _) =>
          isDate(s.unquotedValue)
        case GenericLiteral(DataType.DateType, s: StringLiteral, _) =>
          isDate(s.unquotedValue)
        case _ =>
          false

    /** Trino and Hive each refuse some other places and shapes of a subquery */
    private def subQueryReasons: List[String] =
      val filtering =
        for
          f <- parsed.collect { case f: Filter =>
            f
          }
          c       <- conjuncts(f.filterExpr)
          verdict <- subQueryOf(c, f.child)
        yield verdict
      val used = parsed.count {
        // It holds the subquery, which counts itself
        case Exists(_: SubQueryExpression, _) =>
          false
        case _: SubQueryExpression | _: InRelation | _: Exists =>
          true
        case _ =>
          false
      }
      List(
        Option.when(used != filtering.size)("has a subquery outside a plain condition of a filter"),
        Option.when(filtering.contains(false))("has a subquery that may read the columns around it")
      ).flatten

    private def conjuncts(e: Expression): List[Expression] =
      e match
        case And(l, r, _) =>
          conjuncts(l) ++ conjuncts(r)
        case ParenthesizedExpression(c, _) =>
          conjuncts(c)
        case other =>
          List(other)

    /** Whether the engines agree on the subquery that the condition over `outer` has, if any */
    private def subQueryOf(condition: Expression, outer: Relation): Option[Boolean] =
      condition match
        case InRelation(_, r, _) =>
          Some(readsOnlyItsTables(r))
        case In(_, List(q: SubQueryExpression), _) =>
          Some(readsOnlyItsTables(q.query))
        case FunctionApply(DotRef(_, f, _, _), List(arg), _, _, _, _)
            if Set("in", "not_in").contains(f.leafName.toLowerCase) =>
          arg.value match
            case q: SubQueryExpression =>
              Some(readsOnlyItsTables(q.query))
            case _ =>
              None
        case Exists(q: SubQueryExpression, _) =>
          Some(existsAgrees(q.query, outer))
        case Not(c, _) =>
          c match
            case ParenthesizedExpression(e: Exists, _) =>
              subQueryOf(e, outer)
            case e: Exists =>
              subQueryOf(e, outer)
            case _ =>
              None
        case b: (Eq | NotEq | LessThan | LessThanOrEq | GreaterThan | GreaterThanOrEq) =>
          (b.left, b.right) match
            case (_, q: SubQueryExpression) =>
              Some(valueAgrees(q.query, outer))
            case (q: SubQueryExpression, _) =>
              Some(valueAgrees(q.query, outer))
            case _ =>
              None
        case _ =>
          None

    private def existsAgrees(q: Relation, outer: Relation): Boolean =
      q match
        case b: BracedRelation =>
          existsAgrees(b.child, outer)
        case p: Project if !p.selectItems.exists(hasAggregate) =>
          joinsOuterRows(p.child, outer)
        case other =>
          joinsOuterRows(other, outer)

    /**
      * A subquery of one value: an aggregate without groups, which has a single row. Beside a row
      * without a match, it is NULL, but the count is 0, which engines that join it get wrong
      */
    private def valueAgrees(q: Relation, outer: Relation): Boolean =
      def aggregate(e: Expression): Option[String] =
        e match
          case ParenthesizedExpression(c, _) =>
            aggregate(c)
          case ArithmeticBinaryExpr(_, _: Literal, r, _) =>
            aggregate(r)
          case ArithmeticBinaryExpr(_, l, _: Literal, _) =>
            aggregate(l)
          case FunctionApply(f: Identifier, _, _, None, _, _) if aggregated(e).isDefined =>
            Some(f.leafName.toLowerCase)
          case d: DotRef if aggregated(d).isDefined =>
            Some(d.name.leafName.toLowerCase)
          case _ =>
            None
      q match
        case b: BracedRelation =>
          valueAgrees(b.child, outer)
        case s: (Project | Agg) =>
          valueOf(s).flatMap(aggregate) match
            case Some(f) =>
              plainSource(s.child).isDefined && (
                readsOnlyItsTables(s) ||
                  Set("min", "max", "sum").contains(f) &&
                  s.isInstanceOf[Project] && joinsOuterRows(s.child, outer, valueOf(s))
              )
            case None =>
              false
        case _ =>
          false

    end valueAgrees

    /** The expression of a relation with a single column */
    private def valueOf(r: Relation): Option[Expression] =
      r match
        case b: BracedRelation =>
          valueOf(b.child)
        case s: (Project | Agg) =>
          s.selectItems match
            case List(c: SingleColumn) =>
              Some(c.expr)
            case _ =>
              None
        case _ =>
          None

    /** The tables that the relation joins and the conditions it filters them by, if that is all */
    private def plainSource(r: Relation): Option[(List[(String, String)], List[Expression])] =
      r match
        case b: BracedRelation =>
          plainSource(b.child)
        case f: Filter =>
          plainSource(f.child).map((ts, cs) => (ts, cs ++ conjuncts(f.filterExpr)))
        case t: TableRef =>
          Some((List(t.name.leafName.toLowerCase -> t.name.leafName.toLowerCase), Nil))
        case AliasedRelation(t: TableRef, alias, None, _) =>
          Some((List(alias.leafName.toLowerCase -> t.name.leafName.toLowerCase), Nil))
        case Join(
              JoinType.InnerJoin | JoinType.ImplicitJoin | JoinType.CrossJoin,
              l,
              r,
              on,
              _,
              _
            ) =>
          for
            (ts, cs) <- plainSource(l)
            (us, ds) <- plainSource(r)
            joined   <-
              on match
                case JoinOn(e, _) =>
                  Some(conjuncts(e))
                case NoJoinCriteria =>
                  Some(Nil)
                case _ =>
                  None
          yield (ts ++ us, cs ++ ds ++ joined)
        case _ =>
          None

    /** The tables, by their alias and name, that the names of an expression can mean */
    private class Scope(seen: List[(String, String)]):
      private val isClear = seen.map(_._1).distinct.size == seen.size
      private val columns = seen.map { (_, table) =>
        scans
          .find(_.name.name.equalsIgnoreCase(table))
          .fold(Set.empty[String])(_.relationType.fields.map(_.name.name.toLowerCase).toSet)
      }

      /** The place of the only table that has the column */
      def ownerOf(e: Expression): Option[Int] =
        val owners =
          e match
            case i: Identifier if !computedNames.contains(i.leafName.toLowerCase) =>
              seen.indices.filter(columns(_).contains(i.leafName.toLowerCase))
            case DotRef(t: Identifier, c, _, _) =>
              seen
                .indices
                .filter(i =>
                  seen(i)._1 == t.leafName.toLowerCase &&
                    columns(i).contains(c.leafName.toLowerCase)
                )
            case _ =>
              Nil
        Option.when(isClear && owners.size == 1)(owners.head)

      /** Whether every name is a stored column that only one of the tables has */
      def knows(n: SyntaxTreeNode): Boolean =
        n match
          // Checked with the filter that has it
          case _: Relation | _: SubQueryExpression =>
            false
          // `_.count` and `count(*)`
          case DotRef(rows: Identifier, f, _, _)
              if rows.leafName == "_" && f.leafName.equalsIgnoreCase("count") =>
            true
          case _: AllColumns =>
            true
          case FunctionApply(_: Identifier, args, _, _, _, _) =>
            args.forall(knows)
          case FunctionApply(d: DotRef, args, _, _, _, _) =>
            knows(d.qualifier) && args.forall(knows)
          case d: DotRef if ownerOf(d).isEmpty =>
            (reviewedFunctions ++ aggregates).contains(d.name.leafName.toLowerCase) &&
            knows(d.qualifier)
          case e: NameExpr =>
            ownerOf(e).isDefined
          case e =>
            e.childNodes.forall(knows)

    end Scope

    /**
      * Whether the rows of the subquery are its tables joined to the row around it by an equality,
      * where every name is a stored column of one of the tables that it sees
      *
      * @param value
      *   what a scalar subquery returns. The Wvlet engine runs it only when nothing but equalities
      *   read the row around it
      */
    private def joinsOuterRows(
        q: Relation,
        outer: Relation,
        value: Option[Expression] = None
    ): Boolean =
      // The Wvlet engine looks for the row around it only in the top filter
      def split(r: Relation): Option[(List[(String, String)], List[Expression], List[Expression])] =
        r match
          case b: BracedRelation =>
            split(b.child)
          case f: Filter =>
            plainSource(f.child).map((ts, below) => (ts, conjuncts(f.filterExpr), below))
          case _ =>
            None
      (split(q), plainSource(outer)) match
        case (Some((inner, conditions, below)), Some((around, _))) =>
          val scope                                           = Scope(inner ++ around)
          def reads(e: Expression, isOuter: Boolean): Boolean = nodesOf(e).exists {
            case n: NameExpr =>
              scope.ownerOf(n).exists(o => (o >= inner.size) == isOuter)
            case _ =>
              false
          }
          def joins(condition: Expression): Boolean =
            condition match
              case Eq(l, r, _) =>
                scope
                  .ownerOf(l)
                  .zip(scope.ownerOf(r))
                  .exists((a, b) => (a < inner.size) != (b < inner.size))
              case _ =>
                false
          val others = conditions.filterNot(joins).filter(reads(_, isOuter = true))
          (conditions ++ below ++ value).forall(scope.knows) && conditions.exists(joins) &&
          !(below ++ value).exists(reads(_, isOuter = true)) &&
          others.forall(reads(_, isOuter = false)) &&
          (value.isEmpty || others.isEmpty)
        case _ =>
          false
      end match

    end joinsOuterRows

    private def readsOnlyItsTables(q: Relation): Boolean =
      // A nested subquery is checked with the filter that has it. Its tables aren't in scope here
      def ownNodes(n: SyntaxTreeNode): Iterator[SyntaxTreeNode] =
        n match
          case r: InRelation =>
            ownNodes(r.a)
          case _: SubQueryExpression =>
            Iterator.empty
          case _ =>
            Iterator.single(n) ++ n.childNodes.iterator.flatMap(ownNodes)
      val nodes  = ownNodes(q).toList
      val tables = nodes.collect { case t: TableRef =>
        t.name.leafName.toLowerCase
      }
      val read    = scans.filter(s => tables.contains(s.name.name.toLowerCase))
      val aliases = nodes.collect { case a: AliasedRelation =>
        a.alias.leafName.toLowerCase
      }
      // With an alias, the name of the table is the one of a table around the subquery
      val aliased = nodes.collect { case AliasedRelation(t: TableRef, _, _, _) =>
        t
      }
      val qualifiers =
        nodes
          .collect {
            case t: TableRef if !aliased.exists(_ eq t) =>
              t.name.leafName.toLowerCase
          }
          .toSet ++ aliases ++
          read.flatMap(s => s.name.catalog.toList ++ s.name.schema).map(_.toLowerCase)
      // Names that give or call something instead of reading a column
      val notRead = nodes.flatMap {
        case t: TableRef =>
          nodesOf(t.name).toList
        case c: SingleColumn if !isColumn(c.expr, c.nameExpr.leafName) =>
          List(c.nameExpr)
        case FunctionApply(f: Identifier, _, _, _, _, _) =>
          List(f)
        case DotRef(_, f, _, _) =>
          List(f)
        case _ =>
          Nil
      }
      val known =
        read.flatMap(_.relationType.fields).map(_.name.name.toLowerCase).toSet ++ qualifiers ++
          unnamed.map(_.toLowerCase)
      // A column that an inner select drops can only be one of the row around the subquery
      def dropsColumns(r: SyntaxTreeNode): Boolean = ownNodes(r).exists {
        case _: Project | _: Agg | _: ExcludeColumnsFromRelation | _: RenameColumnsFromRelation =>
          true
        case _ =>
          false
      }
      val readsLess = nodes.exists {
        case r: (Filter | GroupBy | Project | Agg | Join | AddColumnsToRelation) =>
          r.children.exists(dropsColumns)
        case _ =>
          false
      }
      !readsLess && tables.forall(t => read.exists(_.name.name.equalsIgnoreCase(t))) &&
      nodes.forall {
        case n: NameExpr if notRead.exists(_ eq n) =>
          true
        case d: DotRef =>
          val name = d.name.leafName.toLowerCase
          reviewedFunctions.contains(name) ||
          known.contains(name) && (
            d.qualifier match
              case q: Identifier =>
                qualifiers.contains(q.leafName.toLowerCase)
              case _ =>
                true
          )
        case n: NameExpr =>
          known.contains(n.leafName.toLowerCase)
        case _ =>
          true
      }

    end readsOnlyItsTables

    /**
      * Engines read an alias of the select list in HAVING, GROUP BY, and the expressions of ORDER
      * BY differently
      */
    private def aliasReasons: List[String] =
      def namesAlias(e: SyntaxTreeNode): Boolean = nodesOf(e).exists {
        case n: NameExpr =>
          computedNames.contains(n.leafName.toLowerCase)
        case _ =>
          false
      }
      Option
        .when(
          readsSQL &&
            parsed.exists {
              case f: Filter =>
                namesAlias(f.filterExpr)
              case k: UnresolvedGroupingKey =>
                namesAlias(k.child)
              case o: SortItem if !o.sortKey.isInstanceOf[Identifier] =>
                namesAlias(o.sortKey)
              case _ =>
                false
            }
        )("filters, groups, or sorts in SQL by an alias")
        .toList

    private def firstTypeOf(r: Relation): Option[DataType] =
      r.relationType.fields match
        case List(f) =>
          Some(f.dataType)
        case _ =>
          None

    private def kindOf(e: Expression): String =
      e match
        case _: NullLiteral =>
          "generic"
        case ParenthesizedExpression(c, _) =>
          kindOf(c)
        case ListExpr(es, _) =>
          es.map(kindOf).distinct match
            case List(k) =>
              k
            case _ =>
              "other"
        case q: SubQueryExpression =>
          firstTypeOf(q.query).fold("other")(kindOf) match
            case "other" =>
              valueOf(q.query).fold("other")(kindOf)
            case known =>
              known
        case _ =>
          kindOf(typeOf(e)) match
            case "other" =>
              kindOfOpen(e)
            case known =>
              known

    /** The kind of a value whose type the typer leaves open, such as a sum */
    private def kindOfOpen(e: Expression): String =
      val isOpen =
        typeOf(e) match
          case DataType.GenericType(a, Nil) =>
            a.name == "A"
          case t =>
            !t.isResolved
      e match
        case k: UnresolvedGroupingKey =>
          kindOf(k.child)
        case n: NameExpr if isOpen =>
          kindOfName(n.leafName)
        case _ if digitsOf(e).isDefined =>
          "number"
        case Extreme(x) =>
          kindOf(x)
        case _ =>
          "other"

    private def kindOfName(name: String): String =
      kindsOfNames.of(name).map(_.distinct) match
        case Some(List(k)) =>
          k
        case _ =>
          "other"

    /** The argument of `min` or `max`, called or inlined */
    private object Extreme:
      def unapply(e: Expression): Option[Expression] = argumentOf(e, Set("min", "max"))

    private def argumentOf(e: Expression, functions: Set[String]): Option[Expression] =
      e match
        case FunctionApply(n: NameExpr, List(arg), None, _, _, _)
            if functions.contains(n.leafName.toLowerCase) =>
          Some(arg.value)
        case s: InterpolatedString if functions.exists(f => templateOf(s) == s"${f}(") =>
          argumentsOf(s) match
            case List(x) =>
              Some(x)
            case _ =>
              None
        case _ =>
          None

    private def kindOf(t: DataType): String =
      t match
        case DataType.IntType | DataType.LongType | _: DataType.DecimalType =>
          "number"
        case DataType.StringType | _: DataType.VarcharType =>
          "string"
        case DataType.DateType =>
          "date"
        case DataType.BooleanType =>
          "boolean"
        case _ =>
          "other"

    // Under an aggregation, a column is typed as the values of its group
    private def typeOf(e: Expression): DataType =
      e.dataType match
        case DataType.ArrayType(t) if e.isInstanceOf[NameExpr] =>
          t
        case t =>
          t

    /** Past 38 digits an engine fails or drops digits of the scale */
    private def decimalReason(n: SyntaxTreeNode): Option[String] =
      n match
        case a: ArithmeticBinaryExpr if !isWholeNumber(a) && digitsOf(a).forall(_.precision > 38) =>
          Some("computes a decimal that may have more than 38 digits")
        case _ =>
          None

    /** The digits of the values that the query sums, None for what isn't a known number */
    private lazy val summed: List[Option[Digits]] = typed.collect {
      case FunctionApply(n: NameExpr, List(arg), _, _, _, _)
          if n.leafName.equalsIgnoreCase("sum") =>
        digitsOf(arg.value)
      case s: InterpolatedString if templateOf(s).startsWith("sum(") =>
        argumentsOf(s) match
          case List(e) =>
            digitsOf(e)
          case _ =>
            None
    }

    /** Hive makes the sum of a string a float, and other engines refuse it */
    private def sumReasons: List[String] =
      // Each call of the text must be one that `summed` has seen
      val called = parsed.count {
        case FunctionApply(f: Identifier, _, _, _, _, _) =>
          f.leafName.equalsIgnoreCase("sum")
        case d: DotRef =>
          d.leafName.equalsIgnoreCase("sum")
        case _ =>
          false
      }
      Option
        .when(
          calls.contains("sum") &&
            (summed.isEmpty || summed.size < called || summed.exists(!_.exists(_.precision <= 38)))
        )("has a sum of something but known numbers")
        .toList

    /** The SQL of an inlined stdlib function up to its first argument */
    private def templateOf(s: InterpolatedString): String = s
      .parts
      .collectFirst {
        case p: StringPart if p.value.nonEmpty =>
          p.value.toLowerCase
      }
      .getOrElse("")

    private def argumentsOf(s: InterpolatedString): List[Expression] = s
      .parts
      .filterNot(_.isInstanceOf[StringPart])
      .flatMap {
        // The values of `in` and `not_in`
        case l: ListExpr =>
          l.exprs
        case e =>
          List(e)
      }
      .map {
        case a: FunctionArg =>
          a.value
        case e =>
          e
      }

    private def isWholeNumber(e: Expression): Boolean =
      e match
        case ArithmeticBinaryExpr(_, l, r, _) =>
          isWholeNumber(l) && isWholeNumber(r)
        case ParenthesizedExpression(c, _) =>
          isWholeNumber(c)
        case _ =>
          Set(DataType.IntType, DataType.LongType).contains(typeOf(e))

    /**
      * The most digits, and the scale, that a value may have
      *
      * @param isWhole
      *   whether it may be of a whole-number type, which wraps on Hive
      * @param mayBeDecimal
      *   whether it may be a decimal. Both hold for a branch of a whole number and a decimal
      */
    private case class Digits(precision: Int, scale: Int, isWhole: Boolean, mayBeDecimal: Boolean):
      /** The digits of its type beside a decimal, where Hive cuts the scale of a wider type */
      def asDecimal: Digits =
        val whole = precision - scale
        if !isWhole then
          this
        else if whole <= 10 then
          copy(precision = 10 + scale)
        else
          copy(precision = whole.max(19) + scale)

    private def widest(all: List[Digits]): Option[Digits] =
      Option.when(all.nonEmpty) {
        val scale = all.map(_.scale).max
        Digits(
          all.map(d => d.precision - d.scale).max + scale,
          scale,
          isWhole = all.exists(_.isWhole),
          mayBeDecimal = all.exists(_.mayBeDecimal)
        )
      }

    /** The digits of the type that the values are brought to */
    private def mostDigits(es: List[Expression]): Option[Digits] =
      val digits = es.map(digitsOf(_))
      if digits.exists(_.isEmpty) then
        None
      else if digits.flatten.forall(_.isWhole) then
        widest(digits.flatten)
      else
        widest(digits.flatten.map(_.asDecimal))

    private def digitsOf(t: DataType): Option[Digits] =
      t match
        case DataType.DecimalType(p: DataType.IntConstant, s: DataType.IntConstant) =>
          Some(Digits(p.value, s.value, isWhole = false, mayBeDecimal = true))
        case DataType.IntType =>
          Some(Digits(10, 0, isWhole = true, mayBeDecimal = false))
        case DataType.LongType =>
          Some(Digits(19, 0, isWhole = true, mayBeDecimal = false))
        case _ =>
          None

    /**
      * The most digits that an engine gives the value, if they are known. The typer gives a sum the
      * digits of its input, so its types count only for stored columns
      */
    private def digitsOf(e: Expression): Option[Digits] =
      e match
        case ParenthesizedExpression(c, _) =>
          digitsOf(c)
        case k: UnresolvedGroupingKey =>
          digitsOf(k.child)
        case i: IfExpr =>
          mostDigits(List(i.onTrue, i.onFalse).filterNot(isNull))
        case c: CaseExpr =>
          mostDigits((c.whenClauses.map(_.result) ++ c.elseClause).filterNot(isNull))
        case l: LongLiteral =>
          val digits =
            if l.integerType == DataType.LongType then
              19
            else
              l.value.toString.length
          Some(Digits(digits, 0, isWhole = true, mayBeDecimal = false))
        case d: DecimalLiteral if literalDigits(d) <= 38 =>
          Some(
            Digits(
              literalDigits(d),
              d.value.dropWhile(_ != '.').drop(1).length,
              isWhole = false,
              mayBeDecimal = true
            )
          )
        case ArithmeticBinaryExpr(op, l, r, _) =>
          for
            x <- digitsOf(l)
            y <- digitsOf(r)
            isWhole = x.isWhole && y.isWhole
            a       =
              if isWhole then
                x
              else
                x.asDecimal
            b =
              if isWhole then
                y
              else
                y.asDecimal
            digits <-
              op match
                case BinaryExprType.Multiply =>
                  Some(
                    Digits(
                      a.precision + b.precision + 1,
                      a.scale + b.scale,
                      isWhole,
                      a.mayBeDecimal || b.mayBeDecimal
                    )
                  )
                case BinaryExprType.Add | BinaryExprType.Subtract =>
                  widest(List(a, b)).map(d =>
                    d.copy(precision = d.precision + 1, isWhole = isWhole)
                  )
                case _ =>
                  None
            // Products of products would pass the largest Int
            if digits.precision <= 1000
          yield digits
        case q: SubQueryExpression =>
          valueOf(q.query).flatMap(digitsOf(_))
        case Extreme(x) =>
          digitsOf(x)
        case Sum(x) =>
          digitsOf(x).map(d => d.copy(precision = d.precision + 10))
        case n: NameExpr =>
          digitsOfNames.of(n.leafName).flatMap(widest)
        case _ =>
          None

    private object Sum:
      def unapply(e: Expression): Option[Expression] = argumentOf(e, Set("sum"))

    private def isNull(e: Expression): Boolean =
      e match
        case _: NullLiteral =>
          true
        case ParenthesizedExpression(c, _) =>
          isNull(c)
        case _ =>
          false

    /**
      * Hive wraps a whole number that is too large. The other engines fail, but not for the same
      * rows, since they evaluate the sides of `and` and the branches of a case in other orders
      */
    private def overflowReason(n: SyntaxTreeNode): Option[String] =
      n match
        case a @ ArithmeticBinaryExpr(
              BinaryExprType.Add | BinaryExprType.Subtract | BinaryExprType.Multiply,
              _,
              _,
              _
            )
            if (isWholeNumber(a) || digitsOf(a).exists(_.isWhole)) &&
              digitsOf(a).forall(_.precision > 9) =>
          Some("computes a whole number that may be too large for its type")
        case _ =>
          None

    private def largeSumReasons: List[String] =
      Option
        .when(summed.flatten.exists(d => d.isWhole && d.precision > 10))(
          "sums whole numbers, whose sum may be too large for its type"
        )
        .toList

    /** Trino fails to compare a part of a date with a number that no date has */
    private def datePartReasons: List[String] =
      val readsPart = calls.intersect(dateFields + "extract").nonEmpty
      val isLarge   = parsed.exists {
        case l: LongLiteral =>
          l.value.abs > 9999
        case _ =>
          false
      }
      Option
        .when(readsPart && isLarge)("has a part of a date beside a number of more than 4 digits")
        .toList

    /** An engine may drop the order of a subquery */
    private def orderReason(n: SyntaxTreeNode): Option[String] =
      def isOrdered(r: SyntaxTreeNode): Boolean =
        r match
          case _: Sort =>
            true
          case l: Limit =>
            isOrdered(l.child)
          case _ =>
            false
      n match
        case _: Query | _: Limit | _: WithQuery =>
          None
        case r: Relation if r.children.exists(isOrdered) =>
          Some("goes on after it orders its rows")
        case _ =>
          None

    // A sum gets 10 digits more
    private lazy val wraps: List[String] =
      Option
        .when(summed.flatten.exists(_.precision > 28))(
          "has a sum that may pass 38 digits, which is NULL on Hive and fails elsewhere"
        )
        .toList

    /** The connector of Hive returns a small decimal of more than 6 fraction digits as 1E-7 */
    private lazy val longFractions: List[String] =
      val isLong =
        readTypes.exists {
          case (_, DataType.DecimalType(_, s: DataType.IntConstant)) =>
            s.value > 6
          case _ =>
            false
        } ||
          typed.exists {
            case e: (ArithmeticBinaryExpr | DecimalLiteral) =>
              digitsOf(e).exists(_.scale > 6)
            case _ =>
              false
          }
      Option
        .when(isLong)("has decimals of more than 6 fraction digits, which Hive writes differently")
        .toList

    /**
      * Hive holds some decimals of up to 18 digits in another form, and fails to compare the two
      * forms. The form of a computed decimal doesn't follow from its type, so only stored columns
      * of one type are known to share it
      */
    private lazy val mixedDecimals: List[String] =
      def isLiteral(e: Expression): Boolean =
        e match
          case ParenthesizedExpression(c, _) =>
            isLiteral(c)
          case _ =>
            e.isInstanceOf[Literal]
      def storedType(e: Expression): Option[DataType] =
        e match
          case n: NameExpr if !computedNames.contains(n.leafName.toLowerCase) =>
            storedTypes.getOrElse(n.leafName.toLowerCase, Set.empty).toList match
              case List(t) =>
                Some(t)
              case _ =>
                None
          case _ =>
            None
      def mixes(es: Expression*): Boolean =
        val operands = es.toList.flatMap(operandsOf).filterNot(isLiteral)
        val types    = operands.map(storedType)
        operands.size > 1 && operands.flatMap(digitsOf(_)).exists(_.mayBeDecimal) &&
        (types.exists(_.isEmpty) || types.distinct.size > 1)
      val found = typed.exists {
        case Between(x, a, b, _) =>
          mixes(x, a, b)
        case NotBetween(x, a, b, _) =>
          mixes(x, a, b)
        case In(x, list, _) =>
          mixes((x :: list)*)
        case NotIn(x, list, _) =>
          mixes((x :: list)*)
        case s: InterpolatedString
            if Set("in", "not in", "between").exists(o => templateOf(s).trim.startsWith(o)) =>
          mixes(argumentsOf(s)*)
        case i: IfExpr =>
          mixes(i.onTrue, i.onFalse)
        case c: CaseExpr =>
          mixes((c.whenClauses.map(_.result) ++ c.elseClause)*)
        case b: (Eq | NotEq | LessThan | LessThanOrEq | GreaterThan | GreaterThanOrEq) =>
          mixes(b.left, b.right)
        case InRelation(x, r, _) =>
          (digitsOf(x).toList ++ r.relationType.fields.flatMap(f => digitsOf(f.dataType))).exists(
            !_.isWhole
          )
        case _ =>
          false
      }
      Option
        .when(found)("compares decimals that Hive may hold in different forms, which fails")
        .toList

    end mixedDecimals

    /** An order by such a name reads the column of the input in the SQL for Hive, which fails */
    private lazy val hiddenColumns: List[String] =
      def isHidden(items: List[Attribute], input: Relation): Boolean =
        val columns = input.relationType.fields.map(_.name.name.toLowerCase).toSet
        definitionsIn(items).exists((n, _) => columns.contains(n))
      val hides = typed.exists {
        case s: (Project | Agg) if groupsOf(s.child).isDefined =>
          groupsOf(s.child).exists(g => isHidden(s.selectItems, g.child))
        case a: Agg =>
          isHidden(a.selectItems, a.child)
        case _ =>
          false
      }
      Option.when(hides)("names a value of a group like a column of its input").toList

    private lazy val readsSQL: Boolean = (
      unit ::
        units.filter { u =>
          nodesOf(u.unresolvedPlan).exists {
            case m: ModelDef =>
              models.contains(m.name.name)
            case _ =>
              false
          }
        }
    ).exists(_.isSQL)

    // SQL text keeps the engine's own order of NULLs
    private lazy val sqlOrder: List[String] =
      Option
        .when(
          readsSQL &&
            parsed.exists {
              case s: SortItem =>
                s.nullOrdering.isEmpty
              case _ =>
                false
            }
        )("sorts in SQL without saying where NULLs go")
        .toList

    private def volatileReasons(nodes: List[SyntaxTreeNode]): List[String] =
      nodes
        .collect { case e: Expression =>
          IncrementalSources.volatileCall(e).map(c => s"calls ${c}, whose value changes")
        }
        .flatten

    def reasonsAgainst(to: ConnectorConfig): List[String] =
      val shares =
        if groupOf(origin).isDefined && groupOf(origin) == groupOf(to) then
          Nil
        else
          List(s"${to.name} isn't declared to share the tables of ${origin.name}")
      val functions =
        val agreed = agreedFunctions(origin.dbType).intersect(agreedFunctions(to.dbType))
        (calls -- agreed).toList.sorted.map(f => s"calls ${f}, which isn't known to agree")
      val schema =
        if scans.exists(_.name.schema.isEmpty) && origin.connectionSchema != to.connectionSchema
        then
          List(s"names a table without a schema, and ${to.name} has another default")
        else
          Nil
      val dialect = List(origin, to)
        .map(_.dbType)
        .filterNot(comparedEngines.contains)
        .distinct
        .map(t => s"the results of ${t} haven't been compared")
      val catalog =
        val named = parsed.exists {
          case t: TableRef =>
            t.name.nameParts.size > 2
          case _ =>
            false
        }
        Option
          .when(named && catalogOf(origin) != catalogOf(to))(
            s"names a catalog, and ${to.name} has the tables in another"
          )
          .toList
      val hive =
        if List(origin, to).exists(_.dbType == DBType.Hive) then
          wraps ++ sqlOrder ++ longFractions ++ hiddenColumns ++ mixedDecimals
        else
          Nil
      val wvlet =
        if List(origin, to).exists(_.dbType == DBType.Wvlet) then
          textOrder
        else
          Nil
      (
        shares ++ dialect ++ anywhere ++ functions ++ schema ++ catalog ++ hive ++ wvlet ++
          accessReasons(to)
      ).distinct

    end reasonsAgainst

    private def accessReasons(to: ConnectorConfig): List[String] =
      val g = ctx.global
      if !g.isAccessControlled then
        Nil
      else
        def may(o: SecurableObject, p: Privilege) = g.accessControl.check(g.principal, o, p)
        val tables                                = scans.map { t =>
          AccessCheck.qualify(t.name) match
            case SecurableObject.Table(_, s, n) =>
              SecurableObject.table(catalogOf(to), s, n)
            case other =>
              other
        }
        Option
          .when(!may(SecurableObject.connection(to.name), Privilege.usage))(
            s"the user may not use ${to.name}"
          )
          .toList ++
          tables
            .filterNot(may(_, Privilege.read))
            .map(t => s"the user may not read ${t.fullName} on ${to.name}")

  end QueryFacts

  /** What the parsed query has beyond the syntax whose meaning the engines share */
  private def syntaxReason(n: SyntaxTreeNode): Option[String] =
    n match
      case _: RawSQL =>
        Some("runs raw SQL")
      case _: FileRef | _: FileScan =>
        Some("reads a file")
      case j: Join if j.asof =>
        Some("has an as-of join")
      case f: FunctionApply if f.window.isDefined =>
        Some("has a window function")
      case FunctionApply(n: Identifier, _, _, _, _, _)
          if !sqlFunctions.contains(n.leafName.toLowerCase) =>
        Some(s"calls ${n.leafName}, which isn't known to agree")
      case a: AliasedRelation if a.columnNames.isDefined =>
        Some("names the columns of a relation in its alias")
      // Hive replaces it, also in quotes
      case s: StringLiteral if s.unquotedValue.contains("${") =>
        Some("has a ${ in a string")
      case Join(JoinType.FullOuterJoin, _, _, _, _, _) =>
        Some("has a full join")
      case a: AllColumnsWithModifiers if a.renames.nonEmpty || a.replaces.nonEmpty =>
        Some("renames or replaces columns of *")
      case d: DecimalLiteral if literalDigits(d) > 38 =>
        Some("has a number that isn't a decimal of at most 38 digits")
      case _: JoinUsing | _: NaturalJoin =>
        Some("joins by the names of columns")
      case c: CaseExpr if c.target.isDefined =>
        Some("has a case that compares a value")
      case _: Query | _: Join | _: TableRef | _: AliasedRelation | _: BracedRelation | _: Filter |
          _: Project | _: AddColumnsToRelation | _: ExcludeColumnsFromRelation |
          _: RenameColumnsFromRelation | _: GroupBy | _: Agg | _: Sort | _: Limit | _: Distinct |
          _: WithQuery | _: Concat | Intersect(_, _, true, _) | Except(_, _, true, _) =>
        None
      case _: NameExpr | _: Attribute | _: FunctionApply | _: FunctionArg | _: SortItem |
          _: JoinCriteria | _: UnresolvedGroupingKey | _: ParenthesizedExpression | _: And | _: Or |
          _: Not | _: IsNull | _: IsNotNull | _: Eq | _: NotEq | _: LessThan | _: LessThanOrEq |
          _: GreaterThan | _: GreaterThanOrEq | _: Between | _: NotBetween | _: In | _: NotIn |
          _: InRelation | _: Exists | _: CaseExpr | _: WhenClause | _: IfExpr | _: ListExpr |
          _: SubQueryExpression =>
        None
      case Cast(s: StringLiteral, DataType.DateType, false, _) if isDate(s.unquotedValue) =>
        None
      case GenericLiteral(DataType.DateType, s: StringLiteral, _) if isDate(s.unquotedValue) =>
        None
      case Like(_, pattern, escape, _) =>
        likeReason(pattern, escape)
      case NotLike(_, pattern, escape, _) =>
        likeReason(pattern, escape)
      case s: StringLiteral if s.unquotedValue.contains('\\') =>
        Some("has a backslash in a string")
      case _: StringLiteral | _: LongLiteral | _: DecimalLiteral | _: TrueLiteral |
          _: FalseLiteral | _: NullLiteral =>
        None
      case ArithmeticBinaryExpr(op, _, _, _) =>
        op match
          case BinaryExprType.Add | BinaryExprType.Subtract | BinaryExprType.Multiply =>
            None
          case _ =>
            Some(s"has the operator ${op.expr}, whose result differs")
      case other =>
        Some(s"has ${other.getClass.getSimpleName}, which isn't known to agree")

  // Engines read other forms of a date, and dates that don't exist, differently. Before 1583 they
  // also use different calendars
  private def isDate(s: String): Boolean =
    s.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}") && {
      val Array(y, m, d) = s.split('-').map(_.toInt)
      val isLeap         = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0)
      val days           =
        m match
          case 2 =>
            if isLeap then
              29
            else
              28
          case 4 | 6 | 9 | 11 =>
            30
          case _ =>
            31
      y >= 1583 && m >= 1 && m <= 12 && d >= 1 && d <= days
    }

  /** The digits of a literal like 1.50, and too many of them for another form */
  private def literalDigits(d: DecimalLiteral): Int =
    if d.value.matches("[0-9]*[.]?[0-9]*") then
      d.value.count(_.isDigit)
    else
      Int.MaxValue

  private def likeReason(pattern: Expression, escape: Option[Expression]): Option[String] =
    pattern match
      // Patterns with characters outside the basic plane haven't been compared between engines
      case s: StringLiteral if escape.isEmpty && !s.unquotedValue.exists(_.isSurrogate) =>
        None
      case _ =>
        Some("has a like pattern that isn't a literal, or an escape")

end EngineEligibility
