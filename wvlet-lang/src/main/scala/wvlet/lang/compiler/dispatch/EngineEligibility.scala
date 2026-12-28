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

    /** The columns of the tables whose names no part of the query gives to another value */
    private val storedColumns: Set[String] =
      val computed = parsed.collect {
        case c: SingleColumn if c.nameExpr.nonEmpty && !isColumn(c.expr, c.nameExpr.leafName) =>
          c.nameExpr.leafName.toLowerCase
      }
      val renamed = parsed.exists {
        case _: RenameColumnsFromRelation =>
          true
        case a: AliasedRelation =>
          a.columnNames.isDefined
        case _ =>
          false
      }
      if renamed then
        Set.empty
      else
        scans.flatMap(_.relationType.fields).map(_.name.name.toLowerCase).toSet -- computed

    private def isColumn(e: Expression, name: String): Boolean =
      e match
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
            if ctx
              .findSymbolByName(Name.termName(m.name.name))
              .exists(ctx.global.builtModelOf(m, _).isDefined) =>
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
      if t.pin.isDefined then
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
        case other =>
          Some(s"reads ${name} of type ${other}")

    private def limitReason(n: SyntaxTreeNode): Option[String] =
      n match
        case Limit(s: Sort, _, _) if !s.readsInput && sortsEveryColumn(s) =>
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

    /** Trino refuses to compare a string with a number, and Hive casts one of them */
    private def comparisonReason(n: SyntaxTreeNode): Option[String] =
      def compared(es: Expression*): Option[String] =
        val kinds = es.map(kindOf).distinct.filterNot(_ == "generic")
        Option.when(kinds.size > 1 || kinds.contains("other"))(
          "compares values of different or unknown types"
        )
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
        case InRelation(x, r, _) if !firstTypeOf(r).exists(t => kindOf(t) == kindOf(x)) =>
          compared(NullLiteral(x.span), x).orElse(
            Some("compares values of different or unknown types")
          )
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
          firstTypeOf(q.query).fold("other")(kindOf)
        case _ =>
          kindOf(typeOf(e))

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
        case a: ArithmeticBinaryExpr if !isWholeNumber(a) && digitsOf(a).forall(_._1 > 38) =>
          Some("computes a decimal that may have more than 38 digits")
        case _ =>
          None

    /** The digits of the values that the query sums, None for what isn't a known number */
    private lazy val summed: List[Option[Int]] = typed.collect {
      case FunctionApply(n: NameExpr, List(arg), _, _, _, _)
          if n.leafName.equalsIgnoreCase("sum") =>
        digitsOf(arg.value).map(_._1)
      case s: InterpolatedString if templateOf(s).startsWith("sum(") =>
        argumentsOf(s) match
          case List(e) =>
            digitsOf(e).map(_._1)
          case _ =>
            None
    }

    /** Hive makes the sum of a string a float, and other engines refuse it */
    private def sumReasons: List[String] =
      Option
        .when(calls.contains("sum") && (summed.isEmpty || summed.exists(!_.exists(_ <= 38))))(
          "has a sum of something but stored numbers"
        )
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

    private def isWholeNumber(e: Expression): Boolean =
      e match
        case ArithmeticBinaryExpr(_, l, r, _) =>
          isWholeNumber(l) && isWholeNumber(r)
        case ParenthesizedExpression(c, _) =>
          isWholeNumber(c)
        case _ =>
          Set(DataType.IntType, DataType.LongType).contains(typeOf(e))

    private def mostDigits(es: List[Expression]): Option[(Int, Int)] =
      val digits = es.map(digitsOf)
      Option.when(digits.nonEmpty && digits.forall(_.isDefined)) {
        val known = digits.flatten
        val scale = known.map(_._2).max
        (known.map((p, s) => p - s).max + scale, scale)
      }

    /** The most digits, and the scale, that an engine gives the value, if they are known */
    private def digitsOf(e: Expression): Option[(Int, Int)] =
      e match
        case ParenthesizedExpression(c, _) =>
          digitsOf(c)
        case i: IfExpr =>
          mostDigits(List(i.onTrue, i.onFalse))
        case c: CaseExpr =>
          mostDigits(c.whenClauses.map(_.result) ++ c.elseClause)
        case l: LongLiteral =>
          Some((l.value.toString.length, 0))
        case ArithmeticBinaryExpr(op, l, r, _) =>
          for
            (p1, s1) <- digitsOf(l)
            (p2, s2) <- digitsOf(r)
            digits   <-
              op match
                case BinaryExprType.Multiply =>
                  Some((p1 + p2 + 1, s1 + s2))
                case BinaryExprType.Add | BinaryExprType.Subtract =>
                  val scale = s1.max(s2)
                  Some(((p1 - s1).max(p2 - s2) + scale + 1, scale))
                case _ =>
                  None
          yield digits
        // The typer gives a sum the digits of its input, so only stored columns are known
        case n: NameExpr if storedColumns.contains(n.leafName.toLowerCase) =>
          typeOf(e) match
            case DataType.DecimalType(p: DataType.IntConstant, s: DataType.IntConstant) =>
              Some((p.value, s.value))
            case DataType.IntType =>
              Some((10, 0))
            case DataType.LongType =>
              Some((19, 0))
            case _ =>
              None
        case _ =>
          None

    /** Hive wraps a whole number that is too large, where the other engines fail */
    private lazy val wraps: List[String] =
      val computes = typed.exists {
        case a @ ArithmeticBinaryExpr(
              BinaryExprType.Add | BinaryExprType.Subtract | BinaryExprType.Multiply,
              _,
              _,
              _
            ) =>
          isWholeNumber(a) && digitsOf(a).forall(_._1 > 9)
        case _ =>
          false
      }
      val sums = calls.contains("sum") && readTypes.exists(_._2 == DataType.LongType)
      List(
        Option.when(computes || sums)(
          "computes a whole number, which wraps on Hive when it is too large"
        ),
        // A sum gets 10 digits more
        Option.when(summed.flatten.exists(_ > 28))(
          "has a sum that may pass 38 digits, which is NULL on Hive and fails elsewhere"
        )
      ).flatten

    // SQL text keeps the engine's own order of NULLs
    private lazy val sqlOrder: List[String] =
      val sources =
        unit ::
          units.filter { u =>
            nodesOf(u.unresolvedPlan).exists {
              case m: ModelDef =>
                models.contains(m.name.name)
              case _ =>
                false
            }
          }
      Option
        .when(
          sources.exists(_.isSQL) &&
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
      val dialect =
        if Set(DBType.Wvlet, DBType.Trino, DBType.Hive).contains(to.dbType) then
          Nil
        else
          List(s"the results of ${to.dbType} haven't been compared")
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
          wraps ++ sqlOrder
        else
          Nil
      (shares ++ dialect ++ anywhere ++ functions ++ schema ++ catalog ++ hive ++ accessReasons(to))
        .distinct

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
      case FunctionApply(DotRef(_, n, _, _), args, _, _, _, _) if !takes(n.leafName, args) =>
        Some(s"calls ${n.leafName} with arguments that aren't known to agree")
      case _: JoinUsing | _: NaturalJoin =>
        Some("joins by the names of columns")
      case c: CaseExpr if c.target.isDefined =>
        Some("has a case that compares a value")
      case _: Query | _: Join | _: TableRef | _: AliasedRelation | _: BracedRelation | _: Filter |
          _: Project | _: AddColumnsToRelation | _: ExcludeColumnsFromRelation |
          _: RenameColumnsFromRelation | _: GroupBy | _: Agg | _: Sort | _: Limit | _: Distinct |
          _: WithQuery =>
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

  /** Whether the engines agree on the method for these arguments */
  private def takes(method: String, args: List[FunctionArg]): Boolean =
    val values = args.map(_.value)
    method.toLowerCase match
      case "like" =>
        values match
          case List(_: StringLiteral) =>
            true
          case _ =>
            false
      case "extract" =>
        values match
          case List(s: StringLiteral) =>
            dateFields.contains(s.unquotedValue)
          case _ =>
            false
      case "in" | "not_in" | "between" =>
        values.forall {
          case _: NullLiteral =>
            false
          case _: Literal | _: SubQueryExpression =>
            true
          case _ =>
            false
        }
      case _ =>
        true

  private def likeReason(pattern: Expression, escape: Option[Expression]): Option[String] =
    pattern match
      case _: StringLiteral if escape.isEmpty =>
        None
      case _ =>
        Some("has a like pattern that isn't a literal, or an escape")

end EngineEligibility
