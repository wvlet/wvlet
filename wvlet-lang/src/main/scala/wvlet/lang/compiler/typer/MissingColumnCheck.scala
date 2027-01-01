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
package wvlet.lang.compiler.typer

import wvlet.lang.api.SourceLocation
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.MethodSymbolInfo
import wvlet.lang.compiler.MultipleSymbolInfo
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.SourceLocator
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.SymbolInfo
import wvlet.lang.compiler.TypeSymbolInfo
import wvlet.lang.compiler.analyzer.AggregationFunctions
import wvlet.lang.compiler.analyzer.FunctionInliner
import wvlet.lang.compiler.transform.ShellStage
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.*
import wvlet.lang.model.RelationType
import wvlet.lang.model.RelationTypeList
import wvlet.lang.model.Type.ErrorType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.util.control.NonFatal

/**
  * Finds the columns that a typed query reads but its input doesn't have. They are warnings, and
  * errors with `--strict`. It also reports set operations whose sides have different numbers of
  * columns, and names that several grouping keys have, which are always errors.
  *
  * A column is missing only when every column of the input is known. An input of unknown columns (a
  * table no catalog has, raw SQL, a pivot) reports nothing, and so does a name that some target may
  * still accept, such as an alias of an earlier item of the same `select`. SQL files are not
  * checked, as their clauses see names by other rules.
  */
private[lang] object MissingColumnCheck:

  /** A name that is not a column of the input, with the columns that the input has */
  private[typer] case class Missing(name: NameExpr, fullName: String, available: List[String]):
    def isSameAs(other: Missing): Boolean =
      name.span == other.name.span && fullName == other.fullName

  /** A set operation over queries of different numbers of columns */
  private case class CountMismatch(operation: SetOperation, left: Int, right: Int)

  /** A missing column in the body of the fragment that `at` applies */
  private[typer] case class InFragment(column: Missing, at: PartialQueryApply)

  private def isEnabled(using ctx: Context): Boolean =
    !ctx.compilationUnit.isSQL && !ctx.compilationUnit.isPreset

  /**
    * Report the missing columns of a resolved statement
    *
    * @param params
    *   names bound outside the query, such as the parameters of a flow
    */
  def report(r: LogicalPlan, params: Set[String] = Set.empty)(using ctx: Context): Unit =
    if isEnabled then
      val severity = TyperError.severityByOption
      val finder   = finderOver(r, params)
      finder
        .countMismatches
        .foreach { m =>
          val op = m.operation
          ctx.addTyperError(
            ColumnCountMismatch(op.toWvOp, m.left, m.right, SourceLocator.locationOf(op), op.span)
          )
        }
      finder
        .ambiguousKeys
        .foreach((name, key) =>
          ctx.addTyperError(AmbiguousKeyName(key, SourceLocator.locationOf(name), name.span))
        )
      finder
        .result
        .foreach { m =>
          val location = SourceLocator.locationOf(m.name)
          ctx.typerState.missingInFragments.filter(_.column.isSameAs(m)).map(_.at) match
            case Nil =>
              ctx.addTyperError(
                ColumnNotFound(m.fullName, m.available, None, location, m.name.span, severity)
              )
            case applies =>
              applies.foreach { p =>
                val at = SourceLocator.locationOf(p)
                ctx.addTyperError(
                  ColumnNotFound(
                    m.fullName,
                    m.available,
                    Some((p.partialQueryRef.leafName, at)),
                    if location == SourceLocation.NoSourceLocation then
                      at
                    else
                      location
                    ,
                    // Editors show the span in this file, which the definition may not be in
                    if location.path == at.path then
                      m.name.span
                    else
                      p.span
                    ,
                    severity
                  )
                )
              }
        }

  /**
    * Remember which columns the inlined body of `p` misses. Once inlined, its nodes don't tell
    * which `apply` they come from
    */
  def recordFragment(p: PartialQueryApply, inlined: Relation)(using ctx: Context): Unit =
    if isEnabled then
      val inInput = find(p.child, Set.empty)
      find(inlined, Set.empty)
        .filterNot(m => inInput.exists(_.isSameAs(m)))
        .foreach(m => ctx.typerState.addMissingInFragment(InFragment(m, p)))

  private def find(r: LogicalPlan, params: Set[String])(using ctx: Context): List[Missing] =
    finderOver(r, params).result

  private def finderOver(r: LogicalPlan, params: Set[String])(using ctx: Context): Finder =
    val finder = Finder()
    finder.visitPlan(r, Nil, params.map(_.toLowerCase))
    finder

  /**
    * The columns of relation types, each computed once, as types of self-joins share their inputs
    */
  private class KnownColumns:
    private val open    = java.util.IdentityHashMap[RelationType, Boolean]()
    private val columns = java.util.IdentityHashMap[RelationType, Option[List[String]]]()

    private def memoized[A](memo: java.util.IdentityHashMap[RelationType, A], t: RelationType)(
        value: => A
    ): A =
      if !memo.containsKey(t) then
        memo.put(t, value)
      memo.get(t)

    /**
      * Whether the type may lack some columns. A projection keeps no record of whether it lists its
      * columns or passes the input's through, so one over an open input counts as open
      */
    private def isOpen(t: RelationType): Boolean = memoized(open, t)(computeIsOpen(t))

    private def computeIsOpen(t: RelationType): Boolean =
      t match
        case _ if t.hasUnknownColumns || t == EmptyRelationType =>
          true
        case a: AliasedType =>
          isOpen(a.baseType)
        case c: ConcatType =>
          c.inputTypes.exists(isOpen)
        case l: RelationTypeList =>
          l.inputRelationTypes.exists(isOpen)
        case a: AggregationType =>
          a.isPivot || isOpen(a.valueType)
        case p: ProjectedType =>
          isOpen(p.baseType)
        case s: SchemaType =>
          s.parent.isDefined
        case _ =>
          true

    /**
      * The names of all columns of the type, or None if some are unknown. A name may be listed that
      * the relation doesn't have, but not the other way around
      */
    def columnsOf(t: RelationType): Option[List[String]] = memoized(columns, t)(computeColumnsOf(t))

    private def computeColumnsOf(t: RelationType): Option[List[String]] =
      def all(inputs: List[RelationType]): Option[List[String]] =
        val names = inputs.map(columnsOf)
        Option.when(names.forall(_.isDefined))(names.flatten.flatten)

      if isOpen(t) then
        None
      else
        val names =
          t match
            case a: AggregationType =>
              // The columns of the rows are read as arrays
              columnsOf(a.valueType).map(_ ++ a.groupingKeyTypes.map(_.name.name))
            case a: AliasedType =>
              columnsOf(a.baseType)
            case c: ConcatType =>
              all(c.inputTypes)
            case l: RelationTypeList =>
              all(l.inputRelationTypes)
            case p: ProjectedType if p.fields.exists(_.name.name.endsWith("*")) =>
              // `select *, x + 1 as y` before the star is expanded
              columnsOf(p.baseType).map(p.fields.map(_.name.name).filterNot(_.endsWith("*")) ++ _)
            case _ =>
              Some(t.fields.map(_.name.name))
        // An unnamed column gets its name from the engine
        names.filter(ns => ns.nonEmpty && !ns.exists(n => n.isEmpty || n == "<empty>" || n == "_"))

  end KnownColumns

  private def symbolInfos(si: SymbolInfo): List[SymbolInfo] =
    si match
      case MultipleSymbolInfo(s1, s2) =>
        symbolInfos(s1) ++ symbolInfos(s2)
      case other =>
        List(other)

  /** Names that engines accept without a declaration: keywords, and hidden columns of tables */
  private val engineNames = Set(
    "current_catalog",
    "current_database",
    "current_date",
    "current_role",
    "current_schema",
    "current_time",
    "current_timestamp",
    "current_user",
    "default",
    "file_index",
    "file_row_number",
    "filename",
    "block__offset__inside__file",
    "input__file__name",
    "localtime",
    "localtimestamp",
    "rowid",
    "session_user",
    "user"
  )

  /** Units of time, which some targets take as bare words in calls */
  private[lang] val dateParts: Set[String] =
    val units = List(
      "nanosecond",
      "microsecond",
      "millisecond",
      "second",
      "minute",
      "hour",
      "day",
      "week",
      "month",
      "quarter",
      "year",
      "decade",
      "century",
      "millennium"
    )
    (
      units ++ units.map(u => s"${u}s") ++
        List(
          "date",
          "dayofweek",
          "dayofweekiso",
          "dayofyear",
          "dow",
          "doy",
          "dd",
          "epoch",
          "isoweek",
          "isoyear",
          "mm",
          "ms",
          "ns",
          "us",
          "weekiso",
          "yearofweek",
          "yearofweekiso",
          "yy",
          "yyyy"
        )
    ).toSet

  end dateParts

  /** The types of the standard library that a column may have */
  private val receiverTypes = List(
    "any",
    "array",
    "binary",
    "boolean",
    "data_size",
    "date",
    "decimal",
    "double",
    "duration",
    "float",
    "int",
    "json",
    "long",
    "map",
    "numeric",
    "real",
    "string",
    "timestamp",
    "uuid"
  )

  private[lang] def isEngineName(name: String): Boolean =
    name.contains("$") || engineNames.contains(name.toLowerCase)

  private class Finder(using ctx: Context):
    private val known         = KnownColumns()
    private val missing       = List.newBuilder[Missing]
    def result: List[Missing] = missing
      .result()
      .filterNot(m => receivers.containsKey(m.name) && relationNames.contains(lower(m.name)))

    // `emial` of `emial.lower`. An outer operator may still qualify a column by the name of a
    // relation that its input type no longer has, so these aren't missing if a relation has the name
    private val receivers     = java.util.IdentityHashMap[NameExpr, Boolean]()
    private val relationNames = scala.collection.mutable.Set.empty[String]

    private val mismatches                   = List.newBuilder[CountMismatch]
    def countMismatches: List[CountMismatch] = mismatches.result()

    private val ambiguous                              = List.newBuilder[(NameExpr, SharedKeyName)]
    def ambiguousKeys: List[(NameExpr, SharedKeyName)] = ambiguous.result()

    // `group by k | select k = upper(name)`: a key can name an item of the select it is grouped for
    private val selectAliases = java.util.IdentityHashMap[GroupBy, Set[String]]()

    /**
      * @param outer
      *   the inputs of the enclosing queries, which a subquery may read
      * @param bound
      *   lower-case names that aren't columns: parameters of lambdas and aliases of earlier items
      */
    def visitPlan(plan: LogicalPlan, outer: List[RelationType], bound: Set[String]): Unit =
      plan match
        case a: AliasedRelation =>
          relationNames += lower(a.alias)
        case t: TableRef =>
          // A stage of a flow, whose type has the names of its own input
          relationNames ++= t.name.fullName.toLowerCase.split('.')
        case f: FileScan =>
          // DuckDB names a file's rows by its base name
          relationNames += f.path.unquotedValue.split('/').last.takeWhile(_ != '.').toLowerCase
        case t: HasTableName =>
          relationNames ++=
            (t.name.name :: t.name.schema.toList ++ t.name.catalog).map(_.toLowerCase)
        case _ =>
      plan match
        case w: WithQuery =>
          (w.queryDefs :+ w.queryBody).foreach(visitPlan(_, outer, bound))
        case t: TestRelation =>
          // The test expression reads the result through pseudo members, such as _.size
          visitPlan(t.child, outer, bound)
        case b: BracedRelation if ctx.typerState.isImportedQuery(b.span) =>
        // `from 'query.wv'` is checked in its own file, and `from 'query.sql'` isn't checked
        case j: Join =>
          visitPlan(j.left, outer, bound)
          // The right side may be lateral
          visitPlan(j.right, j.left.relationType :: outer, bound)
          visitExpr(j.cond, j.inputRelationType :: outer, bound)
        case r: Relation =>
          r match
            case p: Project =>
              recordAliases(p.child, p.selectItems)
            case a: Agg =>
              recordAliases(a.child, a.aggExprs)
            case s: SetOperation =>
              s.children.map(CertainColumnCount.of) match
                case List(Some(l), Some(r)) if l != r =>
                  mismatches += CountMismatch(s, l, r)
                case _ =>
            case _ =>
          visitExpressions(r, outer, bound)
          r.children.foreach(visitPlan(_, outer, bound))
        case other =>
          other.children.foreach(visitPlan(_, outer, bound))

    end visitPlan

    @annotation.tailrec
    private def recordAliases(input: Relation, items: List[Attribute]): Unit =
      input match
        case f: Filter =>
          recordAliases(f.child, items)
        case g: GroupBy =>
          selectAliases.put(g, items.map(i => lower(i.nameExpr)).toSet)
        case _ =>

    private def visitExpressions(r: Relation, outer: List[RelationType], bound: Set[String]): Unit =
      def inputs: List[RelationType] = r.inputRelationType :: outer

      // Some targets let an item read the aliases of the items before it
      def visitItems(
          items: List[Expression],
          scope: List[RelationType],
          aliases: Set[String] = Set.empty
      ): Unit =
        items.foldLeft(bound ++ aliases) { (names, item) =>
          visitExpr(item, scope, names)
          item match
            case a: Attribute if !a.nameExpr.isEmpty =>
              names + a.nameExpr.leafName.toLowerCase
            case g: UnresolvedGroupingKey if !g.name.isEmpty =>
              names + g.name.leafName.toLowerCase
            case _ =>
              names
        }

      r match
        case f: Filter =>
          visitExpr(f.filterExpr, inputs, bound)
        case p: Project =>
          visitItems(p.selectItems, inputs)
        case a: AddColumnsToRelation =>
          visitItems(a.newColumns, inputs)
        case p: PrependColumnsToRelation =>
          visitItems(p.newColumns, inputs)
        case t: Transform =>
          visitItems(t.transformItems, inputs)
        case g: GroupBy =>
          // A select that repeats the key's name isn't an alias for it
          g.groupingKeys
            .map(_.child)
            .foreach {
              case i: Identifier =>
                checkSharedKey(i, inputs, bound)
              case _ =>
            }
          visitItems(g.groupingKeys, inputs, selectAliases.getOrDefault(g, Set.empty))
        case a: Agg =>
          visitItems(a.keys ++ a.aggExprs, inputs)
        case p: Pivot =>
          (p.pivotKeys.map(_.name) ++ p.groupingKeys.map(_.child)).foreach {
            case i: Identifier =>
              checkSharedKey(i, inputs, bound)
            case _ =>
          }
        case u: Unpivot =>
          u.unpivotKey.targetColumns.foreach(checkSharedKey(_, inputs, bound))
        // These read only their own input, and `exclude` drops every column of a shared name
        case e: ExcludeColumnsFromRelation =>
          e.columnNames
            .foreach {
              case i: Identifier =>
                missingIn(i, List(r.inputRelationType), bound).foreach(missing += _)
              case _ =>
            }
        case c: RenameColumnsFromRelation =>
          c.renames.foreach((from, _) => visitExpr(from, List(r.inputRelationType), bound))
        case s: ShiftColumns =>
          s.shiftItems.foreach(visitExpr(_, List(r.inputRelationType), bound))
        case s: FlowShell if s.forEachKey.isDefined =>
          visitItems(s.forEachKey.toList ++ ShellStage.holesOf(s), inputs)
        case s: Sort =>
          s.orderBy
            .foreach { item =>
              visitExpr(item, sortInputs(s.child, item) ++ inputs, bound)
            }
        case _ =>
      end match
    end visitExpressions

    /**
      * Rows below the input that a sort key may also read, as one SELECT can hold both: those
      * before a `select` or `exclude`, and after `agg` the grouped rows in an aggregation
      */
    private def sortInputs(input: Relation, key: Expression): List[RelationType] =
      def aggregates: Boolean =
        var found = false
        key.traverseExpressions {
          case e if AggregationFunctions.operandsOf(e).isDefined =>
            found = true
        }
        found
      input match
        case a: Agg =>
          if aggregates then
            List(a.inputRelationType)
          else
            Nil
        case s: Selection =>
          s.inputRelationType :: sortInputs(s.child, key)
        case d: Distinct =>
          sortInputs(d.child, key)
        case f: Filter =>
          sortInputs(f.child, key)
        case _ =>
          Nil

    private def visitExpr(e: Expression, scope: List[RelationType], bound: Set[String]): Unit =
      def visit(x: Expression): Unit = visitExpr(x, scope, bound)
      e match
        case s: SubQueryExpression =>
          visitPlan(s.query, scope, bound)
        case i: InRelation =>
          visit(i.a)
          visitPlan(i.in, scope, bound)
        case i: NotInRelation =>
          visit(i.a)
          visitPlan(i.in, scope, bound)
        case i: TupleInRelation =>
          visit(i.tuple)
          visitPlan(i.in, scope, bound)
        case i: TupleNotInRelation =>
          visit(i.tuple)
          visitPlan(i.in, scope, bound)
        case l: LambdaExpr =>
          visitExpr(l.body, scope, bound ++ l.args.map(_.leafName.toLowerCase))
        case f: FunctionApply =>
          f.base match
            case d: DotRef =>
              d.qualifier match
                case q: Identifier =>
                  // `x.f(y)` may call a function of the schema x, which takes the value as an
                  // argument, and so more of them than a method f
                  visitReceiver(q, scope, bound)(
                    (f.args.isEmpty && f.tpe.isResolved) || isMethodName(d.name, f.args.size)
                  )
                case other =>
                  visit(other)
            case _: Identifier =>
            case other         =>
              visit(other)
          f.args.foreach(visit)
          f.window.foreach(visit)
          f.filter.foreach(visit)
        case a: FunctionArg =>
          (a.paramName, a.value) match
            case (Some(_), eq: Eq) =>
              // `f(x = v)` names a parameter x that the compiler doesn't know, or compares x
              visit(eq.right)
            case (_, i: Identifier) if dateParts.contains(lower(i)) =>
            // `datediff(day, a, b)`
            case _ =>
              visit(a.value)
          a.orderBy.foreach(visit)
        case s: InterpolatedString if s.prefix.leafName == "sql" =>
          // The SQL text can bind a name that its expressions read (`lambda x: ${f(x)}`)
          val names =
            s.parts
              .collect { case p: StringPart =>
                "[A-Za-z_][A-Za-z0-9_]*".r.findAllIn(p.value).map(_.toLowerCase)
              }
              .flatten
          s.parts.foreach(visitExpr(_, scope, bound ++ names))
        case m: MapEntry =>
          // A plain name as a key is a string
          visit(m.value)
        case d: DotRef =>
          visitDotRef(d, scope, bound)
        case _: (
              Wildcard | ContextInputRef | ResolvedIdentifier | DigitIdentifier |
                BackquoteInterpolatedIdentifier
            ) =>
        case i: Identifier =>
          checkSharedKey(i, scope, bound)
          missingIn(i, scope, bound).foreach(missing += _)
        case other =>
          other.children.foreach(visit)
      end match
    end visitExpr

    /** Report a name that several grouping keys have in the nearest input that has it */
    private def checkSharedKey(n: NameExpr, scope: List[RelationType], bound: Set[String]): Unit =
      if !bound.contains(lower(n)) then
        scope
          .find(t => t.fields.exists(isNamed(_, n)) || t.sharedKeys.exists(isSharedAs(_, n)))
          .flatMap(_.sharedKeys.find(isSharedAs(_, n)))
          .filterNot(_.hasOneValue)
          .foreach(k => ambiguous += n -> k)

    private def isSharedAs(k: SharedKeyName, n: NameExpr): Boolean = k
      .name
      .equalsIgnoreCase(n.leafName)

    private def missingIn(
        i: Identifier,
        scope: List[RelationType],
        bound: Set[String]
    ): Option[Missing] =
      if i.isEmpty || i.leafName.matches("_[0-9]*") || bound.contains(lower(i)) ||
        isEngineName(i.leafName)
      then
        None
      else
        columnsIn(scope)
          .filterNot(hasColumn(_, i))
          // The name of a relation is its row
          .filterNot(_ => scope.exists(RelationType.findRelation(_, i.leafName).isDefined))
          .filterNot(_ => isDefined(i))
          .map(Missing(i, i.leafName, _))

    /** The value that a method is called on, which must be a column if it is a plain name */
    private def visitReceiver(q: Identifier, scope: List[RelationType], bound: Set[String])(
        isMethod: => Boolean
    ): Unit =
      checkSharedKey(q, scope, bound)
      missingIn(q, scope, bound)
        .filter(_ => isMethod && !isNamespace(q))
        .foreach { m =>
          receivers.put(m.name, true)
          missing += m
        }

    /**
      * `t.x`, where t is a relation of the input, or `x.f`, where f is a method. Any other
      * qualifier is left to the engine
      */
    private def visitDotRef(d: DotRef, scope: List[RelationType], bound: Set[String]): Unit =
      d.qualifier match
        case q: Identifier =>
          val isValue  = bound.contains(lower(q)) || scope.exists(_.fields.exists(isNamed(_, q)))
          val relation = scope
            .iterator
            .flatMap(RelationType.findRelation(_, q.leafName))
            .nextOption()
          relation match
            case Some(r) if !isValue =>
              checkSharedKey(d.name, List(r), Set.empty)
            case None if isValue =>
              checkSharedKey(q, scope, bound)
            case _ =>
          if !isValue && relation.isEmpty then
            visitReceiver(q, scope, bound)(isMethodName(d.name))
          else if !isValue && d.tpe.isInstanceOf[ErrorType] then
            for
              r       <- relation
              columns <- known.columnsOf(r)
              if !hasColumn(columns, d.name) && !isEngineName(d.name.leafName) &&
                !d.name.isInstanceOf[Wildcard]
            do
              missing += Missing(d.name, s"${q.leafName}.${d.name.leafName}", columns)
        case other =>
          visitExpr(other, scope, bound)

    /**
      * The methods of the standard library's types, which a column of an unknown type may have,
      * with the most arguments that each takes
      */
    private lazy val methodArity: Map[String, Int] =
      receiverTypes
        .flatMap(t => FunctionInliner.memberMethodsInHierarchy(Name.typeName(t), ctx))
        .groupMapReduce(_.name.name)(_.ft.args.size)(_ max _)

    private def isMethodName(n: NameExpr, args: Int = 0): Boolean = methodArity
      .get(n.leafName)
      .exists(_ >= args)

    private def lower(n: NameExpr): String = n.leafName.toLowerCase

    private def isNamed(f: NamedType, n: NameExpr): Boolean = f
      .name
      .name
      .equalsIgnoreCase(n.leafName)

    // Engines match names in any case
    private def hasColumn(columns: List[String], n: NameExpr): Boolean = columns.exists(
      _.equalsIgnoreCase(n.leafName)
    )

    private def columnsIn(scope: List[RelationType]): Option[List[String]] =
      val columns = scope.map(known.columnsOf)
      Option.when(columns.nonEmpty && columns.forall(_.isDefined))(columns.flatten.flatten.distinct)

    /** This may connect to the database, so it is asked only of a name that would be reported */
    private def isNamespace(q: Identifier): Boolean =
      try
        ctx.catalog.catalogName.equalsIgnoreCase(q.leafName) ||
          ctx.connectorCatalog(q.leafName).isDefined || ctx.catalog.schemaExists(q.leafName)
      catch
        case NonFatal(_) =>
          true

    /** Whether the name is a value without being a column: a val, a parameter, or a bare def */
    private def isDefined(i: Identifier): Boolean =
      def isValue(s: Symbol): Boolean =
        s.isCompleting ||
          symbolInfos(s.symbolInfo).exists {
            case m: MethodSymbolInfo =>
              m.isCallableWithoutArgs && !m.owner.symbolInfo.isInstanceOf[TypeSymbolInfo]
            case _ =>
              true
          }
      TyperRules.enclosingParameterType(i.toTermName).isDefined ||
      (ctx.findSymbolByName(i.toTermName).toList ++ ctx.findAllSymbolsByName(i.toTermName)).exists(
        isValue
      )

  end Finder

end MissingColumnCheck
