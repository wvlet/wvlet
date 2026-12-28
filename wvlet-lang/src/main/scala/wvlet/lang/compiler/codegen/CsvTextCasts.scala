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
package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.analyzer.DataFilePath
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.mutable

/**
  * Makes a cast to text of a CSV column, `zip::string`, read the text in the file (`007`) instead
  * of the text of the value that the column's inferred type gives (`7`).
  *
  * The scan offers the text as a hidden column ([[FileScan.texts]]) that the cast reads. It is
  * dropped again before anything that could show it. Every other use of the column reads its value.
  * The cast reaches the scan through operators that pass columns on: filters, sorts, limits,
  * aliases, joins, projections of the bare column, `with` clauses, and models that aren't
  * materialized. A group, a set operation, or a materialized model has values, not the file's text
  */
private[compiler] object CsvTextCasts:
  private def Prefix = FileScan.TextPrefix

  /** `r`, with its models inlined, whose casts to text read the text of CSV files */
  def rewrite(r: Relation)(using ctx: Context): Relation =
    val offersText = ctx.dbType == DBType.DuckDB || ctx.dbType == DBType.Wvlet
    var hasScan    = false
    var lastId     = 0
    if offersText then
      r.traverse {
        case f: FileScan =>
          hasScan ||= f.valuesOf.isEmpty && isCsv(f.filePath)
        case f: FileRef =>
          hasScan ||= isCsv(f.filePath)
      }
    if hasScan then
      // A model's body is rewritten before the query that reads it, which needs names of its own
      r.traverseExpressions {
        case i: Identifier if i.unquotedValue.startsWith(Prefix) =>
          lastId = math.max(lastId, i.unquotedValue.stripPrefix(Prefix).toIntOption.getOrElse(0))
      }
      Rewriter(lastId, ctx.dbType).result(r)
    else
      r

  /**
    * The query of a materialized model, inlined where the model isn't built. Casts over it read
    * values, as they do from its table
    */
  def ofMaterialized(r: Relation, model: String): Relation = r
    .transformUp {
      case f: FileScan =>
        f.copy(valuesOf = Some(model))
      case f: FileRef if isCsv(f.filePath) =>
        scanOf(f).copy(valuesOf = Some(model))
    }
    .asInstanceOf[Relation]

  private def isCsv(path: String): Boolean = DataFilePath
    .parse(path)
    .exists(p => p.format == DataFilePath.Format.CSV || p.format == DataFilePath.Format.TSV)

  // The columns of a file on the web aren't known before it is read
  private def scanOf(f: FileRef): FileScan = FileScan(f.path, f.relationType, Nil, f.span)

  // A file whose columns aren't known has none in its type
  private def hasUnknownColumns(r: Relation): Boolean =
    r.relationType.hasUnknownColumns || r.relationType.fields.isEmpty

  private def isText(t: DataType): Boolean =
    t match
      case DataType.StringType | _: DataType.VarcharType =>
        true
      case _ =>
        false

  /** A reference to a column, with its qualifier */
  private case class Ref(qualifier: Option[String], name: String):
    def is(n: String): Boolean = name.equalsIgnoreCase(n)

  @scala.annotation.tailrec
  private def refOf(e: Expression): Option[Ref] =
    e match
      case p: ParenthesizedExpression =>
        refOf(p.child)
      case _: ContextInputRef | _: Wildcard =>
        None
      case DotRef(_: ContextInputRef, n: Identifier, _, _) if !n.isInstanceOf[Wildcard] =>
        Some(Ref(None, n.unquotedValue))
      case DotRef(q: Identifier, n: Identifier, _, _) if !n.isInstanceOf[Wildcard] =>
        Some(Ref(Some(q.unquotedValue), n.unquotedValue))
      case i: Identifier =>
        Some(Ref(None, i.unquotedValue))
      case _ =>
        None

  /** The stars of a select list, with the qualifier of `t.*` */
  private def starsOf(items: List[Attribute]): List[Option[String]] =
    def star(e: Expression): Option[Option[String]] =
      e match
        case _: Wildcard =>
          Some(None)
        case DotRef(q: Identifier, _: Wildcard, _, _) =>
          Some(Some(q.unquotedValue))
        case _ =>
          None
    items.flatMap {
      case a: AllColumns =>
        star(a.nameExpr)
      case s: SingleColumn =>
        star(s.expr)
      case _ =>
        None
    }

  private def withChild[A <: Relation](r: A, from: Relation, to: Relation): A =
    if from eq to then
      r
    else
      r.mapChildrenOutermost(c =>
          if c eq from then
            to
          else
            c
        )
        .asInstanceOf[A]

  /** A rewritten relation, and those of its columns that must not be seen */
  private case class Out(relation: Relation, hidden: List[String]):
    def closed: Relation =
      if hidden.isEmpty then
        relation
      else
        ExcludeColumnsFromRelation(
          relation,
          hidden.map(NameExpr.fromString(_, relation.span)),
          relation.span
        )

  private class Rewriter(private var lastId: Int, dbType: DBType):
    // The text columns that a CTE offers, by its name: the column, and the name of its text. None
    // is a column that has no text to offer
    private val offered = mutable.Map.empty[(String, String), Option[String]]
    // Those that the definitions of this round have
    private val defined = mutable.Set.empty[(String, String)]
    // The reads of CTEs that can offer a text. Another table may have the name of a CTE that isn't in
    // scope where the table is read
    private val cteReads = java.util.IdentityHashMap[TableRef, String]()
    private var changed  = false
    // Whether an offer waits for what a CTE offers in the next round
    private var isPending = false
    // The column whose text each hidden column of this rewrite has
    private val textOfRef = mutable.Map.empty[String, Ref]

    private def newName(): String =
      lastId += 1
      s"${Prefix}${lastId}"

    def result(r: Relation): Relation =
      val names = List.newBuilder[(String, Boolean)]
      r.traverse { case w: WithQuery =>
        names ++= w.queryDefs.map(d => d.alias.leafName.toLowerCase -> !w.isRecursive)
      }
      val definitions = names.result()
      // A name with two definitions could mean either of them
      val ctes =
        definitions
          .collect {
            case (n, true) if definitions.count(_._1 == n) == 1 =>
              n
          }
          .toSet
      markReads(r, ctes, Set.empty)
      // A read of a CTE comes after its definition, so each round offers what the last one asked for,
      // one CTE further down
      val maxRounds = 2 * ctes.size + 2
      var rounds    = 1
      var out       = rewrite(r).closed
      while changed && rounds < maxRounds do
        changed = false
        defined.clear()
        out = rewrite(r).closed
        rounds += 1
      if changed then
        r
      else
        out

    private def markReads(r: Relation, ctes: Set[String], inScope: Set[String]): Unit =
      r match
        case w: WithQuery =>
          val inBody =
            w.queryDefs
              .foldLeft(inScope) { (scope, d) =>
                markReads(d.child, ctes, scope)
                scope + d.alias.leafName.toLowerCase
              }
          markReads(w.queryBody, ctes, inBody)
        case t: TableRef =>
          if t.pin.isEmpty then
            WithQuery
              .nameReadBy(t)
              .filter(n => ctes.contains(n) && inScope.contains(n))
              .foreach(cteReads.put(t, _))
        case _ =>
          r.mapChildrenOutermost { case c: Relation =>
            markReads(c, ctes, inScope)
            c
          }

    private def offersOf(cte: String): List[(String, String)] =
      offered
        .toList
        .collect {
          case ((c, column), Some(text)) if c == cte =>
            column -> text
        }
        .sorted

    private def cteOf(r: Relation): Option[String] =
      r match
        case t: TableRef =>
          Option(cteReads.get(t))
        case _ =>
          None

    private def rewrite(r: Relation): Out =
      r match
        case w: WithQuery =>
          val defs = w.queryDefs.map(definition)
          val body = rewrite(w.queryBody)
          Out(w.copy(queryDefs = defs, queryBody = body.relation), body.hidden)
        case t: TableRef =>
          cteOf(t).map(offersOf).filter(_.nonEmpty) match
            case Some(offers) =>
              val hidden = offers.map(_._2)
              val read   = t.copy()
              read.copyMetadataFrom(t)
              cteReads.put(read, cteReads.get(t))
              if t.relationType.isResolved then
                read.tpe = withTexts(t.relationType, hidden)
              // Closed here, as another read of the CTE has columns of the same names
              Out(Out(read, hidden).closed, Nil)
            case None =>
              Out(t, Nil)
        case d: Distinct =>
          val p = rewrite(d.child)
          if p.hidden.isEmpty then
            Out(withChild(d, d.child, p.relation), Nil)
          else
            Out(Dedup(p.closed, d.span), Nil)
        case _ =>
          val hidden    = List.newBuilder[String]
          val passes    = passesColumns(r)
          val inputs    = r.children
          val rewritten = r
            .mapChildrenOutermost {
              case c: Relation if passes && inputs.exists(_ eq c) =>
                val out = rewrite(c)
                hidden ++= out.hidden
                out.relation
              case c: Relation =>
                rewrite(c).closed
              case other =>
                other
            }
            .asInstanceOf[Relation]
          readTexts(rewritten, hidden.result())

    private def definition(d: AliasedRelation): AliasedRelation =
      val name = d.alias.leafName.toLowerCase
      offersOf(name).foldLeft(withChild(d, d.child, rewrite(d.child).closed)) {
        case (d, (column, text)) =>
          isPending = false
          offer(d, Ref(None, column), text) match
            case Some(a: AliasedRelation) =>
              defined += name -> column
              a
            case _ =>
              if !isPending then
                offered((name, column)) = None
              changed = true
              d
      }

    private def withTexts(t: RelationType, names: List[String]): RelationType = DataType
      .ProjectedType(
        t.typeName,
        t.fields ++ names.map(n => NamedType(Name.termName(n), DataType.StringType)),
        t
      )

    /** Whether the hidden columns of an input of `r` may stay there, as `r` only passes them on */
    private def passesColumns(r: Relation): Boolean =
      r match
        case a: AliasedRelation =>
          a.columnNames.isEmpty
        case _: Filter | _: Sort | _: Limit | _: Offset | _: Sample | _: Qualify | _: Query |
            _: BracedRelation | _: Join | _: Project | _: Agg | _: GroupBy |
            _: AddColumnsToRelation | _: PrependColumnsToRelation | _: ExcludeColumnsFromRelation |
            _: RenameColumnsFromRelation | _: ShiftColumns =>
          true
        case _ =>
          false

    /** The casts of `r` read the text that its inputs can offer */
    private def readTexts(r: Relation, inputHidden: List[String]): Out =
      r match
        case j: Join =>
          val (read, input: Join, names) = castsOf(j, j): @unchecked
          Out(input.copy(cond = read.cond), inputHidden ++ names)
        case _: Filter | _: Sort | _: Qualify | _: GroupBy | _: AddColumnsToRelation |
            _: PrependColumnsToRelation | _: Project | _: Agg =>
          val child                = r.children.head.asInstanceOf[Relation]
          val (read, input, names) = castsOf(r, child)
          val hidden               = inputHidden ++ names
          val out                  = withChild(read, child, input)
          out match
            // A group returns its keys and its rows, which have no text columns
            case _: GroupBy =>
              Out(out, Nil)
            case s: AggSelect if groupOf(input).nonEmpty =>
              Out(out, Nil)
            case s: AggSelect =>
              Out(out, hiddenInStars(s.selectItems, input, hidden))
            case _ =>
              Out(out, hidden)
        case _ =>
          Out(r, inputHidden)

    private def hiddenInStars(
        items: List[Attribute],
        input: Relation,
        hidden: List[String]
    ): List[String] =
      val stars = starsOf(items)
      if hidden.isEmpty || stars.isEmpty then
        Nil
      else if stars.contains(None) then
        hidden
      else
        val columns = InputColumn.of(input)
        hidden.filter(h =>
          hasUnknownColumns(input) ||
            columns.exists(c => c.hasName(h) && stars.flatten.exists(c.isColumnOf))
        )

    /**
      * `r` whose casts read text columns, `input` that offers them, and their names. `input` is `r`
      * itself for a join
      */
    private def castsOf[A <: Relation](r: A, input: Relation): (A, Relation, List[String]) =
      var offering = input
      val names    = mutable.LinkedHashMap.empty[Ref, Option[String]]

      def textOf(ref: Ref): Option[String] = names.getOrElseUpdate(
        ref,
        keyText(r, input, ref).orElse {
          val name = newName()
          offer(offering, ref, name, isAggregated = r.isInstanceOf[AggSelect]).map { o =>
            offering = o
            textOfRef(name) = ref
            name
          }
        }
      )

      def read(e: Expression, lambdaArgs: Set[String]): Expression =
        e match
          case c: Cast if isText(c.castType) =>
            refOf(c.expr)
              .filterNot(ref =>
                lambdaArgs.contains(ref.qualifier.getOrElse(ref.name)) ||
                  ref.name.startsWith(Prefix)
              )
              .flatMap(textOf)
              .map(n => c.copy(expr = NameExpr.fromString(n, c.expr.span)))
              .getOrElse(c.mapChildExpressions(read(_, lambdaArgs), intoPlans = false))
          case s: SingleColumn =>
            val value = read(s.expr, lambdaArgs)
            if value eq s.expr then
              s
            else if s.nameExpr.isEmpty then
              s.copy(nameExpr = NameExpr.quotedName(headerOf(s.expr), s.span), expr = value)
            else
              s.copy(expr = value)
          case k: UnresolvedGroupingKey =>
            val value = read(k.child, lambdaArgs)
            if value eq k.child then
              k
            else if k.name.isEmpty || k.name.leafName.startsWith("<") then
              k.copy(name = NameExpr.quotedName(headerOf(k.child), k.span), child = value)
            else
              k.copy(child = value)
          case l: LambdaExpr =>
            l.mapChildExpressions(read(_, lambdaArgs ++ l.args.map(_.leafName)), intoPlans = false)
          case _ =>
            e.mapChildExpressions(read(_, lambdaArgs), intoPlans = false)

      val out = r
        .transformChildExpressions { case e: Expression =>
          read(e, Set.empty)
        }
        .asInstanceOf[A]
      (
        out,
        offering,
        if offering eq input then
          Nil
        else
          names.values.flatten.toList
      )
    end castsOf

    // The header that the engine gives to a column without a name, which is its text in the query
    private def headerOf(e: Expression): String =
      e match
        case c: Cast if dbType == DBType.DuckDB && !c.tryCast =>
          s"CAST(${printed(c.expr)} AS ${c.castType.typeDescription})"
        case _ =>
          printed(e)

    private def printed(e: Expression): String = SqlGenerator(
      CodeFormatterConfig(sqlDBType = dbType)
    ).print(e)

    // The text that a grouping key reads: `zip::string` after `group by zip::string` is the key
    private def keyText(r: Relation, input: Relation, ref: Ref): Option[String] =
      if r.isInstanceOf[AggSelect] then
        groupOf(input)
          .filterNot(namesKey(_, ref))
          .flatMap(
            _.groupingKeys
              .map(_.child)
              .collect { case c: Cast =>
                c.expr
              }
              .collectFirst {
                case i: Identifier if textOfRef.get(i.unquotedValue).exists(same(_, ref)) =>
                  i.unquotedValue
              }
          )
      else
        None

    @scala.annotation.tailrec
    private def groupOf(r: Relation): Option[GroupBy] =
      r match
        case g: GroupBy =>
          Some(g)
        case _: Filter | _: Sort =>
          groupOf(r.children.head.asInstanceOf[Relation])
        case _ =>
          None

    // `zip` after `group by code as zip` is the key, whatever the file's column `zip` has
    private def namesKey(g: GroupBy, ref: Ref): Boolean =
      ref.qualifier.isEmpty &&
        g.groupingKeys.exists(k => k.name.nonEmpty && ref.is(k.name.leafName))

    private def same(a: Ref, b: Ref): Boolean =
      a.is(b.name) && (
        a.qualifier.isEmpty || b.qualifier.isEmpty ||
          a.qualifier.get.equalsIgnoreCase(b.qualifier.get)
      )

    /**
      * `r` with the column `name` that has the text of its column `ref`, if that is a column of a
      * CSV file
      *
      * @param isAggregated
      *   whether the rows of a group may be read, as by the arguments of an aggregation
      */
    private def offer(
        r: Relation,
        ref: Ref,
        name: String,
        isAggregated: Boolean = false
    ): Option[Relation] =
      def fromChild(child: Relation, ref: Ref = ref): Option[Relation] = offer(
        child,
        ref,
        name,
        isAggregated
      ).map(withChild(r, child, _))

      r match
        case f: FileScan =>
          offerOf(f, ref, name)
        case f: FileRef =>
          offerOf(scanOf(f), ref, name)
        case t: TableRef =>
          cteOf(t).flatMap { cte =>
            val column = ref.name.toLowerCase
            offered.get((cte, column)) match
              case Some(text) if ref.qualifier.forall(_.equalsIgnoreCase(cte)) =>
                val isThere = defined.contains((cte, column))
                if text.nonEmpty && !isThere then
                  isPending = true
                  changed = true
                text
                  .filter(_ => isThere)
                  .map { n =>
                    val id = NameExpr.fromString(n, t.span)
                    AddColumnsToRelation(
                      t,
                      List(SingleColumn(NameExpr.fromString(name, t.span), id, t.span)),
                      t.span
                    )
                  }
              case None
                  if hasUnknownColumns(t) ||
                    t.relationType.fields.count(f => ref.is(f.name.name)) == 1 =>
                offered((cte, column)) = Some(newName())
                isPending = true
                changed = true
                None
              case _ =>
                None
          }
        case w: WithQuery =>
          offer(w.queryBody, ref, name).map(b => w.copy(queryBody = b))
        case a: AliasedRelation =>
          if ref.qualifier.exists(!_.equalsIgnoreCase(a.alias.leafName)) then
            None
          else
            a.columnNames match
              case None =>
                fromChild(a.child, Ref(None, ref.name))
              case Some(names) =>
                val columns = a.child.relationType.fields
                val listed  = names.map(_.name.name)
                val column  =
                  listed.indexWhere(ref.is) match
                    case -1 =>
                      columns.drop(names.size).map(_.name.name).find(ref.is)
                    case i =>
                      columns.lift(i).map(_.name.name)
                Option
                  .when(names.size <= columns.size)(column)
                  .flatten
                  .flatMap(c => offer(a.child, Ref(None, c), name))
                  .map { child =>
                    // The text comes last, after the columns that have no name in the list
                    val text = NamedType(Name.termName(name), DataType.StringType)
                    a.copy(
                      child = child,
                      columnNames = Some(
                        if names.size == columns.size then
                          names :+ text
                        else
                          names
                      )
                    )
                  }
        case _: Filter | _: Sort | _: Limit | _: Offset | _: Sample | _: Qualify | _: Query |
            _: BracedRelation | _: ShiftColumns =>
          fromChild(r.children.head.asInstanceOf[Relation])
        case e: ExcludeColumnsFromRelation =>
          if e.columnNames.exists(c => ref.is(c.leafName)) then
            None
          else
            fromChild(e.child)
        case n: RenameColumnsFromRelation =>
          n.renames.filter((_, to) => ref.is(to.leafName)) match
            case Nil =>
              if n.renames.exists((from, _) => ref.is(from.leafName)) then
                None
              else
                fromChild(n.child)
            case (from, _) :: Nil =>
              refOf(from).flatMap(fromChild(n.child, _))
            case _ =>
              None
        case a: AddColumnsToRelation =>
          offerAdded(a.child, a.newColumns, ref).flatMap(fromChild(a.child, _))
        case p: PrependColumnsToRelation =>
          offerAdded(p.child, p.newColumns, ref).flatMap(fromChild(p.child, _))
        case p: Project =>
          offerProjected(p, ref, name)
        case j: Join =>
          offerJoined(j, ref, name)
        case g: GroupBy if isAggregated =>
          // A key by itself is the value that the rows were grouped by
          if namesKey(g, ref) || g.groupingKeys.exists(k => refOf(k.child).exists(same(_, ref)))
          then
            None
          else
            fromChild(g.child)
        case _ =>
          None
      end match
    end offer

    private def offerOf(f: FileScan, ref: Ref, name: String): Option[Relation] =
      val columns = f.columns.filterNot(c => f.texts.exists(_.name == c.name.name))
      // DuckDB names the columns of a file without a header so, and its first line is a row
      def hasHeader =
        columns.zipWithIndex.exists((c, i) => c.name.name != s"column${i}") ||
          dbType != DBType.DuckDB
      val isOffered =
        f.valuesOf.isEmpty && isCsv(f.filePath) &&
          ref.qualifier.forall(_.equalsIgnoreCase(f.tableName))
      columns.filter(c => ref.is(c.name.name)) match
        case Nil if isOffered && columns.isEmpty =>
          // The scan fails if there is no such column
          Some(f.copy(texts = f.texts :+ FileScan.TextColumn(ref.name, name)))
        case c :: Nil if isOffered && hasHeader =>
          Some(
            f.copy(
              columns = f.columns :+ NamedType(Name.termName(name), DataType.StringType),
              texts = f.texts :+ FileScan.TextColumn(c.name.name, name)
            )
          )
        case _ =>
          None

    /** The column of `child` that `ref` reads after new columns are added */
    private def offerAdded(child: Relation, added: List[Attribute], ref: Ref): Option[Ref] =
      added.filter(c => ref.is(Project.columnName(c, child.relationType))) match
        case Nil =>
          Some(ref)
        case SingleColumn(_, e, _) :: Nil =>
          refOf(e)
        case _ =>
          None

    private def offerProjected(p: Project, ref: Ref, name: String): Option[Relation] =
      val stars                                = starsOf(p.selectItems)
      def withInput(child: Relation): Project  = withChild(p, p.child, child)
      def isColumn(q: Option[String]): Boolean =
        hasUnknownColumns(p.child) ||
          InputColumn.of(p.child).exists(c => ref.is(c.name) && q.forall(c.isColumnOf))
      p.selectItems.filter(i => ref.is(Project.columnName(i, p.child.relationType))) match
        case SingleColumn(_, e, _) :: Nil if !stars.exists(isColumn) =>
          refOf(e)
            .flatMap(offer(p.child, _, name))
            .map { child =>
              val read = withInput(child)
              if hiddenInStars(p.selectItems, child, List(name)).nonEmpty then
                read
              else
                val text = NameExpr.fromString(name, p.span)
                read.copy(selectItems =
                  read.selectItems :+ SingleColumn(NameExpr.EmptyName, text, p.span)
                )
            }
        case Nil =>
          stars.filter(isColumn) match
            case q :: Nil =>
              offer(p.child, Ref(q.orElse(ref.qualifier), ref.name), name).map(withInput)
            case _ =>
              None
        case _ =>
          None

    private def offerJoined(j: Join, ref: Ref, name: String): Option[Relation] =
      def namesOf(r: Relation): Set[String] =
        r match
          case nested: Join =>
            namesOf(nested.left) ++ namesOf(nested.right)
          case f: FileScan =>
            Set(f.tableName.toLowerCase)
          case f: FileRef =>
            Set(scanOf(f).tableName.toLowerCase)
          case _ =>
            SqlGenerator.namesIn(r)

      def offerIn(isSide: Relation => Boolean, input: Ref): Option[Relation] =
        (isSide(j.left), isSide(j.right)) match
          case (true, false) =>
            offer(j.left, input, name).map(l => j.copy(left = l))
          case (false, true) =>
            offer(j.right, input, name).map(r => j.copy(right = r))
          case _ =>
            None

      ref.qualifier match
        case Some(q) =>
          offerIn(namesOf(_).contains(q.toLowerCase), ref)
        case None =>
          InputColumn.of(j).filter(c => ref.is(c.name)) match
            // The key of a full join has values of both inputs
            case c :: Nil if !(c.isMerged && c.source.isEmpty) =>
              offerIn(
                InputColumn
                  .ofJoinInput(_)
                  .exists(s => ref.is(s.name) && (!c.isMerged || c.source.forall(s.isColumnOf))),
                Ref(c.source.filter(_ => c.isMerged), ref.name)
              )
            case _ =>
              None
    end offerJoined

  end Rewriter

end CsvTextCasts
