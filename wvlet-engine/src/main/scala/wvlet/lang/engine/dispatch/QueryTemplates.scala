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
package wvlet.lang.engine.dispatch

import wvlet.lang.api.Span
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryTemplate
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.analyzer.AggregationFunctions
import wvlet.lang.engine.distributed.InputSize
import wvlet.lang.api.v1.query.TemplateScope
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.mutable

/**
  * Finds the template of a query from its compiled plan, with its models expanded, so that it is
  * known before an engine is chosen, for a query that any engine runs.
  *
  * The plan is written in a normal form that is only hashed: literals are left out, columns are
  * written as the expressions that compute them, and conditions are sorted. SQL and flow queries of
  * one plan are then equal, whatever their aliases and subqueries. A node without a rule here is
  * written with all of its fields, so an unknown difference separates templates and never merges
  * them
  */
object QueryTemplates:
  /** Raise this whenever the hash of a query changes */
  val Version: Int = 1

  /**
    * The template of a query, and the numbers of its plan. With `write`, of the statement that
    * writes its rows in that way ([[writeOf]]), which takes longer than to return them
    */
  def of(
      query: Relation,
      scope: TemplateScope,
      write: Option[String] = None
  ): (QueryTemplate, PlanFeatures) =
    val form = NormalForm()
    val text = form.write(query)
    (hash("plan", scope, text +: write.toSeq), form.features)

  /**
    * How `save` stores the rows of its query; None for one that stores none, or that changes rows
    * of a table, whose time isn't that of its query
    */
  def writeOf(save: Save): Option[String] =
    val stores =
      save match
        case a: AppendTo =>
          !a.isMerge
        case _: SaveTo | _: CreateTableAs | _: InsertInto | _: InsertOverwrite | _: Insert =>
          true
        case _ =>
          false
    val to =
      save.target match
        case _: StringLiteral =>
          "file"
        case _ =>
          "table"
    Option.when(stores)(s"${save.nodeName} ${to}")

  /**
    * The template of a flow stage by its name, which stays the same when its query is edited. Never
    * give it the id of a run or an attempt
    */
  def ofStage(project: String, flow: String, stage: String, scope: TemplateScope): QueryTemplate =
    hash("stage", scope, Seq(project, flow, stage))

  /**
    * `features` with the input of the query's optimized plan, whose [[InputSize]] mode selection
    * also uses. A number that some table doesn't tell stays unknown. `size` includes `computed`,
    * the scans of subqueries that the plan no longer has
    */
  def withInput(
      features: PlanFeatures,
      plan: RuntimePlan,
      size: InputSize,
      computed: Seq[RuntimePlan.Scan] = Nil
  ): PlanFeatures =
    val rows = (InputSize.scansOf(plan) ++ computed).map(_.source.estimatedRows)
    features.copy(
      inputBytes = Option.when(size.unknown == 0)(size.bytes),
      inputRows = Option.when(rows.forall(_.isDefined))(rows.flatten.sum)
    )

  private def hash(kind: String, scope: TemplateScope, parts: Seq[String]): QueryTemplate =
    // With their lengths, so that no two lists of parts give the same text
    val text = (Seq(kind, scope.owner, scope.profile) ++ parts)
      .map(p => s"${p.length}:${p}")
      .mkString
    QueryTemplate(Version, Encoding.sha256(text))

end QueryTemplates

/**
  * Writes one query in the normal form of [[QueryTemplates]]. The text must not leave the process
  */
private[dispatch] class NormalForm:
  import NormalForm.*

  private var ids        = 0
  private var scans      = 0
  private var joins      = 0
  private var aggregates = 0
  private var sorts      = 0
  private var windows    = 0
  private val shared     = mutable.ArrayBuffer.empty[String]
  // The texts that name a column of a source, and don't compute anything
  private val sourceColumns = mutable.Set.empty[String]

  private def sourceColumn(id: String, name: String): String =
    val text = s"${id}.${name}"
    sourceColumns += text
    text

  /** The numbers of the plan written */
  def features: PlanFeatures = PlanFeatures(scans, joins, aggregates, sorts, windows)

  def write(query: Relation): String =
    val r = rowsOf(query, Env())
    s"${shared.mkString(";")}|${r.output}|${r.text}"

  private def newId(): String =
    ids += 1
    s"t${ids}"

  /** The rows of `r`, a source with the given text, under a new id */
  private def source(text: String, r: Relation, qualifiers: Set[String] = Set.empty): Rows =
    val id   = newId()
    val tpe  = r.relationType
    val cols =
      tpe
        .fields
        .zipWithIndex
        .map { (f, i) =>
          val name = f.name.name.toLowerCase
          // VALUES names its columns only in some forms of a query
          val column =
            if f.name == Name.NoName || r.isInstanceOf[Values] then
              i.toString
            else
              name
          Col(qualifiers, name, sourceColumn(id, column))
        }
        .toVector
    val open =
      if tpe.hasUnknownColumns || cols.isEmpty then
        Vector(star(qualifiers, id))
      else
        Vector.empty
    Rows(Vector(s"${text} ${id}"), level = id, cols = cols ++ open)

  /** The columns of a source that the compiler doesn't know */
  private def star(qualifiers: Set[String], id: String): Col = Col(
    qualifiers,
    "*",
    sourceColumn(id, "*")
  )

  private def scan(name: String, r: Relation, details: Any*): Rows =
    scans += 1
    val full = name.toLowerCase
    val text =
      r match
        case _: FileScan | _: FileRef =>
          sourceName(name)
        case _ =>
          sourceName(full)
    source(
      (text +: details.filter(_ != None).map(field(_, Nil, Env()))).mkString(" "),
      r,
      Set(full, full.substring(full.lastIndexOf('.') + 1))
    )

  private def rowsOf(r: Relation, env: Env): Rows =
    r match
      case q: Query =>
        rowsOf(q.body, env)
      case b: BracedRelation =>
        rowsOf(b.child, env)
      case t: TestRelation =>
        rowsOf(t.child, env)
      case d: Debug =>
        rowsOf(d.child, env)
      case l: Lateral =>
        rowsOf(l.query, env)
      case p: PartitioningHint =>
        val in      = rowsOf(p.child, env)
        val options = p.partitionWriteOptions.map(field(_, List(in), env))
        in.sealedBy(s"hint[${options.mkString(",")}]", newId()).copy(order = in.order)
      case n: NamedRelation =>
        rowsOf(n.child, env).qualifiedBy(lower(n.name))
      case s: SelectAsAlias =>
        rowsOf(s.child, env).qualifiedBy(s.target.leafName.toLowerCase)
      case a: AliasedRelation =>
        aliased(a, env)
      case w: WithQuery =>
        rowsOf(w.queryBody, withCtes(w, env))
      case t: TableRef =>
        t.pin match
          case None =>
            env.ctes.get(t.name.fullName.toLowerCase) match
              case Some(c) =>
                readCte(c)
              case None =>
                scan(t.name.fullName, t)
          case pin =>
            scan(t.name.fullName, t, pin)
      case t: TableScan =>
        val cte =
          if t.name.schema.isEmpty && t.connectorName.isEmpty && t.pin.isEmpty then
            env.ctes.get(t.name.name.toLowerCase)
          else
            None
        cte.map(readCte).getOrElse(scan(t.name.fullName, t, t.connectorName, t.pin))
      case f: FileScan =>
        scan(f.path.unquotedValue, f)
      case f: FileRef =>
        scan(f.path.unquotedValue, f)
      case s: RawSQL =>
        scans += 1
        val sql =
          s.sql match
            case l: StringLiteral =>
              sqlText(l.unquotedValue)
            case e =>
              expr(e, Nil, env)
        source(s"sql(${sql},${s.connector.map(_.toLowerCase)})", s)
      case v: Values =>
        // Rows of literals are data, but others read tables or the columns of a lateral join
        val computed = v.rows.filterNot(isLiteral).map(expr(_, Nil, env))
        source(shorten(s"values(${(v.relationType.fields.size +: computed).mkString(";")})"), v)
      case f: TableFunctionCall =>
        scans += 1
        val args = f
          .args
          .map { a =>
            val value = sourceArgument(a.value, env)
            s"${a.name.map(_.name)}:${value}"
          }
        source(s"${f.name.fullName.toLowerCase}(${args.mkString(",")})", f)
      case f: Filter =>
        val in    = rowsOf(f.child, env)
        val below =
          if in.windowed then
            in.sealedBy("window", newId())
          else
            in
        below
          .filteredBy(conjuncts(f.filterExpr).map(expr(_, below, env)))
          .copy(filterNames =
            below.filterNames ++
              namesOf(f.filterExpr).filterNot(n => below.cols.exists(_.name == n))
          )
      case q: Qualify =>
        val in = rowsOf(q.child, env).sealedBy("window", newId())
        in.filteredBy(conjuncts(q.cond).map(ofInput(_, in, env)))
      case j: Join =>
        join(j, env)
      case g: GroupBy =>
        aggregates += 1
        val in   = rowsOf(g.child, env)
        val keys = g.groupingKeys.map(expr(_, in, env)).distinct.sorted
        in.sealedBy(s"group[${keys.mkString(",")}]${g.distinct}", newId()).copy(grouped = true)
      case a: Agg =>
        select(rowsOf(a.child, env), a.selectItems, aggregates = true, env)
      case c: Count =>
        aggregates += 1
        val in = rowsOf(c.child, env).sealedBy("group[]", newId())
        in.copy(cols = Vector(Col(Set.empty, "count", s"count(*)@${in.level}")))
      case p: Project =>
        select(rowsOf(p.child, env), p.selectItems, aggregates = false, env)
      case a: AddColumnsToRelation =>
        val (in, added) = newColumns(a.child, a.newColumns, env)
        in.copy(cols = replaced(in.cols, added) ++ added.filterNot(c => in.has(c.name)))
      case a: PrependColumnsToRelation =>
        val (in, added) = newColumns(a.child, a.newColumns, env)
        in.copy(cols = added.filterNot(c => in.has(c.name)) ++ replaced(in.cols, added))
      case t: Transform =>
        val (in, items) = newColumns(t.child, t.transformItems, env)
        in.copy(cols = items.filterNot(c => in.has(c.name)) ++ replaced(in.cols, items))
      case e: ExcludeColumnsFromRelation if !e.child.relationType.hasUnknownColumns =>
        val in = rowsOf(e.child, env)
        in.copy(cols = e.keep(in.cols.toList)(_.name).toVector, hidden = Vector.empty)
      case r: RenameColumnsFromRelation if !r.child.relationType.hasUnknownColumns =>
        val in    = rowsOf(r.child, env)
        val names = r.newNames(inputColumns(in))
        in.copy(cols =
          in.cols.zipWithIndex.map((c, i) => names.get(i).fold(c)(n => c.copy(name = lower(n))))
        )
      case s: ShiftColumns if !s.child.relationType.hasUnknownColumns =>
        val in = rowsOf(s.child, env)
        in.copy(cols = s.shift(inputColumns(in)).map(in.cols).toVector)
      case d: Distinct =>
        distinct(rowsOf(d.child, env))
      case d: Dedup =>
        distinct(rowsOf(d.child, env))
      case s: Sort =>
        sorts += 1
        val in = rowsOf(s.child, env)
        in.copy(order =
          s.orderBy
            .map { i =>
              val key =
                i.sortKey match
                  case LongLiteral(n, _, _) if n >= 1 && n <= in.cols.size && !in.isOpen =>
                    in.cols(n.toInt - 1).text
                  case k =>
                    position(k).getOrElse {
                      if s.readsInput && !k.isInstanceOf[NameExpr] then
                        ofInput(k, in, env)
                      else
                        expr(k, List(in), env)
                    }
              sortKey(key, i)
            }
            .toVector
        )
      case l: Limit =>
        limited(rowsOf(l.child, env), "limit")
      case l: UnresolvedLimit =>
        limited(rowsOf(l.child, env), "limit")
      case o: Offset =>
        limited(rowsOf(o.child, env), "offset")
      case c: Concat =>
        setOperation("union", unionInputs(c, isDistinct = false), isDistinct = false, env)
      case u: Union =>
        setOperation("union", unionInputs(u, u.isDistinct), u.isDistinct, env)
      case i: Intersect =>
        setOperation("intersect", i.children, i.isDistinct, env)
      case e: Except =>
        setOperation("except", e.children, e.isDistinct, env)
      case other =>
        // Everything it holds, over the columns of its inputs
        val inputs =
          other
            .children
            .collect { case c: Relation =>
              rowsOf(c, env)
            }
            .toList
        val fields = other
          .productIterator
          .filterNot(f => other.children.exists(c => f.asInstanceOf[AnyRef] eq c))
          .map(field(_, inputs, env))
        val children = inputs.map(i => s"${i.output}|${i.text}|${tablesOf(i)}")
        // The tables that names above may still tell apart
        val tables = inputs.flatMap(_.cols.map(_.qualifiers)).distinct
        source(
          shorten(s"${other.productPrefix}(${(children ++ fields).mkString(";")})"),
          other,
          if tables.size == 1 then
            tables.head
          else
            Set.empty
        )

  end rowsOf

  /** An argument of a table function, whose texts often are the paths or names of what it reads */
  private def sourceArgument(e: Expression, env: Env): String =
    e match
      case l: StringLiteral =>
        sourceName(l.unquotedValue)
      case a: ArrayConstructor =>
        a.children.map(sourceArgument(_, env)).mkString("[", ",", "]")
      case _ =>
        expr(e, Nil, env)

  private def aliased(a: AliasedRelation, env: Env): Rows =
    val child = rowsOf(a.child, env)
    val in    =
      if child.order.isEmpty then
        child
      else
        child.sealedBy("sorted", newId())
    val names = a.columnNames.getOrElse(Nil).map(_.name.name.toLowerCase).toVector
    val named =
      in.cols match
        case Vector(c) if c.isStar && names.nonEmpty && sourceColumns.contains(c.text) =>
          // A source that doesn't name its columns
          val id = c.text.stripSuffix(".*")
          in.copy(cols =
            names.zipWithIndex.map((n, i) => Col(Set.empty, n, sourceColumn(id, i.toString)))
          )
        case cols if in.isOpen && names.nonEmpty =>
          // Which columns the names are for isn't known
          in.sealedBy(s"names[${names.mkString(",")}]", newId())
        case cols =>
          in.copy(cols =
            cols.zipWithIndex.map((c, i) => c.copy(name = names.applyOrElse(i, _ => c.name)))
          )
    named.qualifiedBy(lower(a.alias))

  private def join(j: Join, env: Env): Rows =
    joins += 1
    val l = rowsOf(j.left, env)
    // A lateral input reads the columns of the left one
    val r     = rowsOf(j.right, env.withOuter(l))
    val level = newId()
    // An expression computed below an outer join is null in the rows without a match, and one
    // computed above it may not be
    def nullable(cols: Vector[Col], side: String): Vector[Col] = cols.map(c =>
      if sourceColumns.contains(c.text) then
        c
      else
        c.copy(text = shorten(s"${level}${side}(${c.text})"))
    )
    val left =
      j.joinType match
        case JoinType.RightOuterJoin | JoinType.FullOuterJoin =>
          nullable(l.cols, "l")
        case _ =>
          l.cols
    val right =
      j.joinType match
        case JoinType.LeftOuterJoin | JoinType.FullOuterJoin =>
          nullable(r.cols, "r")
        case _ =>
          r.cols
    val both = Rows(l.sources ++ r.sources, level = level, cols = left ++ right)
    // Also the key columns of a join below that aren't in its output
    val named = l.joined ++ r.joined ++ both.cols

    def pairs(keys: List[String]): (List[String], Vector[Col]) =
      // The key columns once: the value of the side that has a row
      def merged(c: Col): Col =
        val other = column(c.name, None, both.copy(cols = right))
        j.joinType match
          case JoinType.RightOuterJoin =>
            Col(Set.empty, c.name, other)
          case JoinType.FullOuterJoin =>
            Col(Set.empty, c.name, shorten(s"coalesce(${c.text},${other})"))
          case _ =>
            c
      (
        keys.map(k => equal(column(k, None, l), column(k, None, r))),
        left.map { c =>
          if keys.contains(c.name) then
            merged(c)
          else
            c
        } ++ right.filterNot(c => keys.contains(c.name))
      )
    val (on, cols) =
      j.cond match
        case NoJoinCriteria =>
          (Nil, both.cols)
        case u: JoinOnTheSameColumns =>
          pairs(u.columns.map(lower))
        case JoinOn(e, _) =>
          (conjuncts(e).map(expr(_, l.beside(r, level), env)), both.cols)
        case JoinOnEq(keys, _) =>
          (keys.toList.map(expr(_, l.beside(r, level), env)), both.cols)
        case n: NaturalJoin =>
          j.naturalKeys
            .map(ks => pairs(ks.map(_.toLowerCase)))
            .getOrElse((List("natural"), both.cols))
    val isInner =
      j.joinType == JoinType.InnerJoin || j.joinType == JoinType.CrossJoin ||
        j.joinType == JoinType.ImplicitJoin
    val rows = both.copy(cols = cols, hidden = named, isJoin = true)
    if isInner && !j.asof && !l.windowed && !r.windowed && l.order.isEmpty && r.order.isEmpty &&
      on != List("natural")
    then
      rows.copy(filters = l.filters ++ r.filters).filteredBy(on)
    else
      val conds = on.distinct.sorted.mkString(" and ")
      rows.copy(sources =
        Vector(shorten(s"${j.joinType}${j.asof}[${conds}]((${l.text}),(${r.text}))"))
      )

  end join

  private def select(in: Rows, items: List[Attribute], aggregates: Boolean, env: Env): Rows =
    val rows =
      if !in.grouped && (aggregates || items.exists(hasAggregate)) then
        this.aggregates += 1
        in.sealedBy("group[]", newId())
      else
        in
    expanded(
      rows.copy(
        cols = items
          .toVector
          .flatMap(columnsOf(_, rows, env))
          .map { c =>
            // A filter may read this column by its name
            if rows.filterNames(c.name) && !isColumn(c, c.name) then
              c.copy(text = s"${c.name}:=${c.text}")
            else
              c
          },
        hidden = rows.cols ++ rows.hidden,
        grouped = false,
        windowed = rows.windowed || items.exists(hasWindow),
        isJoin = false,
        filterNames = Set.empty
      ),
      items
    )

  private def isColumn(c: Col, name: String): Boolean =
    c.text == s"?${name}" || sourceColumns.contains(c.text) && c.text.endsWith(s".${name}")

  /** `in`, whose rows calls such as unnest(...) among `items` multiply */
  private def expanded(in: Rows, items: List[Attribute]): Rows =
    if items.exists(hasExpansion) then
      in.sealedBy(s"expand[${in.output}]", newId())
    else
      in

  private def newColumns(child: Relation, items: List[Attribute], env: Env): (Rows, Vector[Col]) =
    val in    = rowsOf(child, env)
    val added = items.toVector.flatMap(columnsOf(_, in, env))
    val rows  = in.copy(windowed = in.windowed || items.exists(hasWindow))
    if items.exists(hasExpansion) then
      (rows.sealedBy(s"expand[${added.map(_.text).mkString(",")}]", newId()), added)
    else
      (rows, added)

  private def replaced(cols: Vector[Col], by: Vector[Col]): Vector[Col] = cols.map(c =>
    by.find(_.name == c.name).getOrElse(c)
  )

  private def columnsOf(item: Attribute, in: Rows, env: Env): Vector[Col] =
    def star(qualifier: Option[String]): Vector[Col] =
      def of(cols: Vector[Col]) = cols.filter(c => qualifier.forall(c.qualifiers.contains))
      // With the keys of USING, which the columns of the join have only once
      Seq(of(in.cols), of(in.hidden)).maxBy(_.size * qualifier.size)
    def column(name: NameExpr, e: Expression): Vector[Col] =
      val leaf =
        if !name.isEmpty then
          lower(name)
        else
          e match
            case n: NameExpr =>
              lower(n)
            case _ =>
              ""
      Vector(Col(Set.empty, leaf, shorten(expr(e, in, env))))
    item match
      case SingleColumn(_, _: Wildcard, _) =>
        star(None)
      case SingleColumn(_, DotRef(q: NameExpr, _: Wildcard, _, _), _) =>
        star(Some(lower(q)))
      case a: AllColumns =>
        star(None)
      case SingleColumn(name, e, _) =>
        column(name, e)
      case Alias(name, e, _) =>
        column(name, e)
      case other =>
        Vector(Col(Set.empty, other.nameExpr.leafName.toLowerCase, expr(other, in, env)))

  end columnsOf

  private def distinct(in: Rows): Rows =
    aggregates += 1
    in.sealedBy(s"distinct[${in.output}]", newId())

  // Which rows a limit keeps depends on their order
  private def limited(in: Rows, op: String): Rows = in.sealedBy(op, newId()).copy(order = in.order)

  private def setOperation(
      op: String,
      inputs: Seq[LogicalPlan],
      isDistinct: Boolean,
      env: Env
  ): Rows =
    val rows = inputs.collect { case r: Relation =>
      rowsOf(r, env)
    }
    val id    = newId()
    val texts = rows.map(r => s"${r.output}|${r.text}")
    Rows(
      Vector(shorten(s"${op}${isDistinct}(${texts.mkString(";")})") + s" ${id}"),
      level = id,
      cols =
        if rows.exists(_.isOpen) then
          Vector(star(Set.empty, id))
        else
          rows
            .head
            .cols
            .zipWithIndex
            .map((c, i) => Col(Set.empty, c.name, sourceColumn(id, i.toString)))
    )

  private def withCtes(w: WithQuery, env: Env): Env =
    val names                          = w.queryDefs.map(d => lower(d.alias))
    val reads                          = mutable.Map.empty[String, Int].withDefaultValue(0)
    def count(plan: LogicalPlan): Unit = plan
      .collectAllNodes
      .foreach {
        case t: TableRef =>
          reads(t.name.fullName.toLowerCase) += 1
        case t: TableScan =>
          reads(t.name.name.toLowerCase) += 1
        case _ =>
      }
    (w.queryBody :: w.queryDefs).foreach(count)
    if w.readsItself then
      val all = names.map(n => Cte(n, None, env, isRecursive = true, reads(n)))
      val in  = env.withCtes(names.zip(all).toMap)
      all.zip(w.queryDefs).foreach((c, d) => c.define(d, in))
      in
    else
      w.queryDefs
        .foldLeft(env) { (e, d) =>
          val n = lower(d.alias)
          e.withCtes(Map(n -> Cte(n, Some(d), e, isRecursive = false, reads(n))))
        }

  private def readCte(c: Cte): Rows =
    if c.reads == 1 && !c.isRecursive then
      rowsOf(c.definition.get, c.env)
    else
      if c.index < 0 then
        // Before its body, which may read it
        c.index = shared.size
        shared += ""
        val names = c.definition.get.relationType.fields.map(_.name.name.toLowerCase).toVector
        c.columns = names
        val body = rowsOf(c.definition.get, c.env)
        shared(c.index) = shorten(s"${body.output}|${body.text}")
      val id = newId()
      Rows(
        Vector(s"with${c.index} ${id}"),
        level = id,
        cols =
          if c.columns.isEmpty || c.definition.get.relationType.hasUnknownColumns then
            Vector(star(Set(c.name), id))
          else
            c.columns.zipWithIndex.map((n, i) => Col(Set(c.name), n, sourceColumn(id, i.toString)))
      )

  // Expressions

  private def expr(e: Expression, in: Rows, env: Env): String = expr(e, List(in.asInput), env)

  /** The sources that each table name stands for, once there are several */
  private def tablesOf(in: Rows): String =
    val tables = in.cols.flatMap(c => c.qualifiers.map(_ -> c.text)).groupMap(_._1)(_._2)
    if in.cols.map(_.qualifiers).distinct.size <= 1 then
      ""
    else
      tables.toSeq.sortBy(_._1).map((t, cs) => s"${t}=${cs.mkString(",")}").mkString(";")

  /** The row of the table `name`, as in `count(t.*)` or `to_json(t)` */
  private def rowOf(name: String, scopes: List[Rows]): Option[String] = scopes
    .iterator
    .map(r => (r.cols ++ r.joined).filter(_.qualifiers(name)))
    .find(_.nonEmpty)
    .map(cs => shorten(s"row(${cs.map(_.text).distinct.mkString(",")})"))

  private def column(name: String, qualifier: Option[String], in: Rows): String = find(
    name,
    qualifier,
    List(in)
  ).getOrElse(s"?${name}")

  /**
    * What computes the column `name`, in the innermost of `scopes` that has it. A scope with
    * several tables of unknown columns may have it, so the outer ones aren't searched then
    */
  private def find(name: String, qualifier: Option[String], scopes: List[Rows]): Option[String] =
    def in(cols: Vector[Col]): Option[String] =
      val ofTable = cols.filter(c => qualifier.forall(c.qualifiers.contains))
      ofTable
        .find(c => c.name == name && !c.isStar)
        .map(_.text)
        .orElse {
          ofTable.filter(_.isStar).distinctBy(_.text) match
            case Vector() =>
              None
            case Vector(c) if sourceColumns.contains(c.text) =>
              Some(sourceColumn(c.text.stripSuffix(".*"), name))
            case Vector(c) =>
              Some(s"${c.text}.${name}")
            case _ =>
              Some(s"?${name}")
        }
    scopes.iterator.flatMap(r => in(r.cols).orElse(in(r.hidden))).nextOption()

  /** `e`, whose names read the input of the last projection before its output, as in SQL */
  private def ofInput(e: Expression, in: Rows, env: Env): String =
    val text = expr(e, in.copy(cols = in.hidden ++ in.cols, hidden = Vector.empty), env)
    // A name of both, where whether the input has it isn't known
    val input     = in.copy(cols = in.hidden, hidden = Vector.empty)
    val isUnclear = namesOf(e).exists(n =>
      in.cols.exists(c => c.name == n && c.text != column(n, None, input))
    )
    if in.hidden.exists(_.isStar) && isUnclear then
      s"input ${text}"
    else
      text

  private def expr(e: Expression, in: List[Rows], env: Env): String =
    def loop(x: Expression): String        = expr(x, in, env)
    def all(xs: Seq[Expression]): String   = xs.map(loop).mkString(",")
    def oneOf(xs: Seq[Expression]): String =
      val values = xs.flatMap {
        case l: ListExpr =>
          l.exprs
        case x =>
          List(x)
      }
      values.map(loop).distinct.sorted.mkString(",")
    def subquery(r: Relation): String =
      val rows = rowsOf(r, env.copy(outer = in ++ env.outer))
      s"(${rows.output}|${rows.text})"
    def call(name: String, args: Seq[String]): String =
      s"${name.toLowerCase}(${args.mkString(",")})"
    def less(op: String, l: Expression, r: Expression) = s"(${loop(l)}${op}${loop(r)})"
    e match
      case NullLiteral(_) =>
        "null"
      case g: GenericLiteral =>
        cast("?", g.literalType)
      case _: Literal =>
        "?"
      case p: ParenthesizedExpression =>
        loop(p.child)
      case t: TypedExpression =>
        loop(t.child)
      case k: UnresolvedGroupingKey =>
        position(k.child).getOrElse(loop(k.child))
      case a: ArithmeticUnaryExpr =>
        loop(a.child) match
          case "?" =>
            "?"
          case x =>
            s"(${a.sign}${x})"
      case w: Wildcard =>
        "*"
      case i: Identifier =>
        val name   = i.leafName.toLowerCase
        val scopes = in ++ env.outer
        find(name, None, scopes) match
          case Some(c) if c != s"?${name}" =>
            c
          case _ =>
            rowOf(name, scopes).getOrElse(s"?${name}")
      case DotRef(q: NameExpr, _: Wildcard, _, _) if rowOf(lower(q), in ++ env.outer).isDefined =>
        rowOf(lower(q), in ++ env.outer).get
      case DotRef(q, _: Wildcard, _, _) =>
        s"${loop(q)}.*"
      case DotRef(q: NameExpr, n, _, _) =>
        val name = lower(n)
        find(name, Some(q.fullName.toLowerCase), in ++ env.outer)
          .orElse(find(name, Some(lower(q)), in ++ env.outer))
          .getOrElse(s"${loop(q)}.${name}")
      case DotRef(q, n, _, _) =>
        s"${loop(q)}.${lower(n)}"
      case Eq(l, r, _) =>
        equal(loop(l), loop(r))
      case NotEq(l, r, _) =>
        s"not ${equal(loop(l), loop(r))}"
      case GreaterThan(l, r, _) =>
        less("<", r, l)
      case GreaterThanOrEq(l, r, _) =>
        less("<=", r, l)
      case LessThan(l, r, _) =>
        less("<", l, r)
      case LessThanOrEq(l, r, _) =>
        less("<=", l, r)
      case a: And =>
        s"(${conjuncts(a).map(loop).distinct.sorted.mkString(" and ")})"
      case o: Or =>
        s"(${disjuncts(o).map(loop).distinct.sorted.mkString(" or ")})"
      case In(a, list, _) =>
        s"${loop(a)} in(${oneOf(list)})"
      case NotIn(a, list, _) =>
        s"${loop(a)} not in(${oneOf(list)})"
      case s: SubQueryExpression =>
        subquery(s.query)
      case Cast(x, t, tryCast, _) =>
        if tryCast then
          s"try_${cast(loop(x), t)}"
        else
          cast(loop(x), t)
      case Not(c, _) =>
        s"not ${loop(c)}"
      case IsNull(c, _) =>
        // As `c = null` of a flow query
        equal("null", loop(c))
      case IsNotNull(c, _) =>
        s"not ${equal("null", loop(c))}"
      case Like(l, r, escape, _) =>
        s"${loop(l)} like ${loop(r)}${escape.fold("")(loop)}"
      case NotLike(l, r, escape, _) =>
        s"not ${loop(l)} like ${loop(r)}${escape.fold("")(loop)}"
      case Between(x, l, r, _) =>
        s"${loop(x)} between ${loop(l)} and ${loop(r)}"
      case NotBetween(x, l, r, _) =>
        s"not ${loop(x)} between ${loop(l)} and ${loop(r)}"
      case l: ListExpr =>
        s"[${all(l.exprs)}]"
      case l: LambdaExpr =>
        val id     = newId()
        val params =
          l.args.zipWithIndex.map((a, i) => Col(Set.empty, lower(a), s"${id}.${i}")).toVector
        s"${params.size}->${expr(
            l.body,
            Rows(Vector.empty, level = levelOf(in), cols = params) :: in,
            env
          )}"
      case InRelation(a, r, _) =>
        s"${loop(a)} in(${subquery(r)})"
      case NotInRelation(a, r, _) =>
        s"${loop(a)} not in(${subquery(r)})"
      case Rollup(keys, _) =>
        s"rollup(${all(keys)})"
      case Cube(keys, _) =>
        s"cube(${all(keys)})"
      case s: InterpolatedString =>
        // The values take the place of one character each, since a quoted text may contain one
        val values = s.parts.filterNot(_.isInstanceOf[StringPart])
        val marks  = values.indices.map(i => (0xe000 + i).toChar.toString)
        val next   = marks.iterator
        val sql    = sqlText(
          s.parts
            .map {
              case p: StringPart =>
                p.value
              case _ =>
                next.next()
            }
            .mkString
        )
        val filled =
          marks
            .zip(values)
            .foldLeft(sql) { case (t, (mark, v)) =>
              val value =
                v match
                  case l: ListExpr if t.contains(s" in(${mark})") =>
                    oneOf(l.exprs)
                  case l: ListExpr =>
                    all(l.exprs)
                  case _ =>
                    loop(v)
              t.replace(mark, value)
            }
        val text =
          if hasWindow(s) || hasAggregate(s) then
            s"${filled}@${levelOf(in)}"
          else
            filled
        countWindow(windowInText.findFirstIn(text).isDefined)
        if s.prefix.leafName == "sql" then
          text
        else
          s"${s.prefix.leafName}(${text})"
      case f: FunctionArg =>
        val name = f.name.fold("")(n => s"${n.name.toLowerCase}:")
        val rows =
          if f.isDistinct then
            "distinct "
          else
            ""
        val order =
          if f.orderBy.isEmpty then
            ""
          else
            s" order by ${f.orderBy.map(i => sortKey(loop(i.sortKey), i)).mkString(",")}"
        s"${name}${rows}${loop(f.value)}${order}"
      case f: FunctionApply =>
        val (name, receiver) =
          f.base match
            case i: Identifier =>
              (i.leafName, Nil)
            case DotRef(q: NameExpr, n, _, _) if (namesOf(q) + lower(q)).forall { x =>
                  find(x, None, in ++ env.outer).isEmpty && rowOf(x, in ++ env.outer).isEmpty
                } =>
              // A function of a schema
              (s"${q.fullName}.${n.leafName}", Nil)
            case DotRef(q, n, _, _) =>
              (n.leafName, List(loop(q)))
            case b =>
              (loop(b), Nil)
        val rest = f.window.toSeq ++ f.filter
        countWindow(f.window.isDefined)
        // Of which rows
        val level =
          if f.window.isDefined || isAggregate(name) then
            s"@${levelOf(in)}"
          else
            ""
        s"${call(name, receiver ++ f.args.map(loop))}${rest
            .map(loop)
            .mkString(" ", " ", "")
            .trim}${level}"
      case w: WindowApply =>
        countWindow(true)
        s"${loop(w.base)}${loop(w.window)}${w.nullTreatment.getOrElse("")}@${levelOf(in)}"
      case other: Product =>
        s"${other.productPrefix}(${other.productIterator.map(field(_, in, env)).mkString(";")})"
      case other =>
        s"${other.getClass.getName}(${all(other.children)})"
    end match

  end expr

  private def levelOf(in: List[Rows]): String = in.headOption.fold("")(_.level)

  private def countWindow(isWindow: Boolean): Unit =
    if isWindow then
      windows += 1

  /** A field of a node without a rule */
  private def field(x: Any, in: List[Rows], env: Env): String =
    x match
      case _: Span =>
        ""
      case r: Relation =>
        val rows = rowsOf(r, env.copy(outer = in ++ env.outer))
        s"(${rows.output}|${rows.text})"
      case e: Expression =>
        expr(e, in, env)
      case t: DataType =>
        // Of relations, it holds generated names
        t match
          case _: wvlet.lang.model.RelationType =>
            ""
          case _ =>
            t.toString
      case Some(v) =>
        s"some(${field(v, in, env)})"
      case xs: Iterable[?] =>
        xs.map(field(_, in, env)).mkString("[", ",", "]")
      case b: Boolean =>
        b.toString
      case _: Number =>
        "?"
      case s: String =>
        sourceName(s)
      case p: Product =>
        s"${p.productPrefix}(${p.productIterator.map(field(_, in, env)).mkString(",")})"
      case other =>
        String.valueOf(other)

end NormalForm

private[dispatch] object NormalForm:
  // A date in the name of a table or file, as of daily ones
  private val dateInName =
    "(?:19|20)\\d{2}[-_/.]?(?:0[1-9]|1[0-2])[-_/.]?(?:0[1-9]|[12]\\d|3[01])".r

  // The parameters of a signed URL, which change without the file
  private val signature =
    "(?i)(?:x-amz-|x-goog-|awsaccesskeyid=|googleaccessid=|signature=|sig=|expires=|policy=|key-pair-id=|token=|s[eptvrk]=)"
      .r

  private val windowInText = "\\bover ?\\(".r
  private val callInText   = "\\b(\\w+) ?\\(".r

  // Functions that give several rows or columns for one
  private val expanding = Set("columns", "unnest", "explode", "posexplode", "flatten", "inline")

  private def isAggregate(name: String): Boolean =
    AggregationFunctions.isAggregateCall(name) || AggregationFunctions.followsOrder(name) ||
      name.equalsIgnoreCase("collect_set")

  /** The names without a table that `e` reads, or may read */
  private def namesOf(e: Expression): Set[String] =
    e match
      case i: Identifier =>
        Set(lower(i))
      case DotRef(q, _, _, _) =>
        namesOf(q)
      case _: SubQueryExpression =>
        Set.empty
      case _ =>
        e.children.flatMap(namesOf).toSet

  private def hasExpansion(e: Expression): Boolean =
    e match
      case _: SubQueryExpression =>
        false
      case FunctionApply(n: NameExpr, _, _, _, _, _) if expanding(lower(n)) =>
        true
      case StringPart(s, _) =>
        callInText.findAllMatchIn(s.toLowerCase).exists(m => expanding(m.group(1)))
      case _ =>
        e.children.exists(hasExpansion)

  private def lower(n: NameExpr): String = n.leafName.toLowerCase

  private def equal(l: String, r: String): String =
    if l <= r then
      s"(${l}=${r})"
    else
      s"(${r}=${l})"

  private def sortKey(key: String, i: SortItem): String =
    val direction =
      if i.ordering.contains(SortOrdering.Descending) then
        " desc"
      else
        ""
    s"${key}${direction}${i.nullOrdering.fold("")(n => s" ${n.expr}")}"

  private def cast(value: String, t: DataType): String =
    val name =
      t.toString match
        case "string" =>
          "varchar"
        case "long" =>
          "bigint"
        case n =>
          n
    s"cast(${value} as ${name})"

  /** The name of a table or file, where the date of a daily one is left out */
  private def sourceName(name: String): String =
    val path =
      name.indexOf('?') match
        case i if i >= 0 && name.startsWith("http") =>
          val params = name
            .substring(i + 1)
            .split('&')
            .filterNot(signature.findPrefixOf(_).isDefined)
          s"${name.substring(0, i)}?${params.mkString("&")}"
        case _ =>
          name
    dateInName.replaceAllIn(path, "<date>")

  /** SQL text without its literals and layout */
  private def sqlText(sql: String): String =
    val tokens = sqlTokens(sql)
    val out    = StringBuilder()
    // Of each open parenthesis: whether it is in the keys of ORDER BY or GROUP BY, and whether its
    // texts name files
    var frames               = List((false, false))
    var last                 = ""
    def next(i: Int): String = tokens.applyOrElse(i, _ => "")
    tokens
      .indices
      .foreach { i =>
        val token           = tokens(i)
        val (keys, isFiles) = frames.head
        val text            =
          token.head match
            case '\'' =>
              val value  = token.drop(1)
              val isPath =
                (last == "from" || last == "join") && value.exists(c => c == '/' || c == '.') &&
                  !value.exists(_.isWhitespace)
              if isFiles || isPath then
                s"'${sourceName(value)}'"
              else
                "?"
            case c if c.isDigit =>
              // A key that is a number is the position of a column
              val isAlone = next(i + 1).forall(c => c.isLetter || c == ',' || c == ')' || c == ';')
              if keys && (last == "by" || last == ",") && isAlone then
                s"#${token}"
              else
                "?"
            case _ =>
              token
        token match
          case "(" =>
            frames =
              (false, last.startsWith("read_") || last.endsWith("_scan") || isFiles) :: frames
          case ")" if frames.size > 1 =>
            frames = frames.tail
          case "by" =>
            frames = (last == "order" || last == "group", isFiles) :: frames.tail
          case t if keys && endsKeys(t) =>
            frames = (false, isFiles) :: frames.tail
          case _ =>
        if out.nonEmpty && !isTight(token) && !isTight(last) then
          out.append(' ')
        out.append(text)
        last = token
      }
    out.toString

  end sqlText

  private val endsKeys = Set(
    "limit",
    "offset",
    "having",
    "qualify",
    "union",
    "intersect",
    "except",
    "fetch",
    "window",
    "rows",
    "range",
    "order"
  )

  // Without a space around it
  private def isTight(token: String): Boolean = token.length == 1 && "()[],.;".contains(token)

  /** The tokens of a SQL text. One that starts with `'` is a quoted text without its last quote */
  private def sqlTokens(sql: String): IndexedSeq[String] =
    val tokens                                        = IndexedSeq.newBuilder[String]
    var i                                             = 0
    def skipWhile(from: Int)(f: Char => Boolean): Int =
      val end = sql.indexWhere(!f(_), from)
      if end < 0 then
        sql.length
      else
        end
    def after(end: String): Int =
      sql.indexOf(end, i + 1) match
        case -1 =>
          sql.length
        case at =>
          at + end.length
    while i < sql.length do
      val start = i
      sql(i) match
        case c if c.isWhitespace =>
          i += 1
        case '-' if sql.startsWith("--", i) =>
          i = after("\n")
        case '/' if sql.startsWith("/*", i) =>
          i = after("*/")
        case '\'' =>
          i = after("'")
          while i < sql.length && sql(i) == '\'' do
            i = after("'")
          tokens += s"'${sql.substring(start + 1, math.max(start + 1, i - 1))}"
        case c @ ('"' | '`') =>
          i = after(c.toString)
          tokens += sql.substring(start, i)
        case c if c.isDigit =>
          i = skipWhile(i)(c => c.isLetterOrDigit || c == '.')
          tokens += sql.substring(start, i)
        case c if c.isLetter || c == '_' =>
          i = skipWhile(i)(c => c.isLetterOrDigit || c == '_' || c == '$')
          tokens += dateInName.replaceAllIn(sql.substring(start, i).toLowerCase, "<date>")
        case c if operator(c) =>
          i = skipWhile(i)(operator)
          tokens += sql.substring(start, i)
        case c =>
          i += 1
          tokens += c.toString
    tokens.result()

  end sqlTokens

  private val operator: Set[Char] = "+-*/%<>=!|&^~:".toSet

  // Columns are written into what reads them, so a chain of projections could grow exponentially
  private def shorten(text: String): String =
    if text.length <= 512 then
      text
    else
      Encoding.sha256(text)

  /** The column number that a key of ORDER BY or GROUP BY gives, which isn't a value */
  private def position(key: Expression): Option[String] =
    key match
      case LongLiteral(n, _, _) =>
        Some(s"#${n}")
      case _ =>
        None

  /** The inputs of a union, and of those directly below it */
  private def unionInputs(r: LogicalPlan, isDistinct: Boolean): List[LogicalPlan] =
    r match
      case c: Concat if !isDistinct =>
        c.children.flatMap(unionInputs(_, isDistinct)).toList
      case u: Union if u.isDistinct == isDistinct =>
        u.children.flatMap(unionInputs(_, isDistinct)).toList
      case q: Query =>
        unionInputs(q.body, isDistinct)
      case b: BracedRelation =>
        unionInputs(b.child, isDistinct)
      case other =>
        List(other)

  private def inputColumns(in: Rows): List[InputColumn] =
    in.cols.map(c => InputColumn(c.name, c.qualifiers.toList, None)).toList

  private def isLiteral(e: Expression): Boolean =
    e match
      case _: Literal =>
        true
      case _: ArrayConstructor | _: ParenthesizedExpression | _: ArithmeticUnaryExpr |
          _: TypedExpression =>
        e.children.forall(isLiteral)
      case _ =>
        false

  private def conjuncts(e: Expression): List[Expression] =
    e match
      case And(l, r, _) =>
        conjuncts(l) ++ conjuncts(r)
      case p: ParenthesizedExpression =>
        conjuncts(p.child)
      case _ =>
        List(e)

  private def disjuncts(e: Expression): List[Expression] =
    e match
      case Or(l, r, _) =>
        disjuncts(l) ++ disjuncts(r)
      case p: ParenthesizedExpression =>
        disjuncts(p.child)
      case _ =>
        List(e)

  private def hasWindow(e: Expression): Boolean =
    e match
      case _: WindowApply =>
        true
      case f: FunctionApply if f.window.isDefined =>
        true
      case StringPart(s, _) =>
        windowInText.findFirstIn(s.toLowerCase).isDefined
      case _: SubQueryExpression =>
        false
      case _ =>
        e.children.exists(hasWindow)

  private def hasAggregate(e: Expression): Boolean =
    e match
      case _: SubQueryExpression =>
        false
      case _ if hasWindow(e) =>
        false
      case FunctionApply(i: Identifier, _, _, _, _, _) if isAggregate(i.leafName) =>
        true
      case StringPart(s, _) =>
        callInText.findAllMatchIn(s.toLowerCase).exists(m => isAggregate(m.group(1)))
      case _ =>
        e.children.exists(hasAggregate)

  /** A column: its name, the tables that may qualify it, and what computes it */
  private case class Col(qualifiers: Set[String], name: String, text: String):
    /** Whether it stands for columns that the compiler doesn't know */
    def isStar: Boolean = name == "*"

  /**
    * The rows of a relation: those of the product of `sources` for which all of `filters` are true
    *
    * @param level
    *   The rows that a window or aggregate function over these ones reads. Another one after a
    *   limit, a GROUP BY, a join, and so on
    * @param hidden
    *   The columns below a projection, which ORDER BY may still read
    * @param grouped
    *   Whether the next projection computes the aggregates of a GROUP BY
    * @param windowed
    *   Whether a window function reads these rows, so that a filter above it isn't one of `filters`
    * @param isJoin
    *   Whether `hidden` holds the columns of a join's inputs
    * @param filterNames
    *   The names in filters that aren't known to be columns. SQL's HAVING may read an output column
    */
  private case class Rows(
      sources: Vector[String],
      filters: Vector[String] = Vector.empty,
      level: String,
      cols: Vector[Col] = Vector.empty,
      order: Vector[String] = Vector.empty,
      hidden: Vector[Col] = Vector.empty,
      grouped: Boolean = false,
      windowed: Boolean = false,
      isJoin: Boolean = false,
      filterNames: Set[String] = Set.empty
  ):
    def text: String =
      val sorted =
        if order.isEmpty then
          ""
        else
          s" order by ${order.mkString(",")}"
      s"${sources.mkString(",")} where ${filters.distinct.sorted.mkString(" and ")}${sorted}"

    def output: String = cols.map(_.text).mkString(",")

    def isOpen: Boolean = cols.exists(_.isStar)

    /** The columns of a join's inputs, as its condition reads them */
    def beside(right: Rows, level: String): Rows = Rows(
      Vector.empty,
      level = level,
      cols = cols ++ right.cols,
      hidden = joined ++ right.joined,
      isJoin = true
    )

    /** The columns of a join's inputs, which only qualified names tell apart */
    def joined: Vector[Col] =
      if isJoin then
        hidden
      else
        Vector.empty

    /** As a relation above reads them */
    def asInput: Rows = copy(hidden = joined)

    def has(column: String): Boolean = cols.exists(_.name == column)

    def filteredBy(conds: Seq[String]): Rows = copy(filters = filters ++ conds)

    /** The rows as a single source, which no filter above moves into */
    def sealedBy(op: String, level: String): Rows = copy(
      level = level,
      sources = Vector(shorten(s"${op}(${text})")),
      filters = Vector.empty,
      order = Vector.empty,
      grouped = false,
      windowed = false
    )

    def qualifiedBy(name: String): Rows = copy(
      cols = cols.map(_.copy(qualifiers = Set(name))),
      hidden = Vector.empty,
      isJoin = false
    )

  end Rows

  /** What a relation can refer to: queries of WITH clauses, and the rows of outer queries */
  private case class Env(ctes: Map[String, Cte] = Map.empty, outer: List[Rows] = Nil):
    def withCtes(more: Map[String, Cte]): Env = copy(ctes = ctes ++ more)
    def withOuter(r: Rows): Env               = copy(outer = r :: outer)

  /** A query of a WITH clause, written once when `reads` is more than one */
  private class Cte(
      val name: String,
      var definition: Option[AliasedRelation],
      var env: Env,
      val isRecursive: Boolean,
      val reads: Int
  ):
    var index: Int              = -1
    var columns: Vector[String] = Vector.empty

    def define(d: AliasedRelation, in: Env): Unit =
      definition = Some(d)
      env = in

end NormalForm
