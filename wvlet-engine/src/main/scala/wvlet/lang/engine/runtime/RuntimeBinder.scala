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
package wvlet.lang.engine.runtime

import wvlet.lang.compiler.udf.UdfCalls
import wvlet.lang.engine.udf.UserFunctionParam
import wvlet.lang.engine.udf.UserTableFunction
import wvlet.lang.api.TracedError
import wvlet.lang.compiler.SourceLocator
import wvlet.lang.compiler.analyzer.SelectOverGroups
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.UrlRedaction
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.AggCall
import wvlet.lang.engine.exec.Aggregates
import wvlet.lang.engine.exec.FilterOp
import wvlet.lang.engine.exec.HashAggOp
import wvlet.lang.engine.exec.ProjectOp
import wvlet.lang.engine.exec.JoinKind
import wvlet.lang.engine.exec.NearestSpec
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.SampleOp
import wvlet.lang.engine.exec.SearchSpec
import wvlet.lang.engine.exec.UnionAllOp
import wvlet.lang.engine.exec.WindowCall
import wvlet.lang.engine.exec.WindowOp
import wvlet.lang.engine.expr.AndExpr
import wvlet.lang.engine.expr.CastExpr
import wvlet.lang.engine.expr.Kernels
import wvlet.lang.engine.expr.Const
import wvlet.lang.engine.expr.IsNullExpr
import wvlet.lang.engine.expr.CmpOp
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.Compare
import wvlet.lang.engine.expr.DuckDBHash
import wvlet.lang.engine.expr.OrExpr
import wvlet.lang.engine.expr.RowFn
import wvlet.lang.engine.expr.ExprId
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.expr.VectorDistance
import wvlet.lang.engine.plan.BindScope
import wvlet.lang.engine.plan.CardinalityEstimator
import wvlet.lang.engine.plan.AggPlanBuilder
import wvlet.lang.engine.plan.Binder
import wvlet.lang.engine.plan.JoinOrderOptimizer
import wvlet.lang.engine.plan.JoinPlanBuilder
import wvlet.lang.engine.catalog.CsvText
import wvlet.lang.engine.plan.ColumnNotFound
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.Planner
import wvlet.lang.engine.plan.SubqueryColumnCount
import wvlet.lang.engine.plan.SubqueryConjunct
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.Vec
import wvlet.lang.model.DataType
import wvlet.lang.compiler.codegen.QualifyRewrite
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.immutable.Queue
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Binds a typed, model-expanded [[Relation]] to a [[RuntimePlan]]: names resolve to column ids
  * once, here. It covers every relation the engine plans, and calls the [[Planner]] for the parts
  * shared through its plan builders (aggregation, joins, decorrelation, pivot, unpivot).
  *
  * Inputs bind in a fixed order, since binding changes the planner's state (shared CTEs, hidden
  * column names, plan-time subquery results). A relation that fails to bind is an error.
  */
class RuntimeBinder(planner: Planner):
  private var lastId = 0

  private def newColumn(f: Field): Column = Column(
    newColumnId(),
    f.name,
    f.ptype,
    f.qualifiers,
    f.variant,
    f.narrow
  )

  /** The id of a new column, unique within the query, for the optimizer's new columns too */
  def newColumnId(): ColumnId =
    lastId += 1
    ColumnId(lastId)

  private def columnsOf(s: Schema): IndexedSeq[Column] = s.fields.map(newColumn)

  /** Bind a relation, with the columns that a query over it sees */
  def bind(r: Relation): RuntimePlan =
    val p      = bindWithKeys(r)
    val isKept = p.output.map(c => !planner.isUsingKey(c.name))
    if isKept.contains(false) then
      projectIndexes(p, isKept.indices.filter(isKept))
    else
      p

  /**
    * [[bind]] for an operator that passes the names of the join inputs under it through: the output
    * keeps the keys that outer USING joins hide ([[Planner.usingJoin]])
    */
  private[engine] def bindWithKeys(r: Relation): RuntimePlan =
    try
      bindRelation(r)
    catch
      case x: TracedError =>
        r match
          case _: RawSQL =>
            // The nodes of its text are in no file
            x.clearErrorNodes()
          case _ =>
        SourceLocator.trace(x, r)
        throw x
      case NonFatal(x) if r.isInstanceOf[FileRef] || r.isInstanceOf[FileScan] =>
        // E.g., a missing file
        throw SourceLocator.errorNode(r).map(TracedError.attach(x, _)).getOrElse(x)

  /**
    * A query typed with the columns of a remote file must run on the same columns, though it may
    * read a later version of the file than the compiler did
    */
  private def checkColumns(f: FileScan, source: TableSource): Unit =
    (f.schema, source) match
      case (s: DataType.SchemaType, p: ParquetSource) if p.isRemote =>
        val compiled = s.columnTypes.map(c => c.name.name -> c.dataType.typeDescription)
        val current  = p.columnDataTypes.map((name, t) => name -> t.typeDescription)
        if compiled != current then
          throw StatusCode
            .QUERY_EXECUTION_FAILURE
            .newException(
              s"The columns of ${UrlRedaction.redactUrl(f.filePath)} changed after the query was " +
                "compiled. Run the query again"
            )
      case _ =>
        ()

  private def withTexts(f: FileScan, source: TableSource): TableSource =
    if f.texts.isEmpty then
      source
    else
      source
        .withTexts(f.texts.map(t => CsvText(t.column, t.name)))
        .getOrElse(
          throw StatusCode
            .INTERNAL_ERROR
            .newException(s"The scan of ${UrlRedaction.redactUrl(f.filePath)} can't give text")
        )

  private def bindRelation(r: Relation): RuntimePlan =
    // The case order decides which path a relation takes (e.g., Count over an aggregation input)
    r match
      case q: Query =>
        bind(q.body)
      case w: WithQuery =>
        planner.withCTEs(w)(bind(w.queryBody))
      case b: BracedRelation =>
        bindWithKeys(b.child)
      case s: SelectAsAlias =>
        bind(s.child)
      case t: TestRelation =>
        bindWithKeys(t.child)
      case d: Debug =>
        bindWithKeys(d.child)
      case d: Describe =>
        // The child binds for its columns only, as the planner plans it
        val (schema, batch) = planner.describeRows(bind(d.child).schema)
        RuntimePlan.Values(columnsOf(schema), batch)
      case r: RelationInspector =>
        bind(r.child)
      case p: PartitioningHint =>
        bind(p.child)
      case n: NamedRelation =>
        requalify(bind(n.child), n.name.leafName)
      case e: EmptyRelation =>
        // One row without columns
        RuntimePlan.Values(IndexedSeq.empty, Batch.ofRows(1))
      case v: Values =>
        val p = values(v, None)
        v.relationType match
          // An inlined table value (val t(a, b) = [...]) is referenced by its name
          case s: DataType.SchemaType if s.isFullyNamed =>
            requalify(p, s.typeName.name)
          case _ =>
            p
      case a: AliasedRelation =>
        aliased(a)
      case t: TableScan =>
        table(t, t.name.name, t.name.fullName)
      case t: TableRef =>
        table(t, t.name.leafName, t.name.fullName)
      case f: FileScan =>
        val source = planner.fileSource(f.filePath)
        checkColumns(f, source)
        scan(withTexts(f, source), None)
      case f: FileRef =>
        scan(planner.fileSource(f.filePath), None)
      case r: RawSQL =>
        val sql = planner.parseSql(r)
        planner.collectQualifiedNames(sql)
        bind(sql)
      case f: Filter =>
        filter(f)
      case SelectOverGroupsAt(rewritten) =>
        bind(rewritten)
      case s: Sort =>
        sort(s, None)
      case l: Limit =>
        val n = l.limit.value
        l.child match
          case s: Sort =>
            sort(s, Some(n))
          case Offset(s: Sort, rows, _) =>
            // No limit for a sum past 64 bits, as in `limit 9223372036854775807 offset 1`
            val top = n + rows.value
            RuntimePlan.Limit(sort(s, Option.when(top >= 0)(top)), n, rows.value)
          case Offset(child, rows, _) =>
            RuntimePlan.Limit(bindWithKeys(child), n, rows.value)
          case child =>
            RuntimePlan.Limit(bindWithKeys(child), n, 0)
      case o: Offset =>
        RuntimePlan.Limit(bindWithKeys(o.child), Long.MaxValue, o.rows.value)
      case q: Qualify =>
        qualify(q)
      case d: Distinct =>
        RuntimePlan.Distinct(bind(d.child))
      case d: Dedup =>
        RuntimePlan.Distinct(bind(d.child))
      case g: GroupBy =>
        aggregation(g, None, defaultItems = true)
      case Agg(p: Pivot, _, items, _) =>
        planner.pivot(p, items, r => loweredInOrder(bindWithKeys(r)), plans).plan
      case p: Pivot =>
        planner.pivot(p, Nil, r => loweredInOrder(bindWithKeys(r)), plans).plan
      case u: Unpivot =>
        planner.unpivot(u, r => loweredInOrder(bind(r)), plans).plan
      case r if planner.unnestCall(r).isDefined =>
        val (call, alias) = planner.unnestCall(r).get
        // Over one row without columns, as the planner plans it
        unnest(RuntimePlan.Values(IndexedSeq.empty, Batch.ofRows(1)), call, alias, outer = false)
      case a: Agg =>
        aggregation(a.child, Some(a.selectItems), defaultItems = false)
      case c: Count if planner.isAggregationInput(c.child) =>
        countGroups(c)
      case c: Count =>
        aggregation(c.child, Some(c.selectItems), defaultItems = false)
      case p: Project if isPlainProjection(p) =>
        project(p)
      case p: Project if planner.isAggregation(p.child, p.selectItems) =>
        aggregation(p.child, Some(p.selectItems), defaultItems = false)
      case p: Project if p.selectItems.exists(i => planner.unnestArg(i).isDefined) =>
        // Unnest before windows: windows next to unnest fail in `bindUnnestItems`
        unnestProject(p)
      case p: Project =>
        windowProject(p)
      case s: SQLSelect =>
        bind(planner.desugarSQLSelect(s))
      // New columns with aggregates or unnest fail in the shared Binder
      case a: AddColumnsToRelation =>
        columnEdit(a.child, prepend = false, a.newColumns)
      case a: PrependColumnsToRelation =>
        columnEdit(a.child, prepend = true, a.newColumns)
      case e: ExcludeColumnsFromRelation =>
        val in = bindWithKeys(e.child)
        projectIndexes(in, planner.excludeIndexes(in.schema, e))
      case r: RenameColumnsFromRelation =>
        val in = bindWithKeys(r.child)
        renamed(in, planner.renameSchema(in.schema, r).fields.map(newColumn))
      case s: ShiftColumns =>
        val in = bindWithKeys(s.child)
        projectIndexes(in, planner.shiftIndexes(in.schema, s))
      case j: Join =>
        join(j, Nil)
      case u: Union =>
        setOperation(u) {
          val all = union(Seq(u.left, u.right))
          if u.isDistinct then
            RuntimePlan.Distinct(all)
          else
            all
        }
      case c: Concat =>
        setOperation(c)(union(Seq(c.left, c.right)))
      case i: Intersect =>
        setOperation(i)(setOp(i.left, i.right, intersect = true, all = !i.isDistinct))
      case e: Except =>
        setOperation(e)(setOp(e.left, e.right, intersect = false, all = !e.isDistinct))
      case s: Sample =>
        sample(s)
      case c: ConnectedComponents =>
        connectedComponents(c)
      case r: Reachable =>
        reachable(r)
      case t: UserTableFunctionApply =>
        tableFunction(t)
      case s: TextSearch =>
        textSearch(s)
      case n: Nearest =>
        nearest(n)
      case other =>
        val construct =
          other match
            case t: TableFunctionCall =>
              s"the table function ${t.name.fullName}"
            case _ =>
              s"the ${other.nodeName} operator"
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"The wvlet engine does not support ${construct}." +
              planner.otherEngineHint(" Run the query on a SQL engine (e.g. -t duckdb)")
          )

  end bindRelation

  /** A user-defined table function over `t`'s input, with its arguments cast to its parameters */
  private def tableFunction(t: UserTableFunctionApply): RuntimePlan =
    val columns = t.columns.map(c => UserFunctionParam(c.name.name, c.dataType.typeName.name))
    planner.userFunction(t.name, t.script, columns = columns) match
      case f: UserTableFunction =>
        if f.params.size != t.args.size then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"${t.name} takes ${f.params.size} arguments, but ${t.args.size} were given"
            )
        val in     = bind(t.child)
        val binder = Binder(planner, BindScope(in.schema))
        val args   =
          t.args
            .lazyZip(f.params)
            .map { (a, p) =>
              binder.bind(a) match
                case e if e.ptype == p.ptype =>
                  BExpr.of(e, in.output)
                case e =>
                  BExpr.of(CastExpr(e, p.ptype), in.output)
            }
            .toIndexedSeq
        val outputs = f.columns.map(c => newColumn(Field(c.name, c.ptype))).toIndexedSeq
        RuntimePlan.TableFunction(in, f, args, outputs)
      case _ =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"${t.name} is not a table function")

  /** The query of `s` is evaluated here, so its columns can't be used in it */
  private def textSearch(s: TextSearch): RuntimePlan =
    val in     = bind(s.child)
    val binder = Binder(planner, BindScope(in.schema))
    val query  =
      binder.bind(s.query) match
        case q if q.isConstant && (q.ptype == PType.Str || q.ptype == PType.Null) =>
          q.eval(Batch(Array.empty[Vec], 1)).get(0).asInstanceOf[String]
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"The query of ${TextSearch.name} must be a constant string: ${s.query}")
    val texts =
      s.columns
        .zip(s.fieldNames)
        .map { (c, name) =>
          binder.bind(c) match
            case e if e.ptype == PType.Str =>
              BExpr.of(e, in.output)
            case e if e.ptype == PType.Null =>
              BExpr.of(CastExpr(e, PType.Str), in.output)
            case e =>
              throw StatusCode
                .TYPE_ERROR
                .newException(
                  s"${TextSearch.name} reads text, but ${name} is ${e.ptype}: cast it with " +
                    s"${name}::string"
                )
        }
        .toIndexedSeq
    val spec = SearchSpec(query, s.fieldNames.toIndexedSeq, s.analyzer)
    // A malformed query fails before any row is read
    spec.parsed
    RuntimePlan.SearchText(
      in,
      spec,
      texts,
      newColumn(Field(TextSearch.scoreColumn, PType.Float64)),
      planner.enabled(Optimization.ParallelSearch),
      planner.enabled(Optimization.SearchTopK),
      planner.enabled(Optimization.SearchTextIndex)
    )

  end textSearch

  /**
    * The query vector and k of `n` are evaluated here, a subquery included, so its columns can't be
    * used in them
    */
  private def nearest(n: Nearest): RuntimePlan =
    val in                                         = bind(n.child)
    val binder                                     = Binder(planner, BindScope(in.schema))
    def constant(e: Expression, what: String): Any =
      binder.bind(e) match
        case b if b.isConstant =>
          b.eval(Batch(Array.empty[Vec], 1)).get(0)
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${what} of ${Nearest.name} must be a constant")
    val vector = binder.bind(n.column)
    vector.ptype match
      case PType.ListT(t) if t.isNumeric || t == PType.Null || t == PType.AnyT =>
        ()
      case PType.Null =>
        ()
      case t =>
        throw StatusCode
          .TYPE_ERROR
          .newException(s"The column of ${Nearest.name} must be an array of numbers, not ${t.name}")
    val query       = VectorDistance.constant(Nearest.name, constant(n.query, "The query vector"))
    var hasSubquery = false
    n.query
      .traverseExpressions { case _: SubQueryExpression =>
        hasSubquery = true
      }
    if query == null && hasSubquery then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The subquery of ${Nearest.name} must return one vector, but it returned no row or NULL"
        )
    val k =
      constant(n.k, "The number of rows") match
        case k: Long if k > 0 =>
          k
        case k: Int if k > 0 =>
          k.toLong
        case other =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"The number of rows of ${Nearest.name} must be a positive integer, not ${other}"
            )
    RuntimePlan.Nearest(
      in,
      NearestSpec(query, n.metric, k, n.effort),
      BExpr.of(vector, in.output),
      newColumn(Field(Nearest.distanceColumn, PType.Float64)),
      planner.enabled(Optimization.ParallelNearest),
      !n.exact && planner.enabled(Optimization.NearestVectorIndex)
    )

  end nearest

  /**
    * The connected components of the edges of `c`'s input. Both endpoints take the type of `src`,
    * as the typer checks when both types are known
    */
  private def connectedComponents(c: ConnectedComponents): RuntimePlan =
    val in     = bind(c.child)
    val binder = Binder(planner, BindScope(in.schema))
    val src    = binder.bind(c.src)
    val dst    =
      binder.bind(c.dst) match
        case d if d.ptype == src.ptype =>
          d
        case d =>
          CastExpr(d, src.ptype)
    val columns = IndexedSeq(
      newColumn(Field(ConnectedComponents.nodeColumn, src.ptype)),
      newColumn(Field(ConnectedComponents.componentColumn, src.ptype))
    )
    RuntimePlan.Components(
      in,
      BExpr.of(src, in.output),
      BExpr.of(dst, in.output),
      planner.enabled(Optimization.UnionFindComponents),
      planner.enabled(Optimization.ParallelConnectedComponents),
      columns
    )

  /**
    * The walks of the edges of `r`'s input. Both endpoints take the type of `src`. With
    * `reachable_seeds`, the seed condition chooses the start nodes; otherwise it filters the walks
    * from every node
    */
  private def reachable(r: Reachable): RuntimePlan =
    val in     = bind(r.child)
    val binder = Binder(planner, BindScope(in.schema))
    val src    = binder.bind(r.src)
    val dst    =
      binder.bind(r.dst) match
        case d if d.ptype == src.ptype =>
          d
        case d =>
          CastExpr(d, src.ptype)
    val columns = IndexedSeq(
      newColumn(Field(Reachable.originColumn, src.ptype)),
      newColumn(Field(Reachable.nodeColumn, src.ptype)),
      newColumn(Field(Reachable.depthColumn, PType.Int64))
    )
    val walks: RuntimePlan.Reach = RuntimePlan.Reach(
      in,
      BExpr.of(src, in.output),
      BExpr.of(dst, in.output),
      None,
      r.maxDepth,
      planner.enabled(Optimization.ParallelReachable),
      columns
    )
    r.seed match
      case Some(cond) if planner.enabled(Optimization.ReachableSeeds) =>
        val bound = Binder(planner, BindScope(walks.schema)).bind(cond)
        walks.copy(seed = Some(BExpr.of(bound, walks.output)))
      case Some(cond) =>
        filterOver(walks, List(cond))
      case None =>
        walks

  end reachable

  /**
    * A row count or a percentage as a [[RuntimePlan.Sample]]; a row count means rows, and a
    * percentage keeps each row on its own, for every method but rendezvous. A percentage given by
    * an expression must be constant
    */
  private def sample(s: Sample): RuntimePlan =
    val in = bindWithKeys(s.child)
    s.size match
      case SamplingSize.Percentage(p) if s.method.contains(SamplingMethod.rendezvous) =>
        val binder = Binder(planner, BindScope(in.schema))
        val cond   = DuckDBHash.rendezvousSample(s.keys.map(binder.bind), p, s.seed)
        RuntimePlan.Filter(in, BExpr.of(cond, in.output))
      case SamplingSize.Rows(k) if s.method.contains(SamplingMethod.rendezvous) =>
        rendezvousRows(in, s, k)
      case _ if s.method.contains(SamplingMethod.rendezvous) =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"rendezvous sampling takes a percentage or a row count: ${s.size}")
      case SamplingSize.Rows(n) =>
        RuntimePlan.Sample(in, SampleSize.Rows(n, SampleOp.seedOf(planner.sampleOrdinal(s.span))))
      case SamplingSize.Percentage(p) =>
        percentageSample(in, p, s)
      case SamplingSize.PercentageExpr(e) =>
        percentageSample(in, constantPercentage(e), s)

  private def percentageSample(in: RuntimePlan, p: Double, s: Sample): RuntimePlan =
    // Also for NaN
    if !(p >= 0 && p <= 100) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"A sample takes 0% to 100%, not ${p}%")
    val seed = SampleOp.seedOf(planner.percentageOrdinal(s.span))
    RuntimePlan.Sample(in, SampleSize.Percentage(p, seed))

  private def constantPercentage(e: Expression): Double =
    def notConstant = StatusCode
      .INVALID_ARGUMENT
      .newException("The percentage of a sample must be a constant number")
    val bound =
      try
        Binder(planner, BindScope(Schema.empty)).bind(e)
      catch
        case _: ColumnNotFound =>
          throw notConstant
    Kernels.scalarOf(CastExpr(bound, PType.Float64)) match
      case Some(p: Double) =>
        p
      case _ =>
        throw notConstant

  /**
    * At most `k` rows per key of a rendezvous sample: rows with non-null keys numbered within their
    * key in the order of the seeded hash of all their columns, keeping the first `k`. The choice
    * depends on the row values only, so the same input keeps the same rows in every run
    */
  private def rendezvousRows(in: RuntimePlan, s: Sample, k: Long): RuntimePlan =
    val binder  = Binder(planner, BindScope(in.schema))
    val keys    = s.keys.map(binder.bind)
    val notNull = keys.map(e => IsNullExpr(e, negate = true): VExpr).reduce(AndExpr(_, _))
    val keyed   = RuntimePlan.Filter(in, BExpr.of(notNull, in.output))
    val all     = in
      .output
      .filterNot(c => planner.isOutsideRow(c.toField))
      .map(c => ColRef(c.id.value, c.ptype, c.name): VExpr)
    val rn = WindowFunction(
      "row_number",
      Nil,
      keys.map(BExpr.of(_, in.output)),
      Seq(
        OrderKey(
          BExpr(DuckDBHash.rendezvousRowHash(all, s.seed)),
          ascending = true,
          nullsFirst = false
        )
      ),
      None,
      ignoreNulls = false,
      PType.Int64
    )
    val rnColumn = newColumn(Field("rendezvous_row_number", PType.Int64))
    val window   = RuntimePlan.Window(keyed, IndexedSeq(rn), IndexedSeq(rnColumn))
    val kept     = RuntimePlan.Filter(
      window,
      BExpr(
        Compare(
          CmpOp.Le,
          ColRef(rnColumn.id.value, PType.Int64, rnColumn.name),
          Const(k, PType.Int64)
        )
      )
    )
    projectIndexes(kept, in.output.indices)

  end rendezvousRows

  // The schema of the set-operation chain being bound, and its branches bound ahead in order
  private var chainSchema: Schema | Null = null
  private val chainBranches              = java.util.IdentityHashMap[Relation, List[RuntimePlan]]()

  /** The kind of `r` that a chain merges with: UNION ALL or UNION; none for INTERSECT and EXCEPT */
  private def chainKind(r: Relation): Option[Boolean] =
    r match
      case u: Union =>
        Some(u.isDistinct)
      case _: Concat =>
        Some(false)
      case _ =>
        None

  /**
    * The branches of the chain `r`, left to right. As in DuckDB, a chain merges consecutive unions
    * of one kind (UNION ALL or UNION); any other set operation, or one in parentheses, is a branch
    * typed on its own: `(1.5 UNION 87) UNION 'text'` gives '87.0'
    */
  private def chainLeaves(r: SetOperation): Seq[Relation] =
    val kind = chainKind(r)
    r.children
      .flatMap {
        case s: SetOperation if kind.isDefined && chainKind(s) == kind =>
          chainLeaves(s)
        case other =>
          Seq(other)
      }

  /**
    * Bind the set operation `r`. At the top of a chain, its branches are bound first, and every
    * operation of the chain takes their common schema, so each branch is cast to the chain's types
    * at once, as in DuckDB: `true UNION ALL 1 UNION ALL 'x'` gives 'true', not '1'
    */
  private def setOperation(r: SetOperation)(body: => RuntimePlan): RuntimePlan =
    if chainSchema != null then
      body
    else
      val leaves = chainLeaves(r).map(l => l -> bind(l))
      leaves
        .reverseIterator
        .foreach((l, p) => chainBranches.put(l, p :: chainBranches.getOrDefault(l, Nil)))
      val counts = leaves.map(_._2.schema.fields.size)
      counts
        .find(_ != counts.head)
        .foreach { n =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(SetOperation.columnCountMismatch(r.toSQLOp, counts.head, n))
        }
      chainSchema = planner.mergeSchemas(leaves.map(_._2.schema))
      try
        body
      finally
        chainSchema = null
        chainBranches.clear()

  /** A branch of the chain being bound: its next plan bound ahead, else a set operation of it */
  private def branch(r: Relation): RuntimePlan =
    chainBranches.getOrDefault(r, Nil) match
      case p :: rest =>
        chainBranches.put(r, rest)
        p
      case Nil =>
        bind(r)

  /** The output columns of a set operation over `inputs`: the chain's schema, its names first */
  private def setOpColumns(inputs: Seq[RuntimePlan]): IndexedSeq[Column] =
    val merged = planner.mergeSchemas(inputs.map(_.schema))
    val chain  = chainSchema
    columnsOf(
      if chain == null then
        merged
      else
        Schema(
          merged.fields.zip(chain.fields).map((f, c) => Field(f.name, c.ptype, narrow = c.narrow))
        )
    )

  private def union(rs: Seq[Relation]): RuntimePlan =
    val inputs = rs.map(branch).toIndexedSeq
    RuntimePlan.Union(inputs, setOpColumns(inputs))

  private def setOp(l: Relation, r: Relation, intersect: Boolean, all: Boolean): RuntimePlan =
    val left  = branch(l)
    val right = branch(r)
    RuntimePlan.SetOp(left, right, intersect, all, setOpColumns(Seq(left, right)))

  private def scan(src: wvlet.lang.engine.catalog.TableSource, alias: Option[String]): RuntimePlan =
    val schema = alias.map(a => src.schema.withQualifier(a)).getOrElse(src.schema)
    RuntimePlan.Scan(src, columnsOf(schema))

  // The CTEs whose bodies are being bound, to find one that reads itself
  private var openCTEs: List[planner.NamedCTE] = Nil

  private def table(ref: Relation, name: String, fullName: String): RuntimePlan =
    Planner.cteNameOf(ref).flatMap(planner.cteOf) match
      case Some(cte) if openCTEs.exists(_ eq cte) =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"The CTE ${name} reads itself, and recursive CTEs are not supported by the wvlet " +
              "engine. To read a table or an outer CTE of the same name, rename this CTE." +
              planner.otherEngineHint(" To run a recursive CTE, use a SQL engine (e.g. -t duckdb)")
          )
      case Some(cte) =>
        openCTEs = cte :: openCTEs
        try
          planner.sharedCTE(name, cte) match
            case Some(shared) =>
              RuntimePlan.CTERef(shared, columnsOf(shared.readerSchema))
            case None =>
              // A CTE read once (or every CTE, with share_ctes off) is inlined: its body binds in
              // place, so that the passes see through it
              planner.inScopeOf(cte)(aliased(cte.definition))
        finally openCTEs = openCTEs.tail
      case None =>
        scan(planner.tableSource(name, fullName), Some(name))

  private def values(v: Values, names: Option[List[DataType.NamedType]]): RuntimePlan =
    val (schema, batch) = planner.valuesBatch(v, names)
    RuntimePlan.Values(columnsOf(schema), batch)

  /** A projection of `in`, which reads its columns by id, so their order below it doesn't matter */
  private def projection(
      in: RuntimePlan,
      exprs: IndexedSeq[BExpr],
      columns: IndexedSeq[Column]
  ): RuntimePlan = RuntimePlan.Project(ReorderJoins.withoutOrder(in), exprs, columns)

  /** The same columns under new names and qualifiers, as a projection */
  private def renamed(child: RuntimePlan, columns: IndexedSeq[Column]): RuntimePlan = projection(
    child,
    child
      .output
      .indices
      .map(i => BExpr(ColRef(child.output(i).id.value, columns(i).ptype, columns(i).name))),
    columns
  )

  private def requalify(p: RuntimePlan, q: String): RuntimePlan = renamed(
    p,
    p.output.map(c => newColumn(Field(c.name, c.ptype, List(q), narrow = c.narrow)))
  )

  private def aliased(a: AliasedRelation): RuntimePlan =
    val child =
      a.child match
        case v: Values =>
          values(v, a.columnNames)
        case other =>
          bind(other)
    val names = a.columnNames.map(_.map(_.name.name))
    val width = child.output.size
    // DuckDB ignores the extra names of a CTE, but not of a table alias
    val isCte = planner.cteOf(a.alias.leafName).exists(_.definition eq a)
    names.foreach { n =>
      if n.size > width && !isCte then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Table ${a.alias.leafName} has ${width} columns, but ${n.size} column names are given"
          )
    }
    val fields = child
      .output
      .zipWithIndex
      .map { (c, i) =>
        Field(
          names.flatMap(_.lift(i)).getOrElse(c.name),
          c.ptype,
          List(a.alias.leafName),
          narrow = c.narrow
        )
      }
    child match
      case s: RuntimePlan.Scan =>
        s.copy(columns = fields.map(newColumn))
      case RuntimePlan.CTERef(cte, _) =>
        RuntimePlan.CTERef(cte, fields.map(newColumn))
      case _ =>
        renamed(child, fields.map(newColumn))

  end aliased

  private def filter(f: Filter): RuntimePlan =
    planner.sharedScanOf(f) match
      case Some(r) =>
        bindWithKeys(r)
      case None =>
        val before = boundNow.fold(0)(_.size)
        val p      = takeBound(f).getOrElse(filterInPlace(f))
        boundNow.foreach { bound =>
          // Those below are parts of p
          bound.takeInPlace(before)
          bound += f -> p
        }
        p

  // The filters bound for the schema of a left join's input, until the input binds again under the
  // join. Without them, each `where` over a left join doubles the bindings below it
  private val boundForSchema = java.util.IdentityHashMap[Filter, Queue[RuntimePlan]]()
  // Those of the binding for a schema that is going on
  private var boundNow: Option[mutable.ArrayBuffer[(Filter, RuntimePlan)]] = None
  private var schemasInUse                                                 = 0

  /** A plan that only gave its schema so far. Each is used once, as its column ids are unique */
  private def takeBound(f: Filter): Option[RuntimePlan] = Option(boundForSchema.get(f))
    .flatMap(_.dequeueOption)
    .map { (p, rest) =>
      boundForSchema.put(f, rest)
      p
    }

  /** The schema of `input`, which `body` binds again */
  private def withSchemaOf[A](input: Relation)(body: Schema => A): A =
    schemasInUse += 1
    try
      val outer = boundNow
      val bound = mutable.ArrayBuffer.empty[(Filter, RuntimePlan)]
      boundNow = Some(bound)
      val schema =
        try bindWithKeys(input).schema
        finally boundNow = outer
      bound.foreach((f, p) => boundForSchema.merge(f, Queue(p), (a, b) => a.enqueueAll(b)))
      body(schema)
    finally
      schemasInUse -= 1
      if schemasInUse == 0 then
        boundForSchema.clear()

  private def filterInPlace(f: Filter): RuntimePlan =
    f.child match
      case _: Join if UdfCalls.in(f.filterExpr) =>
        // Calls of user-defined functions are opaque: their conditions filter the join's rows,
        // and only the others take part in the join's order and pushdown
        val (opaque, rest) = planner.splitConjuncts(f.filterExpr).partition(UdfCalls.in)
        val below          =
          if rest.isEmpty then
            bindWithKeys(f.child)
          else
            filterInPlace(f.copy(filterExpr = rest.reduce((a, b) => And(a, b, NoSpan))))
        if opaque.exists(planner.hasSubquery) then
          conjunctsOver(below, opaque)
        else
          filterOver(below, opaque)
      case _: GroupBy =>
        // HAVING without a selection
        aggregation(f, None, defaultItems = true)
      case j: Join if planner.isInnerJoin(j) =>
        // The join tree takes the conditions for its join order and pushdown. Common conjuncts
        // of `or`s are factored by the Normalize pass
        join(j, planner.splitConjuncts(f.filterExpr))
      case j: Join
          if j.joinType == JoinType.LeftOuterJoin && !j.asof && !(
            isOuterJoinOn(j) && !planner.splitConjuncts(f.filterExpr).exists(planner.hasSubquery)
          ) =>
        // Conditions on the preserved (left) side filter before the join, so that an inner join
        // tree under left joins can use them for its join order and pushdown. As the planner
        // does, the left input is bound once for its schema, then again under the filter. A
        // filter without subqueries over a join on an ON condition binds as a filter over the
        // join instead, and PushDownFilters moves those conditions
        val conds = planner.conjuncts(f.filterExpr)
        withSchemaOf(j.left) { leftSchema =>
          lazy val right     = bindWithKeys(j.right).schema
          val (pushed, rest) = conds.partition(c =>
            !planner.hasSubquery(c) && !Binder.callsVolatile(c) &&
              planner.bindsBeside(c, leftSchema, right)
          )
          if pushed.isEmpty then
            conjunctsOver(bindWithKeys(j), conds)
          else
            val left = Filter(j.left, pushed.reduce((a, b) => And(a, b, NoSpan)), f.span)
            conjunctsOver(bindWithKeys(j.copy(left = left)), rest)
        }
      case child =>
        // Common conjuncts of `or`s are factored by the Normalize pass
        val conds = planner.splitConjuncts(f.filterExpr)
        if conds.exists(planner.hasSubquery) then
          // Subqueries become joins over the optimized input, factored as the planner does:
          // semi and anti joins for [NOT] EXISTS / [NOT] IN conjuncts (plan-time constants for
          // uncorrelated ones with Decorrelate off), left joins for correlated scalar subqueries
          // and EXISTS under OR / NOT / CASE
          conjunctsOver(bindWithKeys(child), planner.conjuncts(f.filterExpr))
        else
          filterOver(bindWithKeys(child), conds)

  /** Conditions without subqueries over `in`, as one filter */
  private def filterOver(in: RuntimePlan, conds: List[Expression]): RuntimePlan =
    val schema = in.schema
    val bound  = conds.map(c => BExpr.of(Binder(planner, BindScope(schema)).bind(c), in.output))
    RuntimePlan.Filter(
      in,
      BExpr(bound.map(_.expr).reduce((a, b) => AndExpr(a, b))),
      conds.zip(bound).map((c, b) => literalCounts(c, b.expr)).reduce(_ ++ _)
    )

  /**
    * unnest(list, ...) over the rows of `in`, keeping their columns with `keepInput`
    */
  private def unnest(
      in: RuntimePlan,
      call: TableFunctionCall,
      alias: Option[AliasedRelation],
      outer: Boolean,
      keepInput: Boolean = false
  ): RuntimePlan =
    val (lists, fields) = planner.unnestLists(in.schema, call, alias)
    RuntimePlan.Unnest(
      in,
      lists.map(BExpr.of(_, in.output)),
      keepInput,
      outer,
      fields.map(newColumn)
    )

  /** The joins inside of joins whose inputs are named, since a name depends on the outer inputs */
  private val namedJoins = java.util.IdentityHashMap[Join, Join]()

  private def withInputNames(j: Join): Join =
    def register(r: Relation): Unit =
      r match
        case nested: Join =>
          namedJoins.put(nested, nested)
          register(nested.left)
          register(nested.right)
        case _ =>
    if namedJoins.containsKey(j) then
      j
    else
      val named = JoinInput.withHiddenNames(j)
      register(named)
      named

  /** A join and filter conditions over it */
  private def join(j: Join, filters: List[Expression]): RuntimePlan =
    planner.lateralUnnest(j) match
      case Some(u) =>
        lateralUnnest(j, u, filters)
      case None =>
        nonLateralJoin(withInputNames(j), filters)

  /**
    * A lateral unnest over the left input and the conditions over it (its ON conjuncts, then the
    * filters)
    */
  private def lateralUnnest(
      j: Join,
      u: Planner.LateralUnnest,
      filters: List[Expression]
  ): RuntimePlan =
    val p     = unnest(bindWithKeys(j.left), u.call, u.alias, u.outer, keepInput = true)
    val conds = u.conds ++ filters
    if conds.isEmpty then
      p
    else if conds.exists(planner.hasSubquery) then
      conjunctsOver(p, planner.factorOrs(conds))
    else
      // Common conjuncts of `or`s are factored by the Normalize pass
      filterOver(p, conds.flatMap(planner.splitConjuncts))

  private def nonLateralJoin(j: Join, filters: List[Expression]): RuntimePlan =
    if j.asof then
      // Not an inner join tree, so it takes no filters: those over it bind above it
      asOfJoin(j)
    else if !planner.isJoinOn(j) then
      // Filters over a USING or NATURAL join bind above it (only inner join trees take them)
      usingJoin(j)
    else if planner.isInnerJoin(j) then
      innerJoins(j, filters)
    else if isOuterJoinOn(j) && filters.isEmpty then
      outerJoin(j)
    else
      val left  = bindWithKeys(j.left)
      val right = bindWithKeys(j.right)
      val l     = lowered(left)
      val r     = lowered(right)
      ReorderJoins.inWrittenOrder(
        left.output ++ right.output,
        l.plan.output ++ r.plan.output,
        plans.conjuncts(planner.joinOn(j, planner.joinKind(j), l, r, plans), filters).plan
      )

  /**
    * An ASOF join: a [[RuntimePlan.AsOfJoin]] on the keys and the inequality that
    * `Planner.asOfJoinSpec` finds
    */
  private def asOfJoin(j: Join): RuntimePlan =
    val left  = bindWithKeys(j.left)
    val right = bindWithKeys(j.right)
    val spec  = planner.asOfJoinSpec(j, planner.joinKind(j), left.schema, right.schema)
    RuntimePlan.AsOfJoin(
      left,
      right,
      spec.kind,
      spec.leftKeys.map(BExpr.of(_, left.output)),
      spec.rightKeys.map(BExpr.of(_, right.output)),
      BExpr.of(spec.leftValue, left.output),
      BExpr.of(spec.rightValue, right.output),
      spec.op
    )

  /**
    * A USING or NATURAL join: a [[RuntimePlan.Join]] on the keys under a [[RuntimePlan.Project]]
    * merging them, as `Planner.usingJoin` plans it
    */
  private def usingJoin(j: Join): RuntimePlan =
    val left  = loweredInOrder(bindWithKeys(j.left))
    val right = loweredInOrder(bindWithKeys(j.right))
    val names = planner
      .usingKeys(j, left.op.schema, right.op.schema)
      .getOrElse(throw StatusCode.UNEXPECTED_STATE.newException(s"Not a USING join: ${j.cond}"))
    planner.usingJoin(left, right, names, planner.joinKind(j), plans).plan

  /**
    * Whether a join is a LEFT, RIGHT, or FULL join on an ON condition (or none) without subqueries,
    * which binds as a [[RuntimePlan.Join]] over unoptimized inputs
    */
  private def isOuterJoinOn(j: Join): Boolean =
    !planner.isInnerJoin(j) && planner.isJoinOn(j) && planner.lateralCall(j.right).isEmpty &&
      onCondition(j).forall(e => !planner.hasSubquery(e))

  private def onCondition(j: Join): Option[Expression] =
    j.cond match
      case JoinOn(e, _) =>
        Some(e)
      case JoinOnEq(keys, _) =>
        Some(Expression.concatWithEq(keys))
      case _ =>
        None

  /**
    * An outer join on its ON condition, with the condition bound unfactored as the residual: the
    * Normalize pass factors its `or`s, PushDownFilters turns the equalities between the inputs into
    * hash join keys, and ReorderJoins chooses the build side, as `Planner.joinOn` does
    */
  private def outerJoin(j: Join): RuntimePlan =
    val left     = bindWithKeys(j.left)
    val right    = bindWithKeys(j.right)
    val residual = onCondition(j).map { e =>
      val out = left.output ++ right.output
      val b   = Binder(planner, BindScope(Schema(out.map(_.toField)))).bind(
        planner.splitConjuncts(e).reduce((a, b) => And(a, b, NoSpan))
      )
      BExpr.of(b, out)
    }
    RuntimePlan.Join(
      left,
      right,
      planner.joinKind(j),
      IndexedSeq.empty,
      IndexedSeq.empty,
      residual,
      buildLeft = false
    )

  /**
    * A tree of inner joins (without a lateral unnest on top) and filter conditions over it, as one
    * [[RuntimePlan.InnerJoins]] node that [[ReorderJoins]] orders. Conditions with subqueries apply
    * over the ordered tree, through the planner, except for uncorrelated scalar subqueries, which
    * are constants (e.g., d_month_seq = (select ... from date_dim)), and uncorrelated IN conditions
    * reading one input over a subquery no larger than it (estimated, or counted at plan time),
    * which join that input ([[placedSemiJoin]]).
    *
    * A volatile condition (`random() < rate`) filters the joined rows, also when it reads one
    * input.
    *
    * Conditions bind in a fixed order, as they may evaluate scalar subqueries: the single-input
    * ones input by input, then the others. They bind unfactored: the Normalize pass factors their
    * `or`s, except for conditions with subqueries, which are factored as they are applied
    */
  private def innerJoins(j: Join, filters: List[Expression]): RuntimePlan =
    val (leaves, joinConds) = planner.flattenJoins(j, planner.splitConjuncts)
    val inputs              = leaves.map(bindWithKeys).toIndexedSeq
    // Each condition with the form it takes without its scalar subqueries
    val all = (joinConds ++ filters)
      .flatMap { c =>
        val e = planner.withoutScalarSubqueries(c)
        if planner.hasSubquery(e) then
          // Factored in place, so that its conjuncts without subqueries join the others
          planner.factorOrs(List(c)).map(f => f -> planner.withoutScalarSubqueries(f))
        else
          List(c -> e)
      }
      .filterNot((c, _) => planner.isTrueLiteral(c))
    val (withSubqueries, conds) = all.partition((_, e) => planner.hasSubquery(e))
    val output                  = inputs.flatMap(_.output)
    val schemas                 = inputs.map(_.schema).toList
    // The inputs each condition reads, without evaluating its scalar subqueries
    val refs  = conds.map((_, e) => schemas.indices.filter(planner.referencesInput(e, schemas, _)))
    val bound = Array.ofDim[BExpr](conds.size)
    def bindAt(k: Int, over: IndexedSeq[Column]): Unit =
      val b = Binder(planner, BindScope(Schema(over.map(_.toField)))).bind(conds(k)._1)
      bound(k) = BExpr.of(b, over)
    // Single-input conditions first, input by input and over their input alone, as the planner
    // pushes them; then the others over every input
    inputs
      .indices
      .foreach(i => conds.indices.filter(refs(_) == Seq(i)).foreach(bindAt(_, inputs(i).output)))
    conds.indices.filter(bound(_) == null).foreach(bindAt(_, output))
    // Then the subqueries, in condition order. An uncorrelated IN condition reading one input
    // joins that input when its subquery is estimated no larger than the input, or, estimated
    // larger, returns no more rows than that (`count_in_subqueries`, computed at plan time): the
    // semi join then builds on the subquery and filters the input as it streams. Over a larger
    // subquery (e.g., a CTE of unknown size), it joins the ordered tree instead, whose joins may
    // have reduced the input's rows, as without placement.
    // The other conditions with subqueries (NOT IN, which rarely removes many rows, among them)
    // apply over the ordered tree
    val placed = List.newBuilder[(Int, SubqueryConjunct.In, Lowered)]
    // With the subquery's exact rows, when computed
    val lifted       = List.newBuilder[(SubqueryConjunct.In, Lowered, Option[Double])]
    lazy val largest = inputs.map(Stats.rows).max
    val above        = List.newBuilder[Expression]
    withSubqueries
      .map(_._1)
      .foreach { c =>
        singleInputIn(c, schemas) match
          case Some((i, in)) =>
            val inner = lowered(bind(in.sub))
            val limit = Stats.rows(inputs(i))
            if CardinalityEstimator.rows(inner.op) <= limit then
              placed += ((i, in, inner))
            else if planner.enabled(Optimization.CountInSubqueries) &&
              limit >= CountInMinShare * largest
            then
              // Estimates pass through aggregations and filters, so a subquery estimated larger may
              // return few rows (e.g., TPC-H q18's group by having): decided on its exact count,
              // with the computed rows as the semi join's build input. Only for an input that is a
              // large share of the tree: a small one (e.g., a dimension) gains little from the
              // placement, and computing the subquery apart from the query loses what it would
              // share with the rest of the plan (e.g., partial aggregates in TPC-DS q70)
              val rows   = Operator.materialize(planner.physical(inner.op))
              val result = plans.values(inner.op.schema, rows)
              if rows.size <= limit then
                placed += ((i, in, result))
              else
                lifted += ((in, result, Some(rows.size.toDouble)))
            else
              lifted += ((in, inner, None))
          case None =>
            above += c
      }
    // Semi and anti joins output their input's columns, so the conditions keep their bindings
    val onInputs = placed.result()
    val joined   = inputs
      .indices
      .map(i =>
        onInputs
          .collect { case (`i`, in, inner) =>
            (in, inner)
          }
          .foldLeft(inputs(i))((p, s) => placedSemiJoin(p, s._1, s._2))
      )
    val (perRow, movable) = conds
      .indices
      .map(k => JoinCondition(bound(k), literalCounts(conds(k)._1, bound(k).expr)))
      .partition(c => RowFn.drawsPerRow(c.cond.expr))
    val joins = RuntimePlan.InnerJoins(joined, movable)
    val node  =
      perRow.foldLeft[RuntimePlan](joins)((p, c) => RuntimePlan.Filter(p, c.cond, c.literalCounts))
    val overTree = lifted.result()
    val others   = above.result()
    if overTree.isEmpty && others.isEmpty then
      node
    else
      val ordered = lowered(node)
      val tree    =
        overTree.foldLeft(ordered) { case (p, (in, inner, rows)) =>
          plans.inJoin(p, in.target, inner, rows)
        }
      ReorderJoins.inWrittenOrder(
        node.output,
        ordered.plan.output,
        plans.conjuncts(tree, others).plan
      )

  end innerJoins

  /**
    * The smallest share of the largest input of an inner join tree, in estimated rows, that an
    * input needs for `count_in_subqueries` to compute an IN subquery placed on it
    */
  private val CountInMinShare = 0.01

  /**
    * The input of an inner join tree that an uncorrelated IN condition reads alone, with the
    * condition, when [[Optimization.PlaceSemiJoins]] (and [[Optimization.Decorrelate]]) is on
    */
  private def singleInputIn(
      c: Expression,
      schemas: List[Schema]
  ): Option[(Int, SubqueryConjunct.In)] =
    if !planner.enabled(Optimization.Decorrelate) || !planner.enabled(Optimization.PlaceSemiJoins)
    then
      None
    else
      planner.subqueryConjunct(c) match
        case Some(in: SubqueryConjunct.In)
            if !in.negate && !planner.hasSubquery(in.target) && planner.isUncorrelated(in.sub) =>
          schemas.indices.filter(planner.referencesInput(in.target, schemas, _)) match
            case Seq(i) =>
              Some(i -> in)
            case _ =>
              None
        case _ =>
          None

  /**
    * Rows of an inner join tree input for which an uncorrelated IN is true: a semi join with the
    * lowered subquery `inner`, building on it
    */
  private def placedSemiJoin(p: RuntimePlan, in: SubqueryConjunct.In, inner: Lowered): RuntimePlan =
    val target   = Binder(planner, BindScope(p.schema)).bind(in.target)
    val (lk, rk) = inKeys(target, inner.op.schema(0))
    RuntimePlan.Join(
      p,
      inner.plan,
      JoinKind.Semi,
      IndexedSeq(BExpr.of(lk, p.output)),
      IndexedSeq(BExpr.of(rk, inner.plan.output)),
      None,
      buildLeft = false
    )

  /**
    * The keys of a semi or anti join of `target in (subquery)`: the target and the subquery's first
    * column `v`, cast to their common type
    */
  private def inKeys(target: VExpr, v: Field): (VExpr, VExpr) =
    val t = PType.compared(target.ptype, v.ptype)
    (planner.comparedIn(target, t), planner.comparedIn(ColRef(0, v.ptype, v.name), t))

  /**
    * The values of a NOT IN subquery, a constant decided at plan time, or None when one is NULL (no
    * row passes then)
    */
  private def notInValues(sub: Relation): Option[(Schema, Batch)] =
    val op = planner.plan(sub)
    planner.requireOneColumn(op.schema.size)
    val values = Operator.materialize(op)
    val v      = values.columns(0)
    Option.unless((0 until values.size).exists(v.isNull))((op.schema, values))

  /**
    * The literal counts of a condition and its `and`/`or` sub-conditions
    * ([[CardinalityEstimator.literalCount]], decided on the query's expressions), by the id of
    * each, walking the condition and its binding together
    */
  private def literalCounts(e: Expression, bound: VExpr): Map[ExprId, Int] =
    val constants = planner.options.isEnabled(Optimization.ConstantListSelectivity)
    val counts    = Map.newBuilder[ExprId, Int]
    def loop(e: Expression, b: VExpr): Unit =
      (e, b) match
        case (p: ParenthesizedExpression, _) =>
          loop(p.child, b)
        case (a: And, AndExpr(l, r)) =>
          loop(a.left, l)
          loop(a.right, r)
        case (o: Or, OrExpr(l, r)) =>
          loop(o.left, l)
          loop(o.right, r)
        case _ =>
          CardinalityEstimator.literalCount(e, constants).foreach(n => counts += b.id -> n)
    loop(e, bound)
    counts.result()

  /** An aggregation, through the shared `Planner.aggregation` */
  private def aggregation(
      input: Relation,
      items: Option[List[Attribute]],
      defaultItems: Boolean
  ): RuntimePlan =
    planner
      .aggregation(
        input,
        items,
        defaultItems,
        (r, readsRows) =>
          val in = bindWithKeys(r)
          if readsRows then
            loweredInOrder(in)
          else
            lowered(ReorderJoins.withoutOrder(in))
        ,
        cond => lowered(bind(cond)),
        plans
      )
      .plan

  /** Count the groups of an aggregation input: a global count over the grouping */
  private def countGroups(c: Count): RuntimePlan =
    val groups = aggregation(c.child, None, defaultItems = false)
    val t      = Aggregates.resultType("count_star", Nil)
    val name   = c.selectItems.headOption.map(planner.nameOf).getOrElse("count")
    RuntimePlan.Aggregate(
      groups,
      IndexedSeq.empty,
      IndexedSeq(AggregateCall("count_star", Nil, distinct = false, filter = None, t)),
      IndexedSeq(newColumn(Field(name, t)))
    )

  /** A runtime plan with its operators, from which join planning reads schemas and estimates */
  private case class Lowered(plan: RuntimePlan, op: Operator)

  /**
    * Join planning reads schemas and estimates from the operators, so inputs are optimized first,
    * and join order sees their rewritten conditions
    */
  private def lowered(p: RuntimePlan): Lowered =
    val optimized = planner.optimizeRuntime(p)
    val o         =
      if firstOfNameCounts(p) then
        ReorderJoins.inWrittenOrder(p, optimized)
      else
        optimized
    if o ne p then
      // The first (innermost) bound plan, when an outer input optimizes to the same plan
      boundInputs.putIfAbsent(o, p)
    Lowered(o, planner.lower(o))

  /** Whether two columns differ only in their order, so that a name reads the first one */
  private def firstOfNameCounts(p: RuntimePlan): Boolean =
    val names = p
      .output
      .map(_.toField)
      .map(f => (f.name.toLowerCase, f.qualifiers.map(_.toLowerCase).toSet))
    names.distinct.size < names.size

  /** [[lowered]] for an operator that reads the columns by position, or all of them */
  private def loweredInOrder(p: RuntimePlan): Lowered =
    val l       = lowered(p)
    val ordered = ReorderJoins.inWrittenOrder(p, l.plan)
    if ordered eq l.plan then
      l
    else
      boundInputs.putIfAbsent(ordered, p)
      Lowered(ordered, planner.lower(ordered))

  /** Conditions with subqueries over the optimized `p`, with the columns in the order of `p` */
  private def conjunctsOver(p: RuntimePlan, conds: List[Expression]): RuntimePlan =
    val in = lowered(p)
    ReorderJoins.inWrittenOrder(p.output, in.plan.output, plans.conjuncts(in, conds).plan)

  // Inputs optimized while binding: the optimized plan -> the bound plan it came from
  private val boundInputs = java.util.IdentityHashMap[RuntimePlan, RuntimePlan]()

  /**
    * The bound plan of an input the binder optimized while binding (an aggregation, pivot, or
    * subquery input), whose joins are already ordered in `optimized`
    */
  private[engine] def boundInput(optimized: RuntimePlan): Option[RuntimePlan] = Option(
    boundInputs.get(optimized)
  )

  /** Forget the inputs recorded for [[boundInput]], once the root plan is done */
  private[engine] def clearBoundInputs(): Unit = boundInputs.clear()

  /**
    * An aggregation with its input's joins, ordered without it, in the order that keeps its eager
    * aggregation, if one costs about the same (`eager_join_order`)
    */
  private def eagerOrder(a: RuntimePlan.Aggregate): RuntimePlan.Aggregate =
    boundInput(a.child) match
      case Some(bound) =>
        val ordered = planner.runtimeOptimizer.eagerJoinOrder(a, bound)
        if ordered.child ne a.child then
          boundInputs.putIfAbsent(ordered.child, bound)
        ordered
      case None =>
        a

  /** Builds runtime-plan joins, aggregations, filters, and projections for the shared helpers */
  private object plans extends JoinPlanBuilder[Lowered] with AggPlanBuilder[Lowered]:
    override def op(p: Lowered): Operator = p.op

    override def buildRows(p: Lowered): Double =
      if planner.enabled(Optimization.JoinTreeBuildEstimates) then
        Stats.treeRows(p.plan, planner.options, build = true)
      else
        CardinalityEstimator.rows(p.op)

    override def join(
        left: Lowered,
        right: Lowered,
        kind: JoinKind,
        leftKeys: IndexedSeq[VExpr],
        rightKeys: IndexedSeq[VExpr],
        residual: Option[VExpr],
        buildLeft: Boolean
    ): Lowered =
      val l = left.plan
      val r = right.plan
      Lowered(
        RuntimePlan.Join(
          l,
          r,
          kind,
          leftKeys.map(BExpr.of(_, l.output)),
          rightKeys.map(BExpr.of(_, r.output)),
          residual.map(BExpr.of(_, l.output ++ r.output)),
          buildLeft
        ),
        JoinOrderOptimizer.joinOp(
          left.op,
          right.op,
          kind,
          leftKeys,
          rightKeys,
          residual,
          buildLeft,
          left.op.schema ++ right.op.schema
        )
      )

    end join

    override def sharedInput(in: Lowered, cols: IndexedSeq[Int], label: String): () => Lowered =
      val out    = in.plan.output
      val schema = Schema(cols.map(out(_).toField))
      val body   = RuntimePlan.Project(in.plan, cols.map(i => BExpr.ref(out(i))), columnsOf(schema))
      // The operator over the input's own operators, so that its plan is lowered only once
      val op  = ProjectOp(in.op, cols.map(i => ColRef(i, out(i).ptype, out(i).name)), schema)
      val cte = planner.sharedInput(label, body, op)
      () => Lowered(RuntimePlan.CTERef(cte, columnsOf(schema)), cte.reader(schema))

    override def values(schema: Schema, rows: Batch): Lowered =
      val p = RuntimePlan.Values(columnsOf(schema), rows)
      Lowered(p, planner.lower(p))

    override def compute(p: Lowered): Batch =
      val l = lowered(p.plan)
      planner.computesSubquery(l.plan)
      Operator.materialize(planner.physical(l.op))

    override def union(inputs: IndexedSeq[Lowered], schema: Schema): Lowered = Lowered(
      RuntimePlan.Union(inputs.map(_.plan), columnsOf(schema)),
      UnionAllOp(inputs.map(_.op), schema)
    )

    override def aggregate(
        in: Lowered,
        keys: IndexedSeq[VExpr],
        calls: IndexedSeq[AggCall],
        schema: Schema
    ): Lowered =
      val once = keys.filterNot(PushDownFilters.isDeterministic)
      if once.nonEmpty then
        // As keysOnce, for the operator too: the finest of chained grouping sets runs it
        val fields = in.plan.schema.fields
        val input  = project(
          in,
          fields.indices.map(i => ColRef(i, fields(i).ptype, fields(i).name)) ++ once,
          Schema(fields ++ once.map(k => Field("__wv_key", k.ptype)))
        )
        val added = Iterator.from(fields.size)
        val refs  = keys.map(k =>
          if PushDownFilters.isDeterministic(k) then
            k
          else
            ColRef(added.next(), k.ptype, "__wv_key")
        )
        aggregate(input, refs, calls, schema)
      else
        val a: RuntimePlan.Aggregate = RuntimePlan.Aggregate(
          in.plan,
          keys.map(BExpr.of(_, in.plan.output)),
          calls.map(AggregateCall.of(_, in.plan.output)),
          columnsOf(schema)
        )
        Lowered(eagerOrder(a), HashAggOp(in.op, keys, calls, schema))

    end aggregate

    override def project(p: Lowered, exprs: IndexedSeq[VExpr], schema: Schema): Lowered = Lowered(
      RuntimePlan.Project(p.plan, exprs.map(BExpr.of(_, p.plan.output)), columnsOf(schema)),
      ProjectOp(p.op, exprs, schema)
    )

    override def window(p: Lowered, calls: IndexedSeq[WindowCall], schema: Schema): Lowered =
      Lowered(windowOver(p.plan, calls, schema), WindowOp(p.op, calls, schema))

    override def filter(p: Lowered, cond: VExpr): Lowered = Lowered(
      RuntimePlan.Filter(p.plan, BExpr.of(cond, p.plan.output)),
      FilterOp(p.op, cond)
    )

    override def conjuncts(p: Lowered, conds: List[Expression]): Lowered =
      if conds.isEmpty then
        p
      else
        subqueryJoins(p, conds)

    /**
      * Conjuncts over p: [NOT] EXISTS / [NOT] IN conjuncts become semi and anti joins in conjunct
      * order (correlated ones with their bodies on the runtime plan), then the other conjuncts
      * filter their result, their correlated scalar subqueries and EXISTS under OR / NOT / CASE
      * joined by `Planner.bindWithSubqueries`. Uncorrelated subqueries inside them are constants,
      * as are uncorrelated [NOT] EXISTS / [NOT] IN conjuncts with [[Optimization.Decorrelate]] off
      */
    private def subqueryJoins(p: Lowered, conds: List[Expression]): Lowered =
      // With Decorrelate off, uncorrelated conjuncts are plain conditions, whose subqueries the
      // binder evaluates as plan-time constants (a value set for [NOT] IN)
      val decorrelate = planner.enabled(Optimization.Decorrelate)
      val subs        = conds.map(c =>
        planner.subqueryConjunct(c).filter(s => decorrelate || !planner.isUncorrelated(s.sub))
      )
      val plain = conds
        .zip(subs)
        .collect { case (c, None) =>
          c
        }
      val joined = subs.flatten.foldLeft(p)(subqueryJoin)
      if plain.isEmpty then
        joined
      else
        // Scalar subqueries and EXISTS marks extend the input, so bind every conjunct after them;
        // earlier conjuncts bound to the narrower input keep their positions
        var current = joined
        val bound   = plain.map { c =>
          val (extended, e) = planner.bindWithSubqueries(
            this,
            current,
            c,
            r => lowered(bindWithKeys(r)),
            f => lowered(bindWithKeys(f))
          )
          current = extended
          e
        }
        val filtered = filter(current, bound.reduce((a, b) => AndExpr(a, b)))
        val width    = p.op.schema.size
        val schema   = filtered.op.schema
        if schema.size == width then
          filtered
        else
          project(
            filtered,
            (0 until width).map(i => ColRef(i, schema(i).ptype, schema(i).name)),
            Schema(schema.fields.take(width))
          )
      end if

    end subqueryJoins

    /** Rows of p for which an EXISTS / NOT EXISTS / IN / NOT IN is true */
    private def subqueryJoin(p: Lowered, s: SubqueryConjunct): Lowered =
      def none: Lowered = filter(p, Const(false, PType.Bool))
      s match
        case _ if !planner.isUncorrelated(s.sub) =>
          // The decorrelated body binds on the runtime plan, joined as the planner joins it
          planner.correlatedJoin(
            this,
            p,
            s,
            r => lowered(bindWithKeys(r)),
            f => lowered(bindWithKeys(f))
          )
        case SubqueryConjunct.Exists(sub, negate) =>
          // A constant condition, decided at plan time
          if planner.hasRows(sub) != negate then
            p
          else
            none
        case SubqueryConjunct.In(a, sub, false) =>
          inJoin(p, a, lowered(bind(sub)))
        case SubqueryConjunct.In(a, sub, true) =>
          // NOT IN: every row passes over no values (NULL targets included), no row passes when
          // the subquery has a NULL, and otherwise NULL targets never pass. The subquery's values
          // are a constant, decided at plan time
          notInValues(sub) match
            case None =>
              none
            case Some((_, rows)) if rows.size == 0 =>
              p
            case Some((schema, rows)) =>
              // The value list as a Values leaf, which lowers to the planner's BatchesOp
              val target   = Binder(planner, BindScope(p.op.schema)).bind(a)
              val inner    = values(schema, rows)
              val (lk, rk) = inKeys(target, inner.op.schema(0))
              val anti     = semiJoin(
                p,
                inner,
                JoinKind.Anti,
                IndexedSeq(lk),
                IndexedSeq(rk),
                buildLeft = false
              )
              filter(anti, IsNullExpr(target, negate = true))
      end match

    end subqueryJoin

    /**
      * Rows of p whose value of `a` is in the first column of the lowered subquery `inner`: a semi
      * join on the two cast to their common type, building on the subquery unless it is larger than
      * p (by `innerRows`, its exact rows when computed at plan time)
      */
    def inJoin(
        p: Lowered,
        a: Expression,
        inner: Lowered,
        innerRows: Option[Double] = None
    ): Lowered =
      planner.requireOneColumn(inner.op.schema.size)
      val target   = Binder(planner, BindScope(p.op.schema)).bind(a)
      val (lk, rk) = inKeys(target, inner.op.schema(0))
      semiJoin(
        p,
        inner,
        JoinKind.Semi,
        IndexedSeq(lk),
        IndexedSeq(rk),
        innerRows match
          case Some(n) =>
            // Exact rows: no aggregation to discount
            planner.swapSemiBuild(n, buildRows(p), aggregates = false)
          case None =>
            planner.swapSemiBuild(
              buildRows(inner),
              buildRows(p),
              CardinalityEstimator.aggregates(inner.op)
            )
      )

    /** A semi or anti join of p with `inner`, on keys over each one's columns */
    private def semiJoin(
        p: Lowered,
        inner: Lowered,
        kind: JoinKind,
        lk: IndexedSeq[VExpr],
        rk: IndexedSeq[VExpr],
        buildLeft: Boolean
    ): Lowered = Lowered(
      RuntimePlan.Join(
        p.plan,
        inner.plan,
        kind,
        lk.map(BExpr.of(_, p.plan.output)),
        rk.map(BExpr.of(_, inner.plan.output)),
        None,
        buildLeft
      ),
      JoinOrderOptimizer.semiJoinOp(p.op, inner.op, lk, rk, kind, None, buildLeft)
    )

  end plans

  private object SelectOverGroupsAt:
    def unapply(p: Relation): Option[Relation] = SelectOverGroups.rewrite(
      p,
      planner.exprName,
      returnsRows = true
    )

  /** A projection without aggregates, windows, or unnest */
  private def isPlainProjection(p: Project): Boolean =
    !planner.isAggregationInput(p.child) &&
      p.selectItems
        .forall { i =>
          !Binder.containsAggregate(i) && !Binder.containsWindow(i) && isPlainItem(i)
        }

  /**
    * select ..., unnest(list), ...: the items with each list in place of its unnest, the lists
    * unnested, then the items in order with each list's elements
    */
  private def unnestProject(p: Project): RuntimePlan =
    withSubqueryItems(bindWithKeys(p.child), p.selectItems)(unnestItems)

  private def unnestItems(in: RuntimePlan, items: List[Attribute]): RuntimePlan =
    val (exprs, fields, listIdx) = planner.bindUnnestItems(in.schema, items)
    val proj  = RuntimePlan.Project(in, exprs.map(BExpr.of(_, in.output)), fields.map(newColumn))
    val elems = listIdx.map(i => newColumn(planner.unnestElementField(exprs, fields, i)))
    val u     = RuntimePlan.Unnest(
      proj,
      listIdx.map(i => BExpr.ref(proj.output(i))),
      keepInput = true,
      outer = false,
      elems
    )
    val out = proj
      .output
      .indices
      .map { i =>
        listIdx.indexOf(i) match
          case -1 =>
            proj.output(i)
          case k =>
            elems(k)
      }
    RuntimePlan.Project(u, out.map(BExpr.ref), out.map(c => newColumn(c.toField)))

  /**
    * An item without unnest, which the binder evaluates in a projection. Uncorrelated subqueries in
    * items bind as plan-time constants (`Planner.bindScalarSubquery`, `bindInSubquery`,
    * `bindExists`), and correlated ones fail
    */
  private def isPlainItem(i: Attribute): Boolean = planner.unnestArg(i).isEmpty

  /**
    * Partition or sort keys over `in`, with those that are volatile, such as `random()`, as columns
    * of a projection of it. An aggregation, a window, or a sort that is parallel, spilled,
    * distributed, or cut to its first rows evaluates its keys more than once per row
    */
  private def keysOnce(in: RuntimePlan, keys: IndexedSeq[BExpr]): (RuntimePlan, IndexedSeq[BExpr]) =
    val computed = keys.map(k =>
      Option.unless(PushDownFilters.isDeterministic(k.expr))(newColumn(Field("__wv_key", k.ptype)))
    )
    if computed.forall(_.isEmpty) then
      (in, keys)
    else
      val exprs = computed
        .zip(keys)
        .collect { case (Some(_), k) =>
          k
        }
      (
        RuntimePlan.Project(in, in.output.map(BExpr.ref) ++ exprs, in.output ++ computed.flatten),
        computed.zip(keys).map((c, k) => c.fold(k)(BExpr.ref))
      )

  /** The `columns` of `p`, without those that [[keysOnce]] added to `in` if it did */
  private def withoutKeys(p: RuntimePlan, in: RuntimePlan, input: RuntimePlan)(
      columns: IndexedSeq[Column]
  ): RuntimePlan =
    if input eq in then
      p
    else
      RuntimePlan.Project(p, columns.map(BExpr.ref), columns)

  private def sorted(
      in: RuntimePlan,
      keys: IndexedSeq[OrderKey],
      limit: Option[Long]
  ): RuntimePlan =
    val (input, computed) = keysOnce(in, keys.map(_.expr))
    val s = RuntimePlan.Sort(input, keys.zip(computed).map((k, e) => k.copy(expr = e)), limit)
    withoutKeys(s, in, input)(in.output)

  /** The window calls over `in`, whose output is the window `schema` (input columns first) */
  private def windowOver(
      in: RuntimePlan,
      calls: IndexedSeq[WindowCall],
      schema: Schema
  ): RuntimePlan =
    val columns           = columnsOf(Schema(schema.fields.drop(in.output.size)))
    val fns               = calls.map(WindowFunction.of(_, in.output))
    val (input, computed) = keysOnce(in, fns.flatMap(f => f.partitionBy ++ f.orderBy.map(_.expr)))
    val keys              = computed.iterator
    val keyed             = fns.map(f =>
      f.copy(
        partitionBy = f.partitionBy.map(_ => keys.next()),
        orderBy = f.orderBy.map(_.copy(expr = keys.next()))
      )
    )
    withoutKeys(RuntimePlan.Window(input, keyed, columns), in, input)(in.output ++ columns)

  /**
    * New columns added to (or, with `prepend`, prepended to) `child`, over the window calls of the
    * new columns
    */
  private def columnEdit(child: Relation, prepend: Boolean, items: List[Attribute]): RuntimePlan =
    val in                 = bindWithKeys(child)
    val (w, exprs, fields) = withWindows(in, items)
    val all                = planner.columnEditItems(in.schema, prepend, exprs, fields)
    projection(w, all.map(e => BExpr.of(e._1, w.output)), all.map(e => newColumn(e._2)))

  /** The input columns at positions `idx`, as a projection */
  private def projectIndexes(in: RuntimePlan, idx: IndexedSeq[Int]): RuntimePlan = projection(
    in,
    idx.map(i => BExpr(ColRef(in.output(i).id.value, in.output(i).ptype, in.output(i).name))),
    idx.map(i => newColumn(in.output(i).toField))
  )

  /**
    * Bind `items` over `in`, evaluating their window calls first: the window over `in` (or `in`
    * itself without window calls), and the items over its output (the input columns first)
    */
  private def withWindows(
      in: RuntimePlan,
      items: List[Attribute]
  ): (RuntimePlan, IndexedSeq[VExpr], IndexedSeq[Field]) =
    val (calls, (exprs, fields)) =
      planner.bindWithWindows(in.schema, items)(planner.bindItems(_, items))
    (calls.map(c => windowOver(in, c.windowCalls, c.schema)).getOrElse(in), exprs, fields)

  /** A projection over the window calls of its items */
  private def windowProject(p: Project): RuntimePlan =
    withSubqueryItems(bindWithKeys(p.child), p.selectItems) { (in, items) =>
      val (w, exprs, fields) = withWindows(in, items)
      projection(w, exprs.map(BExpr.of(_, w.output)), fields.map(newColumn))
    }

  private def project(p: Project): RuntimePlan =
    withSubqueryItems(bindWithKeys(p.child), p.selectItems) { (in, items) =>
      val binder          = Binder(planner, BindScope(in.schema))
      val (exprs, fields) = planner.bindItems(binder, items)
      projection(in, exprs.map(BExpr.of(_, in.output)), fields.map(newColumn))
    }

  /**
    * A projection `f` of select items over `in`. When the items fail to bind on a correlated scalar
    * subquery (or EXISTS), which the `Binder` plans alone, those become left joins extending `in`,
    * as in conditions (`Planner.rewriteSubqueries`), and `f` runs over the extended input. Each
    * rewritten item keeps its output name; the joined columns are hidden, so `*` leaves them out.
    * Items that bind keep their plan: uncorrelated subqueries stay plan-time constants
    */
  private def withSubqueryItems(in: RuntimePlan, items: List[Attribute])(
      f: (RuntimePlan, List[Attribute]) => RuntimePlan
  ): RuntimePlan =
    try
      f(in, items)
    catch
      case e: ColumnNotFound =>
        // Each correlated subquery plans alone once more to tell, so ask once per item
        val correlated = items.map(planner.hasCorrelatedSubquery)
        if !correlated.contains(true) then
          throw e
        var current = loweredInOrder(in)
        // A subquery correlated to an enclosing query further out stays unbound, as before: the
        // caller (e.g. `isCorrelated` of that query's subquery) sees the same ColumnNotFound
        val rewritten =
          try
            items
              .zip(correlated)
              .map {
                case (item, false) =>
                  item
                case (item, true) =>
                  val (extended, expr) = planner.rewriteSubqueries(
                    plans,
                    current,
                    item,
                    r => lowered(bindWithKeys(r)),
                    cond => lowered(bindWithKeys(cond))
                  )
                  current = extended
                  val value =
                    expr match
                      case s: SingleColumn =>
                        s.expr
                      case a: Alias =>
                        a.expr
                      case other =>
                        other
                  SingleColumn(NameExpr.fromString(planner.nameOf(item)), value, item.span)
                    .withSqlTextMarkOf(item)
              }
          catch
            case count: SubqueryColumnCount =>
              throw count
            case NonFatal(joined) =>
              throw planner.correlationError(e, joined, in.schema)
        f(current.plan, rewritten)

  /** The rows of a SELECT where the condition holds, evaluated as a hidden select item */
  private def qualify(q: Qualify): RuntimePlan =
    val name = planner.hiddenName("qualify")
    val item = SingleColumn(NameExpr.fromString(name), QualifyRewrite.conditionOverInput(q), NoSpan)
    val proj = bind(q.child.copy(selectItems = q.child.selectItems :+ item))
    val (cond, kept) = proj.output.partition(_.name == name)
    RuntimePlan.Project(
      RuntimePlan.Filter(proj, BExpr.ref(cond.head)),
      kept.map(BExpr.ref),
      kept.map(c => newColumn(c.toField))
    )

  private def shadowedKeys(keys: List[SortItem], select: Project): Map[SortItem, Expression] =
    val isSingleRow =
      !planner.isAggregationInput(select.child) &&
        planner.isAggregation(select.child, select.selectItems)
    if isSingleRow then
      Map.empty
    else
      keys.flatMap(k => QualifyRewrite.shadowedSortKey(k.sortKey, select).map(k -> _)).toMap

  /**
    * A sort. Subqueries in sort keys bind as plan-time constants through the same `Binder`, as in
    * select items
    */
  private def sort(s: Sort, limit: Option[Long]): RuntimePlan =
    val in      = bindWithKeys(s.child)
    val schema  = in.schema
    val orderBy = planner.resolveSortItems(s)
    // SQL's keys that read a column of the SELECT's input which an alias hides
    val shadowed: Map[SortItem, Expression] =
      s.child match
        case p: Project if s.readsInput =>
          shadowedKeys(orderBy, p)
        case q: Qualify if s.readsInput =>
          shadowedKeys(orderBy, q.child)
        case _ =>
          Map.empty
    // Keys over the input's positions
    val outKeys = orderBy.map { k =>
      try
        if shadowed.contains(k) then
          throw ColumnNotFound(k.sortKey.toString)
        Right(planner.sortKeys(Binder(planner, BindScope(schema)), List(k), schema).head)
      catch
        // A position out of range is an error, not a hidden sort key
        case e @ (_: ColumnNotFound | _: WvletLangException)
            if !k.sortKey.isInstanceOf[wvlet.lang.model.expr.LongLiteral] =>
          Left(e)
    }
    def orderKey(k: wvlet.lang.engine.exec.SortKey, over: RuntimePlan): OrderKey = OrderKey(
      BExpr.of(k.expr, over.output),
      k.ascending,
      k.nullsFirst
    )
    if outKeys.forall(_.isRight) then
      sorted(in, outKeys.map(k => orderKey(k.toOption.get, in)).toIndexedSeq, limit)
    else
      // ORDER BY an expression outside the select list (an input column, or an aggregate
      // over a grouping): evaluate it as a hidden select item
      val hidden = orderBy
        .zip(outKeys)
        .collect { case (k, Left(e)) =>
          (k, planner.hiddenName("sort"), e)
        }
      def hiddenItems(key: SortItem => Expression): List[Attribute] = hidden.map((k, name, _) =>
        SingleColumn(NameExpr.fromString(name), key(k), NoSpan)
      )
      val extended: Option[Relation] =
        SelectOverGroupsAt.unapply(s.child).getOrElse(s.child) match
          case p: Project =>
            // A flow `order by` reads the columns the projection computes
            def key(k: SortItem): Expression =
              if s.readsInput then
                shadowed.getOrElse(k, k.sortKey)
              else
                SqlGenerator.readComputedColumns(k.sortKey, p.selectItems)
            Some(p.copy(selectItems = p.selectItems ++ hiddenItems(key)))
          case q: Qualify =>
            val items = q.child.selectItems ++ hiddenItems(k => shadowed.getOrElse(k, k.sortKey))
            Some(q.copy(child = q.child.copy(selectItems = items)))
          // Flow `group by k | agg ... | order by n.sum` orders the groups by an aggregate
          case a: Agg =>
            Some(a.copy(aggExprs = a.aggExprs ++ hiddenItems(_.sortKey)))
          case g if planner.isAggregationInput(g) =>
            val star = AllColumns(Wildcard(NoSpan), None, NoSpan)
            Some(Project(g, star :: hiddenItems(_.sortKey), s.span))
          case _ =>
            None
      extended match
        case Some(child) =>
          val proj       = bind(child)
          val out        = proj.output
          val hiddenRefs =
            hidden
              .map { (k, name, e) =>
                // A pivot has no column for the hidden item
                val c  = out.find(_.name == name).getOrElse(throw e)
                val sk = planner.sortKey(k, ColRef(c.id.value, c.ptype, name))
                OrderKey(BExpr(sk.expr), sk.ascending, sk.nullsFirst)
              }
              .iterator
          // The select items keep their positions in the extended projection
          val keys = outKeys.map {
            case Right(k) =>
              orderKey(k, proj)
            case Left(_) =>
              hiddenRefs.next()
          }
          val ordered                       = sorted(proj, keys.toIndexedSeq, limit)
          def isSortKey(c: Column): Boolean =
            planner.isHidden(c.toField) && !planner.isUsingKey(c.name)
          if out.exists(isSortKey) then
            val keep = out.filterNot(isSortKey)
            RuntimePlan.Project(ordered, keep.map(BExpr.ref), keep.map(c => newColumn(c.toField)))
          else
            ordered
        case _ =>
          throw outKeys
            .collectFirst { case Left(e) =>
              e
            }
            .get
      end match
    end if

  end sort

end RuntimeBinder
