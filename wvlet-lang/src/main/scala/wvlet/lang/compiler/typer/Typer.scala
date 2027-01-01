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

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.pipeline.ModelBuildSpec
import wvlet.lang.compiler.pipeline.ModelKeys
import wvlet.lang.compiler.pipeline.SnapshotModel
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CatalogSite
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.MethodSymbolInfo
import wvlet.lang.compiler.ModelSymbolInfo
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.Phase
import wvlet.lang.compiler.QueryLimits
import wvlet.lang.compiler.TermName
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.ValSymbolInfo
import wvlet.lang.model.expr.ArrayConstructor
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.TypedExpression
import wvlet.lang.model.expr.WindowApply
import wvlet.lang.compiler.transform.ExpressionEvaluator
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.analyzer.AggregationFunctions
import wvlet.lang.compiler.analyzer.AggregationResolver
import wvlet.lang.compiler.analyzer.FunctionInliner
import wvlet.lang.compiler.analyzer.GroupedRows
import wvlet.lang.compiler.analyzer.RelationRefResolver
import wvlet.lang.compiler.analyzer.TableBindings
import wvlet.lang.compiler.analyzer.TypeClasses
import wvlet.lang.compiler.analyzer.ValTableTypes
import wvlet.lang.compiler.TypeClassMapping
import wvlet.lang.compiler.transform.FlowCheck
import wvlet.lang.compiler.transform.FlowParams
import wvlet.lang.compiler.transform.MergePlan
import wvlet.lang.compiler.transform.ShellStage
import wvlet.lang.model.expr.ArithmeticBinaryExpr
import wvlet.lang.model.expr.ArithmeticUnaryExpr
import wvlet.lang.model.expr.CaseExpr
import wvlet.lang.model.expr.IfExpr
import wvlet.lang.model.expr.ParenthesizedExpression
import wvlet.lang.model.expr.BinaryExprType
import wvlet.lang.model.expr.ConditionalExpression
import wvlet.lang.model.expr.ContextInputRef
import wvlet.lang.model.expr.DotRef
import wvlet.lang.model.expr.FunctionApply
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.LambdaExpr
import wvlet.lang.model.expr.LongLiteral
import wvlet.lang.model.expr.NativeExpression
import wvlet.lang.model.expr.NoJoinCriteria
import wvlet.lang.model.expr.SingleColumn
import wvlet.lang.model.expr.SortItem
import wvlet.lang.model.expr.Window
import wvlet.lang.model.expr.InRelation
import wvlet.lang.model.expr.NotInRelation
import wvlet.lang.model.expr.SubQueryExpression
import wvlet.lang.model.expr.TupleInRelation
import wvlet.lang.model.expr.TupleNotInRelation
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.lang.model.DataType.AggregationType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.expr.ColumnDef
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.QualifiedName
import wvlet.lang.model.expr.UnquotedIdentifier
import wvlet.lang.model.expr.UnresolvedGroupingKey
import wvlet.lang.compiler.parser.DataTypeParser
import wvlet.lang.model.plan.*
import wvlet.lang.model.Type
import wvlet.lang.model.Type.NoType
import wvlet.lang.model.Type.FunctionType
import wvlet.uni.log.LogSupport

/**
  * The type resolution phase, using bottom-up traversal and in-place tpe assignment.
  *
  * Context carries TyperState for typing-specific state (following Scala 3 pattern).
  *
  * The typer operates in two phases:
  *   1. Pre-scan: Register symbols (TypeDef, ModelDef) before typing so they can be referenced
  *   2. Type: Bottom-up traversal with context-aware scope management
  */
object Typer extends Phase("typer") with LogSupport:

  /**
    * The maximum number of function-resolution rounds per relation. Each round resolves at least
    * one link of a chained method call, so chains longer than this are exceedingly unlikely. Defs
    * that call each other in lambdas take a round for each level, which comes on top
    */
  private inline val maxFunctionResolutionRounds = 10

  /**
    * Returns true if the expression already carries a resolved data type in either the dataType or
    * tpe field. An ErrorType in tpe does not count, so a later pass may still resolve it
    */
  private def hasResolvedType(e: Expression): Boolean =
    e.dataType.isResolved || (
      e.tpe match
        case dt: DataType if dt.isResolved =>
          true
        case _ =>
          false
    )

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    trace(s"Running new typer on ${unit.sourceFile.fileName}")

    unit.savedTableTypes = Map.empty
    // Phase 1: Pre-scan to register symbols
    val preScanCtx = preScan(unit.unresolvedPlan)(using context)

    // Phase 2: Type the plan bottom-up with context-aware scope management
    val typed = typePlan(unit.unresolvedPlan)(using preScanCtx)

    // Validate the settled tree: only mismatches that survived the typing fixpoint count,
    // so intermediate states (pre-inlining aggregation shorthands, unresolved operands) do
    // not produce false diagnostics
    collectTypeMismatches(typed)(using preScanCtx)

    // Attach the collected type errors to the unit as diagnostics and report them
    unit.typerErrors = preScanCtx.typerErrors
    if preScanCtx.hasTyperErrors then
      // Text that is being edited has errors all the time
      if context.global.compilerOptions.logDiagnostics && !unit.keepsIntactStatements then
        warn(s"Typing diagnostics in ${unit.sourceFile.fileName}:")
        preScanCtx
          .typerErrors
          .foreach { err =>
            val label =
              err.severity match
                case TyperError.Severity.Warning =>
                  "[warning]"
                case TyperError.Severity.Error =>
                  "[error]"
            warn(s"  ${label} ${err.message} at ${err.sourceLocation(using context)}")
          }
      // Warnings (e.g., duplicate type definitions) never fail the compilation, even in
      // strict mode
      val strict = context.global.compilerOptions.failOnTypeErrors
      preScanCtx
        .typerErrors
        .find(e => e.isFatal || (strict && e.severity == TyperError.Severity.Error))
        .foreach { first =>
          throw first.statusCode.newException(first.message, first.sourceLocation(using context))
        }

    // Store the typed plan in CompilationUnit
    unit.resolvedPlan = typed
    unit

  end run

  /**
    * Returns true for a concrete scalar SQL type. Type-mismatch diagnostics only fire when both
    * operands are concrete scalars: aggregation contexts type their columns as virtual arrays by
    * design, and unbound generic parameters can slip through isResolved, so anything beyond plain
    * scalars would produce false diagnostics
    */
  private def isConcreteScalar(t: DataType): Boolean =
    t match
      case DataType.IntType | DataType.LongType | DataType.FloatType | DataType.DoubleType |
          DataType.StringType | DataType.BooleanType | DataType.NullType | DataType.JsonType |
          DataType.DateType =>
        true
      case t: DataType.TimestampType =>
        t.field == DataType.TimestampField.TIMESTAMP
      case d: DataType.DecimalType =>
        d.isResolved
      case _ =>
        false

  /**
    * An array, whose methods are all known. A scalar is not: a method call on it may name a
    * function of the target that the catalogs take other types for (`v.acos` of a decimal). Nor is
    * a struct, which has no type of its own yet
    */
  private def hasNoMembers(t: Type): Boolean =
    t match
      // A source without types (a JSON file) may read a struct as array(any)
      case a: DataType.ArrayType =>
        a.elemType.isResolved && a.elemType != DataType.AnyType
      case _ =>
        false

  /** The values of a struct column in a group. A sampled file may not show all of its fields */
  private def isGroupOfStructs(t: Type): Boolean =
    t match
      case DataType.ArrayType(_: DataType.RecordType) =>
        true
      case _ =>
        false

  /** A function of this name that could take a value of type `t` as its first argument */
  private def hasFunctionFor(name: String, t: Type)(using ctx: Context): Boolean =
    def accepts(param: DataType): Boolean =
      !param.isInstanceOf[DataType.PrimitiveType] && !param.isInstanceOf[DataType.SchemaType] ||
        param == DataType.AnyType || param == DataType.UnknownType
    ctx
      .findAllSymbolsByName(Name.termName(name))
      .map(_.symbolInfo)
      .exists {
        case m: MethodSymbolInfo if !m.owner.isTypeSymbol =>
          m.ft.args.headOption.forall(a => accepts(a.dataType))
        case _ =>
          false
      }

  // `(d + d) + 'x'`: a parenthesized operand doesn't carry its error
  private def hasError(e: Expression): Boolean =
    e.tpe.isInstanceOf[Type.ErrorType] || e.children.exists(hasError)

  private def isStringAddedToInstant(op: ArithmeticBinaryExpr): Boolean =
    def isInstant(t: DataType): Boolean =
      t match
        case DataType.DateType | DataType.TimestampType(DataType.TimestampField.TIMESTAMP, _, _) =>
          true
        case _ =>
          false
    val (l, r) = (op.left.dataType, op.right.dataType)
    op.exprType == BinaryExprType.Add && (isInstant(l) && r.isText || l.isText && isInstant(r))

  private def unknownMember(d: DotRef, grouped: Boolean)(using ctx: Context): Nothing =
    val name = d.name.leafName
    val hint =
      if grouped then
        " (after group by, a column holds the values of a group: aggregate them first)"
      else
        ""
    throw StatusCode
      .FUNCTION_NOT_FOUND
      .newException(
        s"${d.qualifier.tpe} has no method '${name}'${hint}",
        ctx.sourceLocationAt(d.span)
      )

  /**
    * Report type mismatches remaining in the fully typed tree. A binary operation whose result type
    * is an ErrorType while both operand types are concrete scalars is a genuine user error; error
    * results over unresolved or virtual operand types are deferred states, not diagnostics
    */
  private def collectTypeMismatches(plan: LogicalPlan)(using ctx: Context): Unit =
    // An ErrorType inherited from an operand is a propagated state, not a new mismatch: only
    // the node where the error originated reports a diagnostic. Without this check, a single
    // mismatch under an AND-chain reports once per enclosing conjunct, each time with the
    // boolean operand types of the AND ("expected boolean, got boolean")
    def isErrorOrigin(op: Expression): Boolean =
      !op.children.exists(_.tpe.isInstanceOf[Type.ErrorType])

    // A relation alias may carry the type of the values it names (`from [[1, [2]]] as t(id, xs)`)
    lazy val aliases: Set[String] =
      val names = Set.newBuilder[String]
      plan.traverse { case a: AliasedRelation =>
        names += a.alias.leafName
      }
      names.result()

    def isAlias(e: Expression): Boolean =
      e match
        case i: Identifier =>
          aliases.contains(i.leafName)
        case _ =>
          false

    // A target that takes any function name may have a function its catalog lacks
    // (`xs.list_sum()` on DuckDB), called with the method syntax of its SQL
    val calls = java.util.IdentityHashMap[Expression, Expression]()
    if !ctx.dbType.checksFunctionNames then
      plan.traverseAllExpressions { case f: FunctionApply =>
        calls.put(f.base, f.base)
      }
    lazy val grouped =
      var found = false
      plan.traverse { case _: GroupBy =>
        found = true
      }
      found

    plan.traverseAllExpressions {
      case d: DotRef
          if d.tpe.isInstanceOf[Type.ErrorType] && hasNoMembers(d.qualifier.tpe) &&
            !calls.containsKey(d) && !isAlias(d.qualifier) &&
            !(grouped && isGroupOfStructs(d.qualifier.tpe)) &&
            !hasFunctionFor(d.name.leafName, d.qualifier.tpe) =>
        unknownMember(d, grouped)
      case op: ArithmeticBinaryExpr
          if op.tpe.isInstanceOf[Type.ErrorType] && !op.children.exists(hasError) &&
            !ctx.compilationUnit.isSQL && isStringAddedToInstant(op) =>
        throw StatusCode
          .TYPE_ERROR
          .newException(
            s"${op.left.dataType} + ${op.right.dataType} is not supported: add a duration " +
              s"(1.days or '1 day':duration), or convert to a string first (d::string + 'x')",
            ctx.sourceLocationAt(op.span)
          )
      case op: ArithmeticBinaryExpr if op.tpe.isInstanceOf[Type.ErrorType] && isErrorOrigin(op) =>
        if isConcreteScalar(op.left.dataType) && isConcreteScalar(op.right.dataType) then
          ctx.addTyperError(TypeMismatch(op.left.dataType, op.right.dataType, op))
      case op: ConditionalExpression if op.tpe.isInstanceOf[Type.ErrorType] && isErrorOrigin(op) =>
        val types = op.children.map(_.dataType).toList
        if types.nonEmpty && types.forall(isConcreteScalar) then
          ctx.addTyperError(
            TypeMismatch(
              types.headOption.getOrElse(DataType.UnknownType),
              types.lastOption.getOrElse(DataType.UnknownType),
              op
            )
          )
    }

  end collectTypeMismatches

  // ============================================
  // Phase 1: Pre-scanning for symbol registration
  // ============================================

  /**
    * Pre-scan the plan to register symbols before typing. This ensures that forward references can
    * be resolved during the typing phase.
    */
  private def preScan(plan: LogicalPlan)(using ctx: Context): Context =
    plan match
      case p: PackageDef =>
        // Enter package scope and pre-scan statements
        val packageCtx = ctx.newContext(p.symbol)
        p.statements.foldLeft(packageCtx)(preScanStatement)
      case r: Relation =>
        preScanRelation(r)
      case _ =>
        ctx

  /**
    * Pre-scan a statement to register its symbol
    */
  private def preScanStatement(ctx: Context, stmt: LogicalPlan): Context =
    stmt match
      case t: TypeDef =>
        ctx.enter(t.symbol)
        ctx
      case m: ModelDef =>
        ctx.enter(m.symbol)
        ctx
      case i: Import =>
        ctx.withImport(i)
      case r: Relation =>
        preScanRelation(r)(using ctx)
      case _ =>
        ctx

  /**
    * Pre-scan a relation to register table/file symbols
    */
  private def preScanRelation(r: Relation)(using ctx: Context): Context =
    r.traverse { case s: HasTableOrFileName =>
      ctx.enter(s.symbol)
    }
    ctx

  // ============================================
  // Phase 2: Context-aware typing
  // ============================================

  /**
    * Main typing entry point - types a plan with context-aware scope management
    */
  private def typePlan(plan: LogicalPlan)(using ctx: Context): LogicalPlan =
    plan match
      // Handle PackageDef - creates new scope for statements
      case p: PackageDef =>
        val typedStatements = typeStatements(p.statements, ctx.newContext(p.symbol))
        val typedPackage    = p.copy(statements = typedStatements)
        // A case-class copy does not carry over the mutable symbol/comment fields
        typedPackage.copyMetadataFrom(p)
        TyperRules.typeStatement(typedPackage)
        typedPackage
      // Handle TypeDef - enters type scope for methods
      case t: TypeDef =>
        val typeCtx = ctx.newContext(t.symbol)
        // Set input type from the type's schema for field access
        val inputType  = t.symbol.dataType
        val bodyCtx    = typeCtx.withInputType(inputType)
        val typedElems = t
          .elems
          .map { elem =>
            typeTypeElem(elem)(using bodyCtx)
          }
        val typedTypeDef = t.copy(elems = typedElems)
        // A case-class copy does not carry over the mutable symbol/comment fields
        typedTypeDef.copyMetadataFrom(t)
        TyperRules.typeStatement(typedTypeDef)
        typedTypeDef
      // Handle ModelDef - enters model scope with parameters
      case m: ModelDef =>
        typeModelDef(m)
      // Handle FlowDef - resolve stage bodies with previously-defined stages in scope
      case f: FlowDef =>
        resolveFlowDef(f)(using ctx.newContext(f.symbol))
      // Handle Relation - propagate input type through relational operators
      case r: Relation =>
        val resolved = resolveClauses(resolveRelation(r), Map.empty)
        MissingColumnCheck.report(resolved)
        resolved
      // Handle ForLoop - types the body once with the loop variable in scope
      case f: ForLoop =>
        typeForLoop(f)
      // Handle TransactionBlock - types the body as top-level statements
      case t: TransactionBlock =>
        t.body.foldLeft(ctx)(preScanStatement)
        val typed = t.copy(body = typeStatements(t.body, ctx))
        // A case-class copy does not carry over the mutable symbol/comment fields
        typed.copyMetadataFrom(t)
        typed
      // Handle ValDef - evaluate native function references in the bound expression once, since a
      // val names one value (e.g. val id = ulid_string)
      case v: ValDef =>
        // A lambda draws again for every element of its list
        def evalNatives(e: Expression): Expression =
          e match
            case l: LambdaExpr =>
              l
            case n: NativeExpression =>
              ExpressionEvaluator.eval(n)(using ctx)
            case other =>
              other.mapChildExpressions(evalNatives)
        val declared =
          (v.dataType, v.expr) match
            case (s: SchemaType, rows: ArrayConstructor) =>
              ValTableTypes.convert(rows, s) { m =>
                throw StatusCode
                  .TYPE_ERROR
                  .newException(m.message, m.value.sourceLocation(using ctx))
              }
            case _ =>
              v.expr
        // The name in `uuid()` is inlined with its call below
        val calledNames = List.newBuilder[Expression]
        declared.traverseExpressions { case f: FunctionApply =>
          calledNames += f.base
        }
        val called  = calledNames.result()
        val newExpr = evalNatives(
          declared.transformUpExpression {
            case id: Identifier if id.unresolved && id.nonEmpty && !hasResolvedType(id) =>
              FunctionInliner
                .findNativeFunction(ctx, id.fullName)
                .orElse(
                  if called.exists(_ eq id) then
                    None
                  else
                    FunctionInliner.inlineBareFunction(id)(using ctx)
                )
                .getOrElse(id)
            // ulid_string()
            case f: FunctionApply if f.args.isEmpty && f.base.isInstanceOf[NativeExpression] =>
              f.base
          }
        )
        val typedValDef =
          // The inlined functions may call native ones, too
          val resolved = evalNatives(resolveCalls(newExpr))
          if resolved eq v.expr then
            v
          else
            val copied = v.copy(expr = resolved)
            // A case-class copy does not carry over the mutable symbol/comment fields
            copied.copyMetadataFrom(v)
            copied
        TyperRules.typeStatement(typedValDef)
        // A bare def call in the bound expression is typed now: cast it to its declared type
        val castExpr = typedValDef
          .expr
          .transformUpExpression {
            case TypedExpression(l: LongLiteral, t, _, _) if l.dataType == t =>
              l
            case t: TypedExpression =>
              FunctionInliner.declaredReturnCast(t).getOrElse(t)
          }
        val done =
          if castExpr eq typedValDef.expr then
            typedValDef
          else
            val copied = typedValDef.copy(expr = castExpr)
            copied.copyMetadataFrom(typedValDef)
            TyperRules.typeStatement(copied)
            copied
        // Where the val is read, its methods are looked up by its type
        done.symbol.symbolInfo match
          case info: ValSymbolInfo
              if !info.dataType.isResolved && !info.dataType.isInstanceOf[SchemaType] &&
                done.expr.dataType.isResolved =>
            done.symbol.symbolInfo = info.copy(tpe = done.expr.dataType)
          case _ =>
        done
      case u: UseSchema =>
        // The name in `use <schema>` is a namespace reference, not a value expression: mark it
        // typed so it doesn't surface as an unresolved expression
        markNamespaceRef(u.schema)
        typeNode(u)
      case u: UseConnector =>
        markNamespaceRef(u.connector)
        typeNode(u)
      case u: UseDatabase =>
        markNamespaceRef(u.name)
        typeNode(u)
      case u: UseDevice =>
        markNamespaceRef(u.device)
        typeNode(u)
      // `create table <name>` action (Wvlet sources only): the columns come from the `table`
      // declaration in scope. SQL sources may legitimately have column-less CREATE TABLE forms
      // (e.g. Trino's CREATE TABLE ... WITH (properties)), which are left as parsed
      case c: CreateTable if c.tableElems.isEmpty && !ctx.compilationUnit.sourceFile.isSQL =>
        markNamespaceRef(c.table)
        TableBindings.declarationFor(c.table.fullName) match
          case Some(decl) =>
            // A declaration bound with `in <catalog>.<schema>` qualifies the create target, so
            // the created table lands where reads of the declared name resolve
            val tableExpr = decl.boundName.map(_.toExpr).getOrElse(c.table)
            markNamespaceRef(tableExpr)
            val typed = c.copy(table = tableExpr, tableElems = decl.columns)
            typed.copyMetadataFrom(c)
            typeNode(typed)
          case None =>
            val hint = TableBindings
              .declaredBindingOf(c.table.leafName)
              .map { (catalog, schema) =>
                s"The declaration of '${c.table.leafName}' is bound to ${catalog}.${schema}; " +
                  s"reference it as ${catalog}.${schema}.${c.table.leafName}"
              }
              .getOrElse(
                s"Declare its shape first: table ${c.table.leafName} = { <column>: <type>, ... }"
              )
            throw StatusCode
              .TABLE_NOT_FOUND
              .newException(
                s"No table declaration found for 'create table ${c.table.fullName}'. ${hint}",
                c.sourceLocation
              )
      case d: DDL =>
        // DDL statement names are catalog references, not value expressions
        d match
          case c: CreateSchema =>
            markNamespaceRef(c.schema)
          case s: DropSchema =>
            markNamespaceRef(s.schema)
          case dt: DropTable =>
            markNamespaceRef(dt.table)
            if !dt.ifExists then
              warnUnknownStaticCatalogTarget("drop table", dt.table)
          case ct: CreateTable =>
            markNamespaceRef(ct.table)
          case v: DropView =>
            markNamespaceRef(v.viewName)
          case r: RenameDatabase =>
            markNamespaceRef(r.database)
            markNamespaceRef(r.renameTo)
          case a: AttachDatabase =>
            markNamespaceRef(a.alias)
          case c: CreateDatabase =>
            markNamespaceRef(c.alias)
          case c: CreateSnapshot =>
            markNamespaceRef(c.name)
          case c: CloneTable =>
            markNamespaceRef(c.table)
            markNamespaceRef(c.source)
          case r: RestoreTable =>
            markNamespaceRef(r.table)
            r.as.foreach(markNamespaceRef)
          case a: AlterTable =>
            markNamespaceRef(a.table)
            if !a.ifExists then
              warnUnknownStaticCatalogTarget("reshape", a.table)
            a.operations
              .foreach {
                case c: AddColumnOp =>
                  markNamespaceRef(c.column.columnName)
                case r: RenameColumnOp =>
                  markNamespaceRef(r.oldName)
                  markNamespaceRef(r.newName)
                case dc: DropColumnOp =>
                  markNamespaceRef(dc.column)
                case r: RenameTableOp =>
                  markNamespaceRef(r.newName)
                case _ =>
              }
          case _ =>
        end match
        typeNode(d)
      case t: Truncate =>
        t.target match
          case q: QualifiedName =>
            markNamespaceRef(q)
            warnUnknownStaticCatalogTarget("truncate", q)
          case _ =>
        typeNode(t)
      // Default: bottom-up typing for other nodes
      case other =>
        val withTypedChildren = other.mapChildrenOutermost(typePlan)
        typeNode(withTypedChildren)

  /**
    * Type a model definition: the model body is typed in a child context that carries the model
    * parameters as the input schema. Called during the regular typing of a compilation unit, and by
    * [[ModelDefCompleter]] to type a model on demand from its defining context when another unit
    * references the model before its unit has been typed
    */
  def typeModelDef(m: ModelDef)(using ctx: Context): ModelDef =
    // Reject invalid `with { materialized: ... }` configs at compile time
    val spec     = ModelBuildSpec.of(m)
    val modelCtx = ctx.newContext(m.symbol)
    // Register parameters in input type
    val paramTypes = m.params.map(p => NamedType(p.name, p.dataType))
    val inputType  = SchemaType(
      parent = None,
      typeName = Name.typeName(s"${m.name.name}_params"),
      columnTypes = paramTypes
    )
    // The body of `model m in <connector>` resolves tables and stdlib variants as the connector
    m.connector.foreach(markNamespaceRef)
    val pinned = m
      .connector
      .flatMap(c => ctx.connectorCatalog(c.fullName))
      .filter(_.site == CatalogSite.Connector)
    val bodyCtx = pinned.foldLeft(modelCtx.withInputType(inputType))(_.withPinnedCatalog(_))
    val body    =
      if spec.isSnapshot then
        SnapshotModel.withValidity(m.child, spec.snapshot)
      else
        m.child
    val typedChild    = typePlan(body)(using bodyCtx)
    val typedModelDef =
      typedChild match
        case q: Query =>
          val copied = m.copy(child = q)
          // A case-class copy does not carry over the mutable symbol/comment fields
          copied.copyMetadataFrom(m)
          copied
        case _ =>
          // Should not happen for well-formed ModelDef
          m
    if m.parents.nonEmpty then
      ModelKeys.check(m, typedModelDef.child)
    if spec.isSnapshot then
      SnapshotModel.check(typedModelDef, spec.snapshot)
    TyperRules.typeStatement(typedModelDef)
    typedModelDef

  end typeModelDef

  private def hasUnresolvedUnderscore(r: Relation): Boolean =
    var found = false
    r.childExpressions
      .foreach { e =>
        e.traverseExpressions {
          case c: ContextInputRef if !c.dataType.isResolved =>
            found = true
        }
      }
    found

  /**
    * Resolve a relation tree: table/model/file references, partial-query and function inlining,
    * aggregation expressions, and in-place typing. Also used by GenSQL to re-resolve model bodies
    * after model expansion
    */
  def resolveRelation(r: Relation)(using ctx: Context): Relation = resolveRelation(r, Map.empty)

  /**
    * Type a statement again when it runs, with the tables that the catalog has by then: those of a
    * database that an earlier statement opened weren't known when the script compiled
    */
  def retype(statement: LogicalPlan)(using Context): LogicalPlan = typePlan(statement)

  /**
    * Inline the function and method calls of an expression that reads no columns, as a query does,
    * and type it
    */
  private def resolveCalls(e: Expression)(using ctx: Context): Expression =
    val hasCalls = (e :: e.collectSubExpressions).exists {
      case _: FunctionApply | _: DotRef | _: SubQueryExpression | _: InRelation | _: NotInRelation |
          _: TupleInRelation | _: TupleNotInRelation =>
        true
      case _ =>
        false
    }
    if !hasCalls then
      // The parser knows no type for these
      val isUntyped = (e :: e.collectSubExpressions).exists {
        case _: IfExpr | _: CaseExpr | _: ParenthesizedExpression | _: ArithmeticBinaryExpr |
            _: TypedExpression | _: Identifier | _: ArithmeticUnaryExpr =>
          true
        case _ =>
          false
      }
      if isUntyped then
        typeExpression(e)
      e
    else
      val item = SingleColumn(NameExpr.EmptyName, e, e.span)
      resolveRelation(Project(EmptyRelation(e.span), List(item), e.span)) match
        case Project(_, List(c: SingleColumn), _) =>
          c.expr
        case _ =>
          e

  /**
    * Scope-taking variant of resolveRelation. The scope carries locally-defined relation names
    * (e.g. flow stage names) visible only within the enclosing definition, so their references are
    * typed in place without symbol registration
    */
  private def resolveRelation(r: Relation, scope: Map[String, RelationType])(using
      ctx: Context
  ): Relation =
    // Resolve structural references (tables, models, files, partial queries, underscores) and
    // type each node's expressions in a single bottom-up pass. Interleaving resolution and
    // typing matters: several relation nodes memoize their relationType on first access, so a
    // parent must not read a child's relation type before the child's expressions are typed
    val prepared = prepare(r, scope).asInstanceOf[Relation]
    // Inline function calls and aggregation expressions only when candidates are present.
    // Chained method calls (e.g. x.to_double.round(1)) resolve one link per round, so iterate
    // to a fixpoint
    var current = prepared
    if needsFunctionResolution(current) then
      var continue = true
      var rounds   = 0
      val growth   = QueryLimits.growthByDefinitions
      def checked(call: Expression, inlined: Expression): Expression =
        if growth.isTooLarge(call, inlined) then
          throw FunctionInliner.tooLarge("The call of a function", call)
        inlined
      // The names that the query has, not those of the bodies of inlined defs
      val written = java.util.IdentityHashMap[Identifier, Unit]()
      prepared.traverse { case p =>
        p.childExpressions
          .foreach(
            _.traverseExpressions { case id: Identifier =>
              written.put(id, ())
            }
          )
      }
      def lambdaDepth: Int =
        var depth = 0
        current.traverseExpressions { case l: LambdaExpr =>
          depth = depth.max(l.inlinePath.size)
        }
        depth
      while continue &&
        (rounds < maxFunctionResolutionRounds || rounds < maxFunctionResolutionRounds + lambdaDepth)
      do
        rounds += 1
        // Inline function applications, bare member references, and native function
        // references in a single bottom-up pass. A FunctionApply and its base DotRef are
        // resolved as one unit: the member name belongs to the apply, so the bare-member rule
        // never sees it. This lets a name mix no-arg and arg-taking variants (e.g. mk_string
        // and mk_string(separator)) — a bare DotRef reached directly is genuinely bare and
        // resolves only to a no-arg variant
        // A bare zero-argument def expands only where the input columns are all known: with an
        // unknown schema (e.g. a table missing from the catalog), the identifier may be a column
        var expandBareDefs = true
        // The same holds in a subquery for the columns of the queries around it
        val outerColumns = outerColumnReferences(current)
        // f(x) over (...): the declared type of f applies to the windowed value
        def hoistDeclaredType(w: WindowApply, t: TypedExpression): Expression = t.copy(child =
          w.copy(base = t.child)
        )
        // The defs that the visited expression was inlined from in the earlier rounds
        var inlinePath: List[Symbol] = ctx.typerState.activeFunctions
        // Whether the visited relation is one whose aggregations such as `x.avg` are resolved below
        var hasAggregations = false
        val receivers       = FunctionInliner.Receivers(e =>
          hasAggregations && AggregationResolver.isAggregationShorthand(e)
        )
        // The names that the lambdas around the visited expression bind
        var lambdaParams: Set[String]                      = Set.empty
        def inlineBare(id: Identifier): Option[Expression] =
          val path = ctx.typerState.originOf(id).getOrElse(inlinePath)
          FunctionInliner
            .findBareFunction(id)
            .map { m =>
              val inlined = checked(id, FunctionInliner.inlineFunctionBody(id, m, Nil, path))
              ctx.typerState.addOrigins(inlined, m.symbol :: path)
              inlined
            }
        // A bare integer or val as written is a position, but the result of a def is a value
        def inlineKey(key: Expression): Expression =
          inlineExpr(key) match
            case k @ (_: LongLiteral | _: Identifier) if !(k eq key) =>
              ParenthesizedExpression(k, k.span)
            case k =>
              k
        def inlineExpr(e: Expression): Expression =
          e match
            case l: LambdaExpr if l.inlinePath.nonEmpty && !(l.inlinePath eq inlinePath) =>
              val enclosing = inlinePath
              inlinePath = l.inlinePath
              try inlineExpr(l)
              finally inlinePath = enclosing
            case l: LambdaExpr =>
              val enclosing = lambdaParams
              lambdaParams = lambdaParams ++ l.args.map(_.leafName)
              try l.mapChildExpressions(inlineExpr)
              finally lambdaParams = enclosing
            case w @ WindowApply(t: TypedExpression, _, _, _) =>
              // Before the children, which would cast the body inside the window
              inlineExpr(hoistDeclaredType(w, t))
            case f: FunctionApply =>
              val newBase =
                f.base match
                  case d: DotRef =>
                    // Only the qualifier is a free expression; the member name is bound by
                    // this apply
                    val q = inlineExpr(d.qualifier)
                    if q eq d.qualifier then
                      d
                    else
                      d.copy(qualifier = q)
                  case id: Identifier =>
                    // The function name is bound by this apply, not a bare reference
                    id
                  case other =>
                    inlineExpr(other)
              val newArgs = f
                .args
                .map { a =>
                  inlineExpr(a) match
                    case fa: FunctionArg =>
                      fa
                    case _ =>
                      a
                }
              val newWindow = f
                .window
                .map { w =>
                  inlineExpr(w) match
                    case nw: Window =>
                      nw
                    case _ =>
                      w
                }
              val newFilter = f.filter.map(inlineExpr)
              val changed   =
                !(newBase eq f.base) || newArgs.lazyZip(f.args).exists(_ ne _) ||
                  newWindow.lazyZip(f.window).exists(_ ne _) ||
                  newFilter.lazyZip(f.filter).exists(_ ne _)
              val fa =
                if changed then
                  f.copy(base = newBase, args = newArgs, window = newWindow, filter = newFilter)
                else
                  f
              checked(
                fa,
                FunctionInliner.resolveFunctionApply(
                  fa,
                  FunctionInliner.inlinePathOf(fa, inlinePath),
                  lambdaParams,
                  receivers
                )
              )
            case d: DotRef =>
              val q  = inlineExpr(d.qualifier)
              val nd =
                if q eq d.qualifier then
                  d
                else
                  d.copy(qualifier = q)
              FunctionInliner.findInlinableDef(nd, lambdaParams, receivers, bareMember = true) match
                case Some(m) =>
                  checked(nd, FunctionInliner.inlineFunctionBody(nd, m, Nil, inlinePath))
                case _ =>
                  nd
            case c: SingleColumn =>
              // The alias is a name, not a reference: only the expression is inlined
              val e = inlineExpr(c.expr)
              if e eq c.expr then
                c
              else
                val nc = c.copy(expr = e)
                nc.copyMetadataFrom(c)
                nc
            case s: SortItem =>
              val k = inlineKey(s.sortKey)
              if k eq s.sortKey then
                s
              else
                s.copy(sortKey = k)
            case g: UnresolvedGroupingKey if g.name.isEmpty =>
              val k = inlineKey(g.child)
              if k eq g.child then
                g
              else
                g.copy(child = k)
            case other =>
              other.mapChildExpressions(inlineExpr) match
                case id: Identifier
                    if id.unresolved && id.nonEmpty && !hasResolvedType(id) &&
                      !(written.containsKey(id) && outerColumns.get(id) == OuterColumn.Known) =>
                  // Replace references to native (compile-time evaluated) functions, and expand
                  // bare zero-argument defs such as `current_date`
                  FunctionInliner
                    .findNativeFunction(ctx, id.fullName)
                    .orElse {
                      if expandBareDefs &&
                        !(written.containsKey(id) && outerColumns.containsKey(id))
                      then
                        inlineBare(id)
                      else
                        None
                    }
                    .getOrElse(id)
                case t: TypedExpression =>
                  // The body was typed in the round after it was inlined
                  FunctionInliner.declaredReturnCast(t).getOrElse(t)
                case w @ WindowApply(t: TypedExpression, _, _, _) =>
                  hoistDeclaredType(w, t)
                case done =>
                  done
          end match
        end inlineExpr
        val fnInlined = current
          .transformUp {
            // Test expressions form an assertion DSL evaluated by the test runner, so keep
            // them as written (the aggregation resolver skips ShouldExpr for the same reason)
            case t: TestRelation =>
              t
            case r: Relation =>
              expandBareDefs = r.children.forall(_.relationType.isResolved)
              hasAggregations = r.isInstanceOf[GeneralSelection]
              r.transformChildExpressions { case e: Expression =>
                inlineExpr(e)
              }
          }
          .asInstanceOf[Relation]
        // Inline aggregation functions applied via dot syntax (e.g. expr.sum) and expand
        // grouping-key indexes (_1, _2, ...) in select clauses
        val aggResolved = AggregationResolver.resolveAggregations(fnInlined)
        if aggResolved eq current then
          continue = false
        else
          // Re-type so the inlined bodies get tpe assigned for the next round. The rewrites above
          // may have read the relation types of nodes they rewrote, which keep them, untyped
          val known = java.util.IdentityHashMap[LogicalPlan, Unit]()
          current.traverse { case p =>
            known.put(p, ())
          }
          val renewed = aggResolved.renewed(known.containsKey(_)).asInstanceOf[Relation]
          typeRelation(renewed)
          current = renewed
      end while
    end if
    current

  end resolveRelation

  /**
    * Apply the partial queries in the body of a function that is being inlined. The names in it are
    * those of its definition, not the ones of the query that calls it
    */
  private[compiler] def applyFragments(
      body: Expression,
      activeFunctions: List[Symbol],
      args: List[Expression],
      callers: List[Symbol]
  )(using context: Context): Expression =
    given Context = context.withActiveFunctions(activeFunctions)
    val growth    = QueryLimits.growthByDefinitions
    def visit(plan: LogicalPlan, scope: Map[String, RelationType]): LogicalPlan =
      plan match
        case p: PartialQueryApply =>
          // The body may use the functions named in the arguments without being a recursion
          args.foreach(context.typerState.addOrigins(_, callers))
          val applied = prepare(p, scope)
          if growth.isTooLarge(p, applied) then
            throw FunctionInliner.tooLarge(s"Partial query ${p.partialQueryRef.leafName}", p)
          applied
        case w: WithQuery =>
          var cteScope = scope
          val newDefs  = w
            .queryDefs
            .map { d =>
              val applied = visit(d, cteScope).asInstanceOf[AliasedRelation]
              // The definition isn't typed yet
              cteScope += d.alias.fullName -> DataType.UnresolvedRelationType(d.alias.fullName)
              cteScope +=
                d.alias.fullName.toLowerCase -> DataType.UnresolvedRelationType(d.alias.fullName)
              applied
            }
          val newBody = visit(w.queryBody, cteScope).asInstanceOf[Relation]
          if (newBody eq w.queryBody) && newDefs.lazyZip(w.queryDefs).forall(_ eq _) then
            w
          else
            val applied = w.copy(queryDefs = newDefs, queryBody = newBody)
            applied.copyMetadataFrom(w)
            applied
        case other =>
          other.mapChildrenOutermost(visit(_, scope))
    body.mapOutermostPlans(visit(_, Map.empty))

  end applyFragments

  /**
    * A single bottom-up pass that resolves structural references and types each relation node's own
    * expressions. Children are processed before their parents (including plans nested inside
    * expressions), so a node's input relation type is fully typed by the time it is read
    */
  private def prepareRelation(r: Relation)(using ctx: Context): Relation = prepare(r, Map.empty)
    .asInstanceOf[Relation]

  private def localRelation(ref: TableRef, scope: Map[String, RelationType]): Option[RelationType] =
    scope.get(ref.name.fullName).orElse(scope.get(ref.name.fullName.toLowerCase))

  /**
    * Recursive worker for prepareRelation. The scope argument carries locally-defined relation
    * names (CTE aliases from `with ... as`, flow stage names) that are visible only within the
    * enclosing query, so references to them are typed in place without symbol registration
    */
  private def prepare(plan: LogicalPlan, scope: Map[String, RelationType])(using
      ctx: Context
  ): LogicalPlan =
    plan match
      case w: WithQuery =>
        // Each CTE definition sees the aliases defined before it; the query body sees them all
        var cteScope = scope
        var changed  = false
        val newDefs  = w
          .queryDefs
          .map { d =>
            val resolved = resolveRelation(d, cteScope).asInstanceOf[AliasedRelation]
            if !(resolved eq d) then
              changed = true
            // Engines ignore the case of CTE names
            cteScope += resolved.alias.fullName             -> resolved.relationType
            cteScope += resolved.alias.fullName.toLowerCase -> resolved.relationType
            resolved
          }
        val newBody      = prepare(w.queryBody, cteScope).asInstanceOf[Relation]
        val resolvedWith =
          if changed || !(newBody eq w.queryBody) then
            val neww = w.copy(queryDefs = newDefs, queryBody = newBody)
            neww.copyMetadataFrom(w)
            neww
          else
            w
        typeRelationNode(resolvedWith)
        resolvedWith
      case ref: TableRef if localRelation(ref, scope).isDefined =>
        // A reference to a locally-defined relation (CTE alias or flow stage). The node stays a
        // TableRef so that generated SQL keeps referencing the alias; only its type is assigned
        localRelation(ref, scope).foreach { t =>
          ref.tpe =
            if t.isResolved then
              t
            else
              DataType.UnresolvedRelationType(ref.name.fullName, isLocal = true)
        }
        typeRelationNode(ref)
        ref
      case r: RunFlow =>
        // Validate that the flow reference resolves to a flow definition
        ctx.findTermSymbolByName(r.flowName.fullName).map(_.tree) match
          case Some(f: FlowDef) =>
            // Validate the run-time arguments against the declared flow parameters, so that
            // unknown/missing/mistyped arguments are reported at compile time
            FlowParams.bind(f, r.args)
          case _ =>
            throw StatusCode
              .FLOW_NOT_FOUND
              .newException(s"Flow '${r.flowName.fullName}' is not found", r.sourceLocation)
        typeRelationNode(r)
        r
      case m: FlowMerge =>
        // Fan-in of multiple flow stages. The merged relation takes the type of the first source
        // that resolves in the stage scope (merge has union semantics over same-schema stages)
        m.sources
          .iterator
          .map(s => scope.get(s.fullName))
          .collectFirst { case Some(t) =>
            m.tpe = t
          }
        typeRelationNode(m)
        m
      case a: FlowActivity =>
        val typedChild = prepare(a.child, scope).asInstanceOf[Relation]
        val result     = a.copy(child = typedChild)
        result.tpe = typedChild.relationType
        typeRelationNode(result)
        result
      case f: ForEachFanOut =>
        val typedChild = prepare(f.child, scope).asInstanceOf[Relation]
        val typedAct   = prepare(f.activity, scope).asInstanceOf[FlowActivity]
        val result     = f.copy(child = typedChild, activity = typedAct)
        result.tpe = typedChild.relationType
        typeRelationNode(result)
        result
      case s: FlowShell =>
        val result = s.copy(child = prepare(s.child, scope).asInstanceOf[Relation])
        typeRelationNode(result)
        result
      case other =>
        val withChildren = other.mapChildrenOutermost(c => prepare(c, scope))
        val resolved     = structuralResolutionRule.applyOrElse(withChildren, identity[LogicalPlan])
        resolved match
          case agg: AggSelect if AggregationResolver.hasNamedGroupingKeys(agg) =>
            // The operators above look the keys up by name, not by _1
            val keyed = AggregationResolver.resolveGroupingKeyIndexes(agg)
            // A key with a query in it is written twice, once more for each query around it
            if QueryLimits.growthByDefinitions.isTooLarge(agg, keyed) then
              throw FunctionInliner.tooLarge("The key of a group by", agg, "the queries in it are")
            typeRelationNode(keyed)
            keyed
          case rel: Relation =>
            typeRelationNode(rel)
            rel
          case o =>
            o

  /** Resolve an expression over the rows of `input` as the condition of a `where` */
  private def resolveCondition(e: Expression, input: Relation, scope: Map[String, RelationType])(
      using ctx: Context
  ): Expression =
    resolveRelation(Filter(input, e, e.span), scope) match
      case f: Filter =>
        f.filterExpr
      case _ =>
        e

  /**
    * Resolve the conditions of route cases and the expressions of merge clauses, which are neither
    * expressions nor plans of their own, so [[resolveRelation]] doesn't reach them
    */
  private def resolveClauses(body: Relation, scope: Map[String, RelationType])(using
      ctx: Context
  ): Relation =
    var hasClauses = false
    body.traverse {
      case r: FlowRoute =>
        hasClauses ||= r.cases.exists(_.condition.isDefined)
      case a: AppendTo =>
        hasClauses ||= a.isMerge
    }
    if !hasClauses then
      body
    else
      body
        .transformUp {
          case r: FlowRoute =>
            val input      = UnquotedIdentifier("__route_input", r.span)
            val routeScope = scope + (input.fullName -> r.child.relationType)
            val routed     = r.copy(cases =
              r.cases
                .map(c =>
                  c.copy(condition =
                    c.condition.map(resolveCondition(_, TableRef(input, r.span), routeScope))
                  )
                )
            )
            routed.copyMetadataFrom(r)
            routed.tpe = r.tpe
            routed
          case a: AppendTo if a.isMerge =>
            resolveMergeClauses(a, scope)
        }
        .asInstanceOf[Relation]

  end resolveClauses

  /**
    * In the clauses of a merge, the incoming rows have the name `new`, and those of the table its
    * name
    */
  private def resolveMergeClauses(a: AppendTo, scope: Map[String, RelationType])(using
      ctx: Context
  ): AppendTo =
    val table =
      a.target match
        // GenSQL reads `new` as the incoming row, also when the table has that name
        case q: QualifiedName if a.mergeAlias != MergePlan.SourceAlias =>
          RelationRefResolver
            .resolveStoredTable(TableRef(q, q.span))
            .collect { case t: TableScan =>
              a.mergeAlias -> t.relationType
            }
        case _ =>
          None
    val inputs = (List(MergePlan.SourceAlias -> a.child.relationType) ++ table).collect {
      case (name, columns) if columns.isResolved =>
        name -> DataType.AliasedType(Name.typeName(name), columns)
    }
    val rows = inputs
      .map[Relation]((name, _) => TableRef(UnquotedIdentifier(name, a.span), a.span))
      .reduceOption(Join(JoinType.CrossJoin, _, _, NoJoinCriteria, asof = false, a.span))
    def resolve(e: Expression): Expression = rows
      .map(resolveCondition(e, _, scope ++ inputs))
      .getOrElse(e)
    def resolveAll(sets: List[UpdateAssignment]) = sets.map(x => x.copy(expr = resolve(x.expr)))
    val merge                                    = a.copy(mergeClauses =
      a.mergeClauses
        .map { c =>
          val action =
            c.action match
              case MergeAction.Update(sets) =>
                MergeAction.Update(resolveAll(sets))
              case MergeAction.Insert(sets) =>
                MergeAction.Insert(resolveAll(sets))
              case MergeAction.Delete =>
                MergeAction.Delete
          c.copy(condition = c.condition.map(resolve), action = action)
        }
    )
    merge.copyMetadataFrom(a)
    merge

  end resolveMergeClauses

  /**
    * Resolve and type the body of each flow stage, making previously-defined stage names resolvable
    * from subsequent stages (e.g. `stage output = from entry | ...`)
    */
  private def resolveFlowDef(f: FlowDef)(using ctx: Context): FlowDef =
    FlowCheck.check(f)
    var stageScope = Map.empty[String, RelationType]
    var changed    = false

    def requireStage(ref: NameExpr, usage: String, stageName: TermName): Unit =
      if !stageScope.contains(ref.fullName) then
        throw StatusCode
          .STAGE_NOT_FOUND
          .newException(
            s"Stage '${ref.fullName}' referenced in the ${usage} of stage '${stageName
                .name}' is not defined before it in flow '${f.name.name}'",
            ref.sourceLocation
          )

    // All stage names of the flow, including fork-nested stages. Route targets may reference
    // stages defined later in the flow (forward references), unlike triggers and merge sources
    val allStageNames: Set[String] = f.allStages.map(_.name.name).toSet

    def requireRouteTarget(ref: NameExpr, stageName: TermName): Unit =
      if !allStageNames.contains(ref.fullName) then
        throw StatusCode
          .STAGE_NOT_FOUND
          .newException(
            s"Stage '${ref.fullName}' referenced as a route target of stage '${stageName
                .name}' is not defined in flow '${f.name.name}'",
            ref.sourceLocation
          )

    val newStages = f
      .stages
      .map { s =>
        // Triggers and merge sources reference stage states, so they must refer to stages
        // defined earlier in the flow
        s.trigger.foreach(t => t.stageRefs.foreach(ref => requireStage(ref, "trigger", s.name)))
        s.body
          .foreach {
            _.traverse {
              case m: FlowMerge =>
                m.sources.foreach(ref => requireStage(ref, "merge sources", s.name))
                m.joinCondition
                  .foreach { cond =>
                    throw StatusCode
                      .NOT_IMPLEMENTED
                      .newException(
                        s"merge doesn't support an on condition (stage '${s.name.name}'). merge " +
                          "returns the rows of all of its sources. To join stages, use: " +
                          "from a | join b on a.id = b.id",
                        cond.sourceLocation
                      )
                  }
              case r: FlowRoute =>
                r.cases.foreach(c => requireRouteTarget(c.target, s.name))
                r.elseTarget.foreach(t => requireRouteTarget(t, s.name))
            }
          }
        // Stage bodies go through the same full resolution path as top-level queries (function
        // inlining, aggregation shorthands like `agg _.count`), with prior stage names in scope
        val newBody = s.body.map(b => resolveClauses(resolveRelation(b, stageScope), stageScope))
        newBody.foreach(MissingColumnCheck.report(_, f.params.map(_.name.name).toSet))
        (s.body, newBody) match
          case (Some(_: FlowShell), Some(command: FlowShell)) =>
            ShellStage.check(s, command, f.params.map(_.name.name).toSet)
          case _ =>
        // The engine name in `stage x in <connector>` is a namespace reference
        s.engine.foreach(markNamespaceRef)
        val bodyChanged =
          (newBody, s.body) match
            case (Some(a), Some(b)) =>
              !(a eq b)
            case _ =>
              false
        val newStage =
          if !bodyChanged then
            s
          else
            changed = true
            val ns = s.copy(body = newBody)
            ns.copyMetadataFrom(s)
            ns
        stageScope += newStage.name.name -> newStage.relationType
        newStage
      }
    if changed then
      val nf = f.copy(stages = newStages)
      nf.copyMetadataFrom(f)
      nf
    else
      f

  end resolveFlowDef

  /**
    * Type the expressions of a relation over its input. After `group by k | agg ...`, an
    * aggregation in `order by` (`n.sum`, `n.abs.sum`) aggregates the grouped rows, as in `agg`,
    * unless it aggregates an output column of `agg`
    */
  private def typeChildExpressions(rel: Relation)(using ctx: Context): Unit =
    (rel, rel.children.headOption) match
      case (s: Sort, Some(agg: Agg)) if agg.inputRelationType.isInstanceOf[AggregationType] =>
        val items = s.orderBy
        // Grouping keys are columns of both the output and the rows
        val outputs = agg.aggExprs.map(_.nameExpr.leafName.toLowerCase).toSet
        def aggregatesRows(e: Expression): Boolean =
          var aggregates  = false
          var namesOutput = false
          e.traverseExpressions {
            case x if AggregationFunctions.operandsOf(x).isDefined =>
              aggregates = true
            case i: Identifier if outputs.contains(i.leafName.toLowerCase) =>
              namesOutput = true
          }
          aggregates && !namesOutput
        items.foreach { item =>
          if aggregatesRows(item.sortKey) then
            typeExpression(item)(using ctx.withInputType(agg.inputRelationType))
          else
            typeExpression(item)
        }
      case (agg: Agg, _) =>
        val (keyCtx, aggCtx) =
          ctx.inputType match
            case a: DataType.AggregationType =>
              // The keys share their nodes with those of the group by, which read the rows
              (ctx.withInputType(a.valueType), ctx.withInputType(a.ofAggregates))
            case _ =>
              (ctx, ctx)
        agg
          .keys
          .foreach {
            case key @ SingleColumn(_, i: Identifier, _) if i.leafName.startsWith("_") =>
              // _1, not replaced by the key yet
              typeExpression(key)
            case key =>
              typeExpression(key)(using keyCtx)
          }
        agg.aggExprs.foreach(typeExpression(_)(using aggCtx))
      case _ =>
        rel.childExpressions.foreach(typeExpression)

  /**
    * Type the direct child expressions of a single relation node (the node's children are expected
    * to be typed already) and assign its own tpe
    */
  private def typeRelationNode(rel: Relation)(using ctx: Context): Unit =
    val exprCtx = ctx.withInputType(rel.inputRelationType)
    rel match
      case t: TestRelation =>
        // Test expressions are an assertion DSL over the tested query's result
        typeTestExpression(t.testExpr)(using exprCtx)
      case _ =>
        typeChildExpressions(rel)(using exprCtx)
    rel.tpe = rel.relationType
    // Type name expressions of aliases and local references as the relation type they denote
    rel match
      case a: AliasedRelation if a.relationType.isResolved =>
        a.alias.tpe = a.relationType
      case n: NamedRelation if n.relationType.isResolved =>
        n.name.tpe = n.relationType
      case t: TableRef if t.relationType.isResolved =>
        t.name.tpe = t.relationType
      case g: GroupBy if !g.isSql =>
        GroupedRows
          .keyItems(g, _.toString)
          .find(_.nameExpr.leafName == GroupedRows.ColumnName)
          .foreach { key =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                "A key of group by can't have the name _, which is the rows of each group: give it " +
                  "another name, as in `group by _ as items`",
                g.sourceLocation
              )
          }
      case s: TextSearch =>
        checkTextSearch(s)
      case n: Nearest =>
        checkNearest(n)
      case r: Reachable
          if r.src.dataType.isResolved && r.dst.dataType.isResolved &&
            r.src.dataType.typeDescription != r.dst.dataType.typeDescription =>
        throw StatusCode
          .TYPE_ERROR
          .newException(
            s"${Reachable.name} needs both columns of one type, not " +
              s"${r.src.dataType.typeDescription} and ${r.dst.dataType.typeDescription}: cast one",
            r.sourceLocation
          )
      case c: ConnectedComponents
          if c.src.dataType.isResolved && c.dst.dataType.isResolved &&
            c.src.dataType.typeDescription != c.dst.dataType.typeDescription =>
        // Both endpoints are nodes of one graph, and the output has one node column
        throw StatusCode
          .TYPE_ERROR
          .newException(
            s"${ConnectedComponents.name} needs both columns of one type, not " +
              s"${c.src.dataType.typeDescription} and ${c.dst.dataType.typeDescription}: cast one",
            c.sourceLocation
          )
      case tf: TableFunctionCall if !tf.relationType.isResolved =>
        // Table functions with a derivable schema, e.g. unnest(array(T)) yields one column
        // of the element type T
        BuiltinFunctions
          .rowTypeOf(tf.name.fullName, tf.args)
          .foreach { elem =>
            tf.tpe = SchemaType(
              parent = None,
              typeName = Name.typeName(tf.name.leafName),
              columnTypes = List(NamedType(Name.termName(tf.name.leafName), elem))
            )
          }
      case _ =>
        ()
    end match

  end typeRelationNode

  /** Resolves the queries in the rows of the table val that `ref` reads */
  private def resolveRowsOfVal(ref: TableRef, rows: Values)(using ctx: Context): Relation =
    RelationRefResolver.lookupRelation(ref.name, ref.span, ctx) match
      case Some(sym) =>
        // The vals being read own the contexts around this one
        if ctx.outersIterator.exists(_.owner eq sym) then
          throw StatusCode
            .CYCLIC_SYMBOL_REFERENCE
            .newException(s"val ${sym.name.name} reads itself in its rows", ref.sourceLocation)
        // Not the context of a model that reads the val: its parameters aren't those of the rows
        val outside = ctx
          .outersIterator
          .find(_.owner.isValDef)
          .getOrElse(ctx.outersIterator.toList.last)
        val rowsCtx = ctx
          .newContext(sym)
          .copy(outer = outside, scope = outside.scope.newChildScope, importDefs = ctx.importDefs)
        val resolved = prepareRelation(rows)(using rowsCtx)
        if QueryLimits.growthByDefinitions.isTooLarge(rows, resolved) then
          throw FunctionInliner.tooLarge(s"val ${sym.name.name}", ref)
        resolved
      case None =>
        rows

  /**
    * A single bottom-up rewrite that resolves table/model/file references into concrete scan nodes,
    * inlines partial query applications (with cycle detection), and resolves underscore (_)
    * references from the input relation of the enclosing operator
    */
  private def structuralResolutionRule(using
      ctx: Context
  ): PartialFunction[LogicalPlan, LogicalPlan] =
    case ref: TableRef if !ref.relationType.isResolved && !ref.isLocal =>
      RelationRefResolver.resolveTableRef(ref) match
        case rows: Values =>
          resolveRowsOfVal(ref, rows)
        case other =>
          other
    case s: Show if s.inExpr.nonEmpty =>
      RelationRefResolver.resolveConnectorShow(s).getOrElse(s)
    case ref: TableFunctionCall if !ref.relationType.isResolved =>
      RelationRefResolver.resolveTableFunctionCall(ref)
    case m: ModelScan if !m.resolved =>
      RelationRefResolver.resolveModelScan(m)
    case f: FileRef if f.filePath.endsWith(".wv") || f.filePath.endsWith(".sql") =>
      resolveQueryFileRef(f)
    case f: FileRef if !AccessCheck.mayReadPath(f.filePath) =>
      // Refused by the access check later. Opening it would tell whether it exists
      f
    case f: FileRef =>
      RemoteAccess.checkReference(f.filePath)
      // Data files (json/jsonl/csv/tsv/parquet, optionally compressed); other paths stay as-is
      RelationRefResolver.resolveDataFileRef(f).getOrElse(f)
    case c: CastAs =>
      val mappings = TypeClasses.mappingsNamed(c.target)
      if mappings.isEmpty then
        throw StatusCode
          .TYPE_CLASS_MAPPING_NOT_FOUND
          .newException(
            s"No mapping named ${c.target.fullName}: define one with " +
              s"extend ${c.target.fullName} as <type class>[A] = { ... }",
            c.sourceLocation
          )
      mappings.foreach(checkMapping(_, c.child, "cast as"))
      c
    case p: PartialQueryApply if p.args.forall(isOptionArg(p, _)) && isTypeClassOperator(p) =>
      val name = p.partialQueryRef.leafName
      val tc   = TypeClasses.ofOperator(name).get
      val m    = TypeClasses
        .mappingOf(p.child, tc)
        .getOrElse {
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"${name} takes ${tc.members.length} columns, " +
                s"${name}(${tc.members.mkString(", ")}), or rows with an ${tc.name} mapping: " +
                s"extend X as ${tc.name}[A] = { ${tc
                    .members
                    .map(m => s"def ${m} = ...")
                    .mkString("; ")} }, " + s"where X is the table, or cast as X before ${name}",
              p.sourceLocation
            )
        }
      checkMapping(m, p.child, name)
      val args = tc
        .members
        .map(member => m.definition.defs.find(_.name.name == member).flatMap(_.expr).get)
      prepareRelation(FunctionInliner.resolvePartialQuery(p.copy(args = args ++ p.args)))
    case p: PartialQueryApply =>
      // The inlined body is spliced above the already-resolved child and is not revisited by
      // the enclosing bottom-up traversal, so resolve and type the body recursively
      val inlined = prepareRelation(FunctionInliner.resolvePartialQuery(p))
      MissingColumnCheck.recordFragment(p, inlined)
      inlined
    case u: UnaryRelation if hasUnresolvedUnderscore(u) =>
      val contextType = u.inputRelation.relationType
      u.transformChildExpressions { case expr: Expression =>
        expr.transformExpression {
          case item @ SingleColumn(_, ref: ContextInputRef, _) if !ref.dataType.isResolved =>
            // The rows of a group, a column of the grouping, rather than the receiver of `_.count`
            val rows = contextType.find(_.name == GroupedRows.ColumnName).map(_.dataType)
            item.copy(expr = ContextInputRef(rows.getOrElse(contextType), ref.span))
          case ref: ContextInputRef if !ref.dataType.isResolved =>
            ContextInputRef(givenDataType = contextType, ref.span)
        }
      }

  end structuralResolutionRule

  private def checkTextSearch(s: TextSearch)(using ctx: Context): Unit =
    def isText(e: Expression): Boolean =
      e.dataType match
        case DataType.StringType | DataType.NullType | DataType.AnyType =>
          true
        case _: DataType.VarcharType | _: DataType.CharType =>
          true
        case t =>
          !t.isResolved
    if !isText(s.query) then
      throw StatusCode
        .TYPE_ERROR
        .newException(
          s"The query of ${TextSearch.name} must be a string, not " +
            s.query.dataType.typeDescription,
          s.sourceLocation
        )
    s.columns
      .zip(s.fieldNames)
      .find((c, _) => !isText(c))
      .foreach { (c, name) =>
        throw StatusCode
          .TYPE_ERROR
          .newException(
            s"${TextSearch.name} reads text, but ${name} is ${c.dataType.typeDescription}: " +
              s"cast it with ${name}::string",
            s.sourceLocation
          )
      }
    if s.child.relationType.fields.exists(_.name.name.equalsIgnoreCase(TextSearch.scoreColumn)) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${TextSearch.name} adds a column ${TextSearch.scoreColumn}, which its input has " +
            s"already: rename that one first, such as rename ${TextSearch
                .scoreColumn} as old_score",
          s.sourceLocation
        )

  end checkTextSearch

  private def checkNearest(n: Nearest)(using ctx: Context): Unit =
    def isOpen(t: DataType): Boolean =
      !t.isResolved || t == DataType.AnyType || t == DataType.NullType
    def check(dataType: DataType, what: String): Unit =
      dataType match
        case DataType.AnyArrayType(t) if t.isNumeric || isOpen(t) =>
          ()
        case t if isOpen(t) =>
          ()
        case t =>
          throw StatusCode
            .TYPE_ERROR
            .newException(
              s"${what} of ${Nearest.name} must be an array of numbers, not ${t.typeDescription}",
              n.sourceLocation
            )
    check(n.column.dataType, "The column")
    n.vectorQuery.map(_.relationType.fields) match
      case Some(Seq(vector)) =>
        check(vector.dataType, "The query vector")
      case Some(_) =>
        ()
      case None =>
        check(n.query.dataType, "The query vector")
    if n.child.relationType.fields.exists(_.name.name.equalsIgnoreCase(Nearest.distanceColumn)) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${Nearest.name} adds a column ${Nearest.distanceColumn}, which its input has " +
            s"already: rename that one first, such as rename ${Nearest
                .distanceColumn} as old_distance",
          n.sourceLocation
        )

  end checkNearest

  /** An argument other than the columns, such as `max_depth = n` of `reachable` */
  private def isOptionArg(p: PartialQueryApply, e: Expression): Boolean =
    e match
      case a: FunctionArg =>
        a.name
          .orElse(a.paramName)
          .exists(n => TypeClasses.optionsOf(p.partialQueryRef.leafName).contains(n.name))
      case _ =>
        false

  /** A call of a built-in operator that can take its columns from a type-class mapping */
  private def isTypeClassOperator(p: PartialQueryApply)(using ctx: Context): Boolean =
    val name = p.partialQueryRef.leafName
    TypeClasses.ofOperator(name).isDefined && !FunctionInliner.isDefinedInScope(name)

  private def checkMapping(m: TypeClassMapping, input: Relation, at: String)(using
      ctx: Context
  ): Unit =
    val inputType = input.relationType
    TypeClasses.check(m, inputType, at) { e =>
      typeExpression(e)(using ctx.withInputType(inputType))
    }

  /**
    * Remove `cast as X` nodes once the operators that take their columns from X are inlined: the
    * cast changes no rows, so SQL generation and the engine never see it
    */
  private def removeCasts(plan: LogicalPlan): LogicalPlan =
    var hasCast = false
    plan.traverse { case _: CastAs =>
      hasCast = true
    }
    if hasCast then
      plan.transformUp { case c: CastAs =>
        c.child
      }
    else
      plan

  // Namespace references (schema/connector names in `use`) carry no value type; NullType marks
  // them resolved for typing-coverage purposes
  private def markNamespaceRef(name: Expression): Unit =
    name.tpe = DataType.NullType
    name.children.foreach(markNamespaceRef)

  /**
    * Warn when a destructive-DDL target (`drop table`, `reshape`, `truncate`) is governed by an
    * imported static catalog but appears in neither its declarations nor a live catalog (#1999). A
    * warning rather than an error: the imported snapshot may be stale. Locations without any
    * `table ... in <catalog>.<schema>` declaration stay silent — with no snapshot there is nothing
    * to check against — as do SQL sources, which manage tables outside wvlet declarations
    */
  private def warnUnknownStaticCatalogTarget(statement: String, table: NameExpr)(using
      ctx: Context
  ): Unit =
    if !ctx.compilationUnit.sourceFile.isSQL then
      val target    = TableName.parse(table.fullName)
      val qualifier = List(target.catalog, target.schema).flatten
      // The static catalog governs this target only when a declared binding matches the
      // reference the same way reads would resolve through it
      val governed = ctx
        .global
        .declaredTableBindings
        .exists(b => TableBindings.qualifierMatches(qualifier, b))
      if governed && TableBindings.declarationFor(table.fullName).isEmpty &&
        !ctx.catalog.tableExists(target.schema.getOrElse(ctx.defaultSchema), target.name) &&
        !createdEarlierInThisUnit(target, table.span)
      then
        ctx.addTyperError(UnknownStaticCatalogTarget(statement, table.fullName, table.span))

  /**
    * Returns true if the compiling unit itself creates the table (`save to`, `create table`,
    * `create table ... as`, or `rename table ... to`) before the statement at `before`. Such a
    * table is absent from both the imported snapshot and the live catalog at compile time, yet
    * exists once the script runs its earlier statements
    */
  private def createdEarlierInThisUnit(target: TableName, before: Span)(using
      ctx: Context
  ): Boolean =
    def resolve(t: TableName): (String, String, String) =
      (t.catalog.getOrElse(ctx.catalog.catalogName), t.schema.getOrElse(ctx.defaultSchema), t.name)
    val (catalog, schema, name)          = resolve(target)
    def sameTable(t: TableName): Boolean =
      val (c, s, n) = resolve(t)
      n.equalsIgnoreCase(name) && s.equalsIgnoreCase(schema) && c.equalsIgnoreCase(catalog)
    def created(fullName: String): Boolean = sameTable(TableName.parse(fullName))
    // A bare rename target stays in the source table's catalog and schema
    def renamedTo(source: NameExpr, newName: NameExpr): Boolean =
      val src = TableName.parse(source.fullName)
      val dst = TableName.parse(newName.fullName)
      sameTable(
        if dst.schema.isEmpty then
          TableName(src.catalog, src.schema, dst.name)
        else
          dst
      )
    var found = false
    ctx
      .compilationUnit
      .unresolvedPlan
      .traverseOnce {
        // Prune subtrees once found, and those not earlier than the checked statement
        case p: LogicalPlan if found || p.span.start >= before.start =>
        case s: SaveTo if s.isForTable && created(s.targetName)      =>
          found = true
        case c: CreateTableAs if c.isForTable && created(c.targetName) =>
          found = true
        case c: CreateTable if created(c.table.fullName) =>
          found = true
        case a: AlterTable
            if a
              .operations
              .exists {
                case r: RenameTableOp =>
                  renamedTo(a.table, r.newName)
                case _ =>
                  false
              } =>
          found = true
      }
    found

  end createdEarlierInThisUnit

  /**
    * Returns true if the relation tree may contain function applications, method or native function
    * references, aggregation shorthands, or grouping-key indexes that require the inlining
    * fixpoint. This scan keeps simple queries to a single typing pass
    */
  private def needsFunctionResolution(r: Relation): Boolean =
    var needs                                        = false
    val findCalls: PartialFunction[Expression, Unit] =
      case _: FunctionApply =>
        needs = true
      case _: DotRef =>
        needs = true
      case id: Identifier if id.unresolved && id.nonEmpty && !hasResolvedType(id) =>
        needs = true
    // Unlike traverseExpressions, this visits every operator of a query inside an expression
    r.traverse {
      case p if !needs =>
        p match
          case a: AggSelect if a.selectItems.exists(AggregationResolver.isGroupingKeyIndex) =>
            needs = true
          case _ =>
            p.childExpressions.foreach(_.traverseExpressions(findCalls))
    }
    needs

  /** Whether a name in a subquery is a column of a query around it, or may be one */
  private enum OuterColumn:
    case Known,
      Possible

  /**
    * The identifiers in the subqueries of `r` that name, or with an unknown schema may name, a
    * column of a query around their own
    */
  private def outerColumnReferences(
      r: Relation
  ): java.util.IdentityHashMap[Identifier, OuterColumn] =
    val found = java.util.IdentityHashMap[Identifier, OuterColumn]()
    // `outer` holds the columns of the queries around `p`, None when they aren't all known
    def visit(p: LogicalPlan, isNested: Boolean, outer: Option[Set[String]]): Unit =
      val children =
        p match
          case w: WithQuery =>
            w.queryDefs :+ w.queryBody
          case _ =>
            p.children
      children.foreach(visit(_, isNested, outer))
      p.childExpressions
        .foreach { e =>
          if isNested then
            e.traverseExpressions {
              case id: Identifier if outer.forall(_.contains(id.leafName.toLowerCase)) =>
                found.put(
                  id,
                  if outer.isDefined then
                    OuterColumn.Known
                  else
                    OuterColumn.Possible
                )
            }
          e.traversePlanOnce { case nested: LogicalPlan =>
            val input   = p.inputRelationType
            val columns =
              if input.isResolved then
                outer.map(_ ++ input.fields.map(_.name.name.toLowerCase))
              else
                None
            visit(nested, isNested = true, columns)
          }
        }
    end visit
    visit(r, isNested = false, Some(Set.empty))
    found

  end outerColumnReferences

  /**
    * Import a query from another .wv or .sql file by compiling the referenced unit with this phase
    * and replacing the reference with its resolved single query
    */
  private def resolveQueryFileRef(r: FileRef)(using ctx: Context): Relation =
    ctx.findCompilationUnit(r.filePath) match
      case None =>
        throw StatusCode.FILE_NOT_FOUND.newException(s"${r.path} is not found")
      case Some(unit) =>
        val outer   = ctx.global.readingQueryFiles
        val readers =
          if outer.headOption.exists(_ eq ctx.compilationUnit) then
            outer
          else
            ctx.compilationUnit :: outer
        if readers.exists(_ eq unit) then
          val cycle = unit :: readers.takeWhile(_ ne unit).reverse ::: List(unit)
          throw StatusCode
            .CYCLIC_SYMBOL_REFERENCE
            .newException(
              s"Query files read each other in a cycle: ${cycle
                  .map(_.sourceFile.fileName)
                  .mkString(" -> ")}",
              r.sourceLocation
            )
        // compile the query
        val compiledUnit =
          if unit.isFinished(Typer) then
            unit
          else
            ctx.global.readingQueryFiles = unit :: readers
            try run(unit, ctx.withCompilationUnit(unit))
            finally ctx.global.readingQueryFiles = outer
        // Replace with the resolved plan
        compiledUnit.resolvedPlan match
          case PackageDef(_, List(rel: Relation), _, _) =>
            ctx.typerState.addImportedQuery(r.span)
            BracedRelation(rel, r.span)
          case other =>
            throw StatusCode
              .SYNTAX_ERROR
              .newException(s"${unit.sourceFile} is not a single query file")

  /**
    * Type a statement list (a package or a loop body) in order, threading the context so that
    * imports apply to the following statements
    */
  private def typeStatements(statements: List[LogicalPlan], startCtx: Context): List[LogicalPlan] =
    var currentCtx = startCtx
    statements.map { stmt =>
      val typedStmt = removeCasts(typePlan(stmt)(using currentCtx))
      // Update context for imports
      currentCtx = updateContextForStatement(typedStmt, currentCtx)
      RelationRefResolver.recordSavedTable(typedStmt)(using currentCtx)
      // Point the symbol to the typed tree so later references (e.g. ModelScan) see it
      typedStmt match
        case m: ModelDef =>
          m.symbol.tree = m
          // Complete the model symbol with the resolved relation type so a pending
          // completer does not re-type the original (untyped) tree on a later access
          m.symbol.symbolInfo = ModelSymbolInfo(
            currentCtx.owner,
            m.symbol,
            Name.termName(m.name.name),
            m.relationType,
            currentCtx.compilationUnit
          )
        case t: TypeDef =>
          t.symbol.tree = t
        case _ =>
      // Re-point relation alias symbols (select as ...) to the rewritten child relation so
      // later references expand to the resolved query
      typedStmt.traverse { case s: SelectAsAlias =>
        s.symbol.tree = s.child
      }
      typedStmt
    }

  end typeStatements

  /**
    * True for an array literal, or a val (chain) bound to one, which a for-loop expands at compile
    * time. A val bound to an engine-computed array (e.g. `val r = range(1, 4)`) is not constant
    */
  private def isConstantArray(e: Expression, depth: Int = 0)(using ctx: Context): Boolean =
    e match
      case _: ArrayConstructor =>
        true
      case i: Identifier if depth < 10 =>
        ctx.findTermSymbolByName(i.leafName).map(_.symbolInfo) match
          case Some(v: ValSymbolInfo) =>
            isConstantArray(v.expr, depth + 1)
          case _ =>
            // An unknown name is reported as an invalid iterable at run time
            true
      case _ =>
        false

  /**
    * The expression a val (chain) is bound to, or the given expression if it is not a val reference
    */
  private def valExpression(e: Expression, depth: Int = 0)(using ctx: Context): Expression =
    e match
      case i: Identifier if depth < 10 =>
        ctx.findTermSymbolByName(i.leafName).map(_.symbolInfo) match
          case Some(v: ValSymbolInfo) =>
            valExpression(v.expr, depth + 1)
          case _ =>
            e
      case _ =>
        e

  /**
    * Type a for-loop: the iterable is typed in the enclosing context, and the body once in a child
    * context where the loop variable is bound at the iterable's element type
    */
  private def typeForLoop(f: ForLoop)(using ctx: Context): ForLoop =
    val typedIterable =
      f.iterable match
        case s: SubQueryExpression =>
          val q = s.copy(query = resolveRelation(s.query))
          MissingColumnCheck.report(q.query)
          q.copyMetadataFrom(s)
          q
        case constant if isConstantArray(constant) =>
          // Array literals and vals holding them are expanded without an engine
          typeExpression(constant)
        case iterable =>
          // Iterate the expression a val is bound to, as its reference carries no type
          val other = valExpression(iterable)
          val typed = typeExpression(other)
          typed.dataType match
            case t if t.isResolved && DataType.AnyArrayType.unapply(t).isEmpty =>
              // Reported as an invalid iterable below
              typed
            case _ =>
              // An array computed by the engine (e.g. range(1, 10)) is iterated as the query
              // (from unnest(<expr>) as _for_<var>(<var>)), which also inlines the function for
              // the target engine
              val span   = other.span
              val unnest = AliasedRelation(
                TableFunctionCall(
                  UnquotedIdentifier("unnest", span),
                  List(FunctionArg(value = typed, span = span)),
                  span
                ),
                UnquotedIdentifier(s"_for_${f.variable.name}", span),
                Some(List(NamedType(f.variable, DataType.UnknownType))),
                span
              )
              SubQueryExpression(resolveRelation(unnest), span)
    val elemType =
      typedIterable match
        case s: SubQueryExpression =>
          // A single-column query yields its values, and a multi-column query yields its rows,
          // whose fields are accessed as p.<column>
          val fields  = s.query.relationType.fields
          val rowType =
            fields match
              case List(column) =>
                column.dataType
              case _ =>
                SchemaType(None, s.query.relationType.typeName, fields)
          // A query whose schema is only known at run time (e.g. raw SQL) still yields values;
          // bind them as `any` so the body can be typed
          val boundType =
            if fields.nonEmpty && rowType.isResolved then
              rowType
            else
              DataType.AnyType
          s.tpe = DataType.ArrayType(boundType)
          boundType
        case a: ArrayConstructor =>
          a.elementType
        case other =>
          other.dataType match
            case DataType.AnyArrayType(elemType) =>
              elemType
            case t if t.isResolved =>
              throw StatusCode
                .INVALID_LOOP_ITERABLE
                .newException(
                  s"for-loop iterable must be an array value or a (query), but found: ${t}",
                  f.sourceLocation
                )
            case _ =>
              // e.g. a reference to a val, resolved at run time
              DataType.UnknownType
    // Bind the loop variable for typing the body. The run-time value is bound per iteration
    f.symbol.symbolInfo = ValSymbolInfo(
      ctx.owner,
      f.symbol,
      f.variable,
      elemType,
      typedIterable,
      ctx.compilationUnit
    )
    val bodyCtx = ctx.newContext(f.symbol)
    // Add rather than enter: the loop variable shadows a same-named outer symbol
    bodyCtx.scope.add(f.variable, f.symbol)
    f.body.foldLeft(bodyCtx)(preScanStatement)
    val typedBody = typeStatements(f.body, bodyCtx)
    // The stop condition sees the loop variable and the tables the body writes
    val typedUntil = f
      .until
      .map { s =>
        val q = s.copy(query = resolveRelation(s.query)(using bodyCtx))
        MissingColumnCheck.report(q.query)(using bodyCtx)
        q.copyMetadataFrom(s)
        q
      }
    val typedLoop = f.copy(iterable = typedIterable, until = typedUntil, body = typedBody)
    // A case-class copy does not carry over the mutable symbol/comment fields
    typedLoop.copyMetadataFrom(f)
    f.symbol.tree = typedLoop
    typedLoop

  end typeForLoop

  /**
    * Update context based on a typed statement (e.g., adding imports)
    */
  private def updateContextForStatement(stmt: LogicalPlan, ctx: Context): Context =
    stmt match
      case i: Import =>
        ctx.withImport(i)
      case _ =>
        ctx

  /**
    * Type a type element (method or field definition)
    */
  private def typeTypeElem(elem: TypeElem)(using ctx: Context): TypeElem =
    elem match
      case f: FunctionDef =>
        // Add function args to input type
        val argTypes      = f.args.map(arg => NamedType(arg.name, arg.dataType))
        val inputWithArgs =
          ctx.inputType match
            case st: SchemaType =>
              st.copy(columnTypes = st.columnTypes ++ argTypes)
            case _ =>
              SchemaType(parent = None, typeName = Name.NoTypeName, columnTypes = argTypes)
        val funcCtx   = ctx.withInputType(inputWithArgs)
        val typedExpr = f.expr.map(e => typeExpression(e)(using funcCtx))
        val typedFunc = f.copy(expr = typedExpr)
        // Set FunctionType
        val retType = f.retType.getOrElse(typedExpr.map(_.dataType).getOrElse(DataType.UnknownType))
        val contextNames = f.defContexts.flatMap(_.name.map(n => Name.termName(n.leafName)))
        typedFunc.tpe = Type.FunctionType(f.name, argTypes, retType, contextNames)
        typedFunc
      case fd: FieldDef =>
        // Type field body if present
        val typedBody  = fd.body.map(e => typeExpression(e)(using ctx))
        val typedField = fd.copy(body = typedBody)
        // Set field type from symbol
        typedField.tpe = fd.symbol.dataType
        typedField

  /**
    * Type a relation with input type propagation. Uses in-place traversal for efficiency - only
    * updates mutable tpe fields without creating new tree instances.
    */
  private def typeRelation(r: Relation)(using ctx: Context): Unit =
    // First type children (bottom-up) - in place
    val inputs =
      r match
        case w: WithQuery =>
          w.queryDefs :+ w.queryBody
        case _ =>
          r.children
    inputs.foreach {
      case child: Relation =>
        typeRelation(child)
      case child: LogicalPlan =>
        typePlan(child)
    }

    // Get input type from children (now typed)
    val inputType = r.inputRelationType

    // Type direct child expressions with the input type context - in place
    val exprCtx = ctx.withInputType(inputType)
    r match
      case t: TestRelation =>
        // Test expressions are an assertion DSL over the tested query's result
        typeTestExpression(t.testExpr)(using exprCtx)
      case _ =>
        typeChildExpressions(r)(using exprCtx)

    // Set tpe from relationType
    r.tpe = r.relationType

  /**
    * Type a test expression. Tests inspect the result of the tested query through pseudo members of
    * the underscore (_.size, _.columns, _.rows, _.output, _.json) that are evaluated by the test
    * runner, so they are typed here rather than through the regular member lookup
    */
  private def typeTestExpression(e: Expression)(using ctx: Context): Unit =
    e.children.foreach(typeTestExpression)
    e match
      case d @ DotRef(q: Identifier, name, _, _) if q.fullName == "_" =>
        name.leafName match
          case "size" =>
            d.tpe = DataType.LongType
          case "columns" =>
            d.tpe = DataType.ArrayType(DataType.StringType)
          case "rows" =>
            d.tpe = DataType.ArrayType(DataType.ArrayType(DataType.AnyType))
          case "output" | "json" =>
            d.tpe = DataType.StringType
          case _ =>
            TyperRules.typeExpr(d)
      case i: Identifier if i.fullName == "_" && !hasResolvedType(i) =>
        // The underscore denotes the full result of the tested query
        ctx.inputType match
          case dt: DataType if dt.isResolved =>
            i.tpe = dt
          case _ =>
            ()
      case other =>
        TyperRules.typeExpr(other)

  /**
    * Type an expression using TyperRules. Uses in-place traversal for efficiency - only updates
    * mutable tpe fields without creating new tree instances.
    */
  private def typeExpression(expr: Expression)(using ctx: Context): Expression =
    // Type relations nested inside this expression (e.g. subquery expressions) so their
    // inner expressions resolve against their own input relations
    expr match
      case s: SubQueryExpression =>
        typeRelation(s.query)
      case i: InRelation =>
        typeRelation(i.in)
      case i: NotInRelation =>
        typeRelation(i.in)
      case i: TupleInRelation =>
        typeRelation(i.in)
      case i: TupleNotInRelation =>
        typeRelation(i.in)
      case _ =>
        ()

    expr match
      case f: FunctionApply if f.args.exists(_.value.isInstanceOf[LambdaExpr]) =>
        typeLambdaApply(f)
      case l: LambdaExpr =>
        // A lambda outside a call, e.g. inside the sql"..." template of an inlined stdlib method
        // such as xs.transform(f), keeps the parameter types it got at the call
        typeLambda(l, l.args.map(_.dataType))
      case _ if GroupedOperands.typeAggregation(expr, (e, c) => typeExpression(e)(using c)) =>
        ()
      case _: SubQueryExpression =>
        // typeRelation typed the query's expressions over its input: typing them again here
        // would repeat each nested level once more per level above it
        ()
      case i: InRelation =>
        typeExpression(i.a)
      case i: NotInRelation =>
        typeExpression(i.a)
      case i: TupleInRelation =>
        typeExpression(i.tuple)
      case i: TupleNotInRelation =>
        typeExpression(i.tuple)
      case _ =>
        // Bottom-up: type children first - in place
        expr.children.foreach(typeExpression)

    // Apply expression rules - modifies tpe field in place, returns same instance
    TyperRules.typeExpr(expr) match
      case f: FunctionApply =>
        f.tpe match
          case t: DataType =>
            f.tpe = FunctionInliner.lambdaResultType(t, f)
          case _ =>
        f
      case other =>
        other

  end typeExpression

  /** Higher-order functions whose lambda takes (accumulator, element) */
  private val reduceFunctions = Set("reduce", "list_reduce", "array_reduce")

  /**
    * Type a call with lambda arguments, e.g. xs.transform(x -> x * 2) or list_filter(xs, x -> ...).
    * The receiver and the other arguments are typed first, so that the lambda parameters can take
    * the element type of the list
    */
  private def typeLambdaApply(f: FunctionApply)(using ctx: Context): Unit =
    typeExpression(f.base)
    val (lambdaArgs, valueArgs) = f.args.partition(_.value.isInstanceOf[LambdaExpr])
    valueArgs.foreach(typeExpression)
    // The list, the function name, and a reduce's initial value, for the list-and-lambda shapes
    // only: xs.f(lambda), xs.reduce(init, lambda), f(xs, lambda), and DuckDB's
    // list_reduce(xs, lambda, init). Other shapes (e.g. Trino's reduce(xs, init, f, g)) leave the
    // parameter types unknown
    val shape: Option[(Expression, String, Option[Expression])] =
      (f.base, f.args.map(_.value)) match
        case (d: DotRef, List(_: LambdaExpr)) =>
          Some((d.qualifier, d.name.leafName, None))
        case (d: DotRef, List(init, _: LambdaExpr)) if reduceFunctions(d.name.leafName) =>
          Some((d.qualifier, d.name.leafName, Some(init)))
        case (id: Identifier, List(list, _: LambdaExpr)) =>
          Some((list, id.leafName, None))
        case (id: Identifier, List(list, _: LambdaExpr, init)) if reduceFunctions(id.leafName) =>
          Some((list, id.leafName, Some(init)))
        case _ =>
          None
    def elementTypeOf(list: Expression): DataType =
      list.dataType match
        case DataType.AnyArrayType(e) =>
          e
        case _ =>
          DataType.UnknownType
    val elemType = shape.map(_._1).map(elementTypeOf).getOrElse(DataType.UnknownType)
    // zip_with's lambda takes an element of each list: xs.zip_with(ys, f) and zip_with(xs, ys, f)
    val zipLists: Option[(Expression, Expression)] =
      (f.base, f.args.map(_.value)) match
        case (d: DotRef, List(other, _: LambdaExpr)) if d.name.leafName == "zip_with" =>
          Some((d.qualifier, other))
        case (id: Identifier, List(xs, ys, _: LambdaExpr)) if id.leafName == "zip_with" =>
          Some((xs, ys))
        case _ =>
          None
    val isReduce = shape.exists((_, name, _) => reduceFunctions.contains(name))
    // The accumulator of a reduce starts from the initial value, or from the first element
    val accType = shape.flatMap(_._3).map(_.dataType).getOrElse(elemType)
    lambdaArgs.foreach { arg =>
      val lambda     = arg.value.asInstanceOf[LambdaExpr]
      val paramTypes = lambda
        .args
        .indices
        .map { i =>
          if zipLists.isDefined then
            zipLists
              .map((xs, ys) =>
                if i == 0 then
                  xs
                else
                  ys
              )
              .map(elementTypeOf)
              .getOrElse(DataType.UnknownType)
          else if isReduce then
            if i == 0 then
              accType
            else
              elemType
          else if i == 0 then
            elemType
          else
            // e.g. the element index of DuckDB's list_transform(xs, (x, i) -> ...)
            DataType.UnknownType
        }
      typeLambda(lambda, paramTypes)
      TyperRules.typeExpr(arg)
    }

  end typeLambdaApply

  /**
    * Type a lambda body with its parameters bound in a child scope. Parameters are added, not
    * entered, so they shadow same-named outer symbols, and as values they also win over input
    * columns of the same name (identify_lambda_param in
    * formal/WvletFormal/NameLookup/Resolve.lean). Only the scope is new: the body keeps the
    * enclosing imports and input relation, so it can call imported functions and refer to columns
    */
  private def typeLambda(lambda: LambdaExpr, paramTypes: Seq[DataType])(using ctx: Context): Unit =
    val lambdaCtx = ctx.copy(scope = ctx.scope.newChildScope)
    lambda
      .args
      .zip(paramTypes)
      .foreach { (param, paramType) =>
        val sym = Symbol(ctx.global.newSymbolId, param.span)
        sym.symbolInfo = ValSymbolInfo(
          lambdaCtx.owner,
          sym,
          param.toTermName,
          paramType,
          param,
          ctx.compilationUnit
        )
        lambdaCtx.scope.add(param.toTermName, sym)
        param.symbol = sym
        if paramType.isResolved then
          param.tpe = paramType
      }
    typeExpression(lambda.body)(using lambdaCtx)
    lambda.tpe = FunctionType(
      Name.NoName,
      lambda.args.zip(paramTypes).map((p, t) => NamedType(p.toTermName, t)),
      lambda.body.dataType,
      Nil
    )

  /**
    * Type a single node (fallback for nodes not handled by specific typing methods)
    */
  private def typeNode(plan: LogicalPlan)(using ctx: Context): LogicalPlan =
    // Ensure type is set
    if plan.tpe == NoType then
      plan.tpe = inferType(plan)
    plan

  /**
    * Fallback type inference for nodes not covered by rules
    */
  private def inferType(plan: LogicalPlan)(using ctx: Context): Type =
    // For now, return NoType
    // This will be expanded as we implement specific typing logic
    NoType

end Typer
