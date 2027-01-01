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

import wvlet.lang.compiler.DBType
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.MethodSymbolInfo
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.ValSymbolInfo
import wvlet.lang.compiler.analyzer.FunctionInliner
import wvlet.lang.model.plan.*
import wvlet.lang.model.expr.*
import wvlet.lang.model.Type
import wvlet.lang.model.Type.NoType
import wvlet.lang.model.Type.ErrorType
import wvlet.lang.model.Type.ImportType
import wvlet.lang.model.Type.PackageType
import wvlet.lang.model.Type.FunctionType
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.lang.model.DataType.*

/**
  * Composable typing rules using PartialFunction pattern. Each rule types a specific kind of
  * SyntaxTreeNode (LogicalPlan or Expression).
  *
  * Context carries TyperState with inputType and errors (following Scala 3 pattern).
  */
object TyperRules:

  // Tried in this order. Composing them with `orElse` would build the chain for each expression,
  // since a rule captures its context
  private val exprRules: IndexedSeq[Context => PartialFunction[Expression, Expression]] =
    IndexedSeq(
      literalRules(using _),
      identifierRules(using _),
      binaryOpRules(using _),
      castRules(using _),
      caseExprRules(using _),
      interpolatedStringRules(using _),
      parenRules(using _),
      arrayAccessRules(using _),
      dotRefRules(using _),
      functionApplyRules(using _),
      _ => materializeStructuralTypeRules
    )

  private val noRule: Expression => Expression = _ => null

  /** Types the expression, whose children are typed */
  def typeExpr(e: Expression)(using ctx: Context): Expression =
    var typed: Expression = null
    var i                 = 0
    while typed == null do
      typed = exprRules(i)(ctx).applyOrElse(e, noRule)
      i += 1
    materializeStructuralType(typed)

  /**
    * Record a structurally computed dataType in the tpe field so that tpe becomes the
    * authoritative, per-node type record (the first step of unifying the two fields, #71 / issue
    * #392). Applies to nodes with a structural dataType override (e.g. SingleColumn delegating to
    * its expression) that no dedicated typing rule covers yet
    */
  private def materializeStructuralType(e: Expression): Expression =
    if !e.isTyped then
      val dt = e.dataType
      if dt.isResolved then
        e.tpe = dt
    e

  /**
    * Catch-all rule so that the materialization above runs for expression classes that no dedicated
    * typing rule matches. A type that follows from the children is set again on every pass, since a
    * model's argument may have another type than the parameter it replaces
    */
  private def materializeStructuralTypeRules: PartialFunction[Expression, Expression] = {
    case e: Expression =>
      e.refreshStructuralType()
      e
  }

  /**
    * The declared type of the enclosing model's or flow's parameter of the name, unknown for `any`.
    * A flow has the parameters `run_time` and `run_date` without declaring them
    */
  private[compiler] def enclosingParameterType(name: Name)(using ctx: Context): Option[DataType] =
    ctx
      .outersIterator
      .map(_.owner.tree)
      .collectFirst {
        case m: ModelDef =>
          m.params.find(_.name == name).map(_.dataType)
        case f: FlowDef =>
          f.params.find(_.name == name).map(_.dataType).orElse(flowRunParameters.get(name.name))
      }
      .flatten
      .map {
        case DataType.AnyType =>
          // The argument decides the type
          DataType.UnknownType
        case t =>
          t
      }

  // As FlowExecutor.runTimeBindings binds them
  private val flowRunParameters: Map[String, DataType] = Map(
    "run_time" -> DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false),
    "run_date" -> DataType.StringType
  )

  /**
    * All typing rules for relations. Sets tpe field from relationType.
    */
  def relationRules(using ctx: Context): PartialFunction[Relation, Relation] = defaultRelationRules

  /**
    * Rules for typing literal expressions
    */
  def literalRules(using ctx: Context): PartialFunction[Expression, Expression] = {
    case lit: LongLiteral =>
      lit.tpe = lit.integerType
      lit

    case lit: DoubleLiteral =>
      lit.tpe = DoubleType
      lit

    case lit: StringLiteral =>
      lit.tpe = StringType
      lit

    case lit: TrueLiteral =>
      lit.tpe = BooleanType
      lit

    case lit: FalseLiteral =>
      lit.tpe = BooleanType
      lit

    case lit: NullLiteral =>
      lit.tpe = NullType
      lit
  }

  /**
    * Rules for typing identifiers
    */
  def identifierRules(using ctx: Context): PartialFunction[Expression, Expression] = {
    case w: Wildcard =>
      // A wildcard (*) selects the full input row, so it carries the input relation type
      if ctx.inputType.isResolved then
        w.tpe = ctx.inputType
      w

    case id: Identifier =>
      // Look up symbol from scope, imports, and global scope. The lookup runs on every typing
      // pass on purpose: a later pass may see a scope-local definition (e.g., a relation alias
      // entered during typing) that must shadow a previously attached global symbol
      def isFunctionDef(sym: Symbol): Boolean =
        !sym.isCompleting && sym.symbolInfo.isInstanceOf[MethodSymbolInfo]
      // Direct columns of the input relation, or virtual columns resolved through
      // RelationType.find (e.g. aggregated array columns of a GroupBy input)
      def inputColumn(isNamed: String => Boolean): Option[DataType] = ctx
        .inputType
        .find(n => isNamed(n.name))
        .map(_.dataType)
      def exactColumn: Option[DataType] = inputColumn(_ == id.unquotedValue)
      // GenSQL puts the arguments in place of the names in a model's body before the body is typed
      // again, so a name left there isn't one of them. A relation stays, as the name of its rows
      def isModelArgument(sym: Symbol): Boolean =
        !sym.isCompleting && (
          sym.symbolInfo match
            case v: ValSymbolInfo =>
              v.isModelArgument && !v.dataType.isInstanceOf[RelationType]
            case _ =>
              false
        )
      def modelParam: Option[DataType] = enclosingParameterType(id.toTermName)
      // Engines read the name of a column in any case
      def columnOrParam: Option[DataType] = exactColumn
        .orElse(modelParam)
        .orElse(inputColumn(_.equalsIgnoreCase(id.unquotedValue)))
      ctx.findSymbolByName(id.toTermName) match
        case Some(sym) =>
          val shadowingType =
            if isFunctionDef(sym) then
              columnOrParam
            else if isModelArgument(sym) then
              // GenSQL rejects a model's parameter named like a column of its input, so an argument
              // seen beside a column belongs to a model that reads this one, which mustn't type it
              exactColumn.orElse(modelParam)
            else if sym.tree.isInstanceOf[ValDef] then
              modelParam
            else
              None
          shadowingType match
            case Some(tpe) =>
              // A bare identifier denotes the column or the parameter, not a function of the same
              // name, such as an imported engine function named like a column (e.g. age)
              id.tpe = tpe
              id
            case None =>
              id.symbol = sym // Attach symbol for named reference
              // A reference to a function definition carries the full function signature
              // (not a DataType), so an enclosing FunctionApply can take its return type
              id.tpe =
                if sym.isCompleting then
                  // The symbol's own completion is running (e.g. a self-referencing
                  // definition), so its type is not known yet
                  DataType.UnknownType
                else
                  sym.symbolInfo match
                    case m: MethodSymbolInfo =>
                      m.ft
                    case info =>
                      info.dataType
              id

        case None =>
          columnOrParam match
            case Some(tpe) =>
              id.tpe = tpe
              id
            case None =>
              // Unresolved identifier
              id.tpe = ErrorType(s"Unresolved identifier: ${id.unquotedValue}")
              id
      end match
  }

  /**
    * Rules for typing unary and binary operators. The result types come from the pure functions
    * below, which the Lean model in formal/WvletFormal/Typer/Operators.lean mirrors
    */
  def binaryOpRules(using ctx: Context): PartialFunction[Expression, Expression] = {
    // A sign prefix (e.g. -5) keeps the numeric type of its operand
    case op: ArithmeticUnaryExpr =>
      op.tpe = unaryType(op.child.tpe)
      op
    case op: ArithmeticBinaryExpr =>
      op.tpe = arithmeticType(
        op.exprType,
        op.left.tpe,
        op.right.tpe,
        ctx.compilationUnit.isSQL,
        ctx.dbType.hasExactDivision ||
          // SqlGenerator writes this division of a flow as one of doubles
          ctx.dbType == DBType.Trino &&
          !ctx.compilationUnit.isSQL && isInteger(op.left.tpe) && isInteger(op.right.tpe)
      )
      op
    case op: Eq =>
      op.tpe = equalityType(op.left.tpe, op.right.tpe)
      op
    case op: NotEq =>
      op.tpe = equalityType(op.left.tpe, op.right.tpe)
      op
    case op: LessThan =>
      op.tpe = comparisonType("<", op.left.tpe, op.right.tpe)
      op
    case op: LessThanOrEq =>
      op.tpe = comparisonType("<=", op.left.tpe, op.right.tpe)
      op
    case op: GreaterThan =>
      op.tpe = comparisonType(">", op.left.tpe, op.right.tpe)
      op
    case op: GreaterThanOrEq =>
      op.tpe = comparisonType(">=", op.left.tpe, op.right.tpe)
      op
    case op: And =>
      op.tpe = logicalType("AND", op.left.tpe, op.right.tpe)
      op
    case op: Or =>
      op.tpe = logicalType("OR", op.left.tpe, op.right.tpe)
      op
  }

  private[compiler] def isInteger(tpe: Type): Boolean =
    tpe match
      case ByteType | ShortType | IntType | LongType =>
        true
      case _ =>
        false

  /**
    * The result type of a sign prefix (e.g. -5): the type of its operand
    */
  def unaryType(childTpe: Type): Type = childTpe

  /**
    * The result type of an arithmetic binary expression `leftTpe op rightTpe`. The stages run in a
    * fixed order so that no later rule can hide an earlier one: operand errors propagate, then an
    * operand that is not typed yet defers the result, and only then do the value rules apply. The
    * Lean model proves that the result does not depend on operand order, except for subtraction and
    * division, and that numeric arithmetic types as [[TypeInference.unify]], but for an exact `/`
    * ([[DBType.hasExactDivision]]), which is a floating-point number
    */
  def arithmeticType(
      op: BinaryExprType,
      leftTpe: Type,
      rightTpe: Type,
      sql: Boolean = false,
      exactDivision: Boolean = false
  ): Type =
    (op, leftTpe, rightTpe) match
      // Propagate operand errors
      case (_, e: ErrorType, _) =>
        e
      case (_, _, e: ErrorType) =>
        e
      // Operands not typed yet (untyped, unresolved, or a function reference, which is a def
      // symbol rather than a value type) - defer
      case _ if isDeferredOperand(leftTpe) || isDeferredOperand(rightTpe) =>
        NoType
      // SQL's + has no string concatenation, as in DuckDB
      case (BinaryExprType.Add, l, r) if sql && (l.isText || r.isText) =>
        ErrorType(
          s"Type error in ${op}: ${leftTpe} ${op} ${rightTpe}: cast the text, or concatenate with concat()"
        )
      // A date or a timestamp takes an interval or days, never a string to concatenate
      case (BinaryExprType.Add, l, r) if isInstant(l) && r.isText =>
        ErrorType(s"Type error in ${op}: ${leftTpe} ${op} ${rightTpe}")
      case (BinaryExprType.Add, l, r) if l.isText && isInstant(r) =>
        ErrorType(s"Type error in ${op}: ${leftTpe} ${op} ${rightTpe}")
      case (BinaryExprType.Divide, l, r)
          if exactDivision && isNumberOrNull(l) && isNumberOrNull(r) =>
        // FLOAT and REAL without a wider type stay as they are
        Seq(DoubleType, FloatType, RealType).find(t => l == t || r == t).getOrElse(DoubleType)
      case (_, l, r) =>
        temporalType(op, l, r).getOrElse(otherArithmeticType(op, l, r))

  private def otherArithmeticType(op: BinaryExprType, leftTpe: Type, rightTpe: Type): Type =
    (op, leftTpe, rightTpe) match
      // Numeric arithmetic promotes to the wider type; NULL takes the other operand's type
      case (_, l, r) if isNumericOrNull(l) && isNumericOrNull(r) =>
        TypeInference.unify(l, r)
      // Decimal arithmetic: the smallest decimal holding both operands
      case (_, l: DecimalType, r: DecimalType) =>
        decimalLub(l, r)
      // FLOAT with a decimal stays FLOAT (32-bit), as in DuckDB
      case (_, _: DecimalType, f @ (RealType | FloatType | DoubleType)) =>
        f
      case (_, f @ (RealType | FloatType | DoubleType), _: DecimalType) =>
        f
      case (_, d: DecimalType, r) if isNumericOrNull(r) =>
        d
      case (_, l, d: DecimalType) if isNumericOrNull(l) =>
        d
      // A flow's string concatenation for Add: a string operand absorbs the other side, which is
      // coerced to string (see RewriteExpr.RewriteStringConcat)
      case (BinaryExprType.Add, l, r) if l.isText || r.isText =>
        StringType
      // Type error between two resolved, incompatible operand types
      case _ =>
        ErrorType(s"Type error in ${op}: ${leftTpe} ${op} ${rightTpe}")

  private def isInstant(t: Type): Boolean =
    t match
      case DateType | TimestampType(TimestampField.TIMESTAMP, _, _) =>
        true
      case _ =>
        false

  /** A time of day without a time zone, of any precision */
  private def isTime(t: Type): Boolean =
    t match
      case TimestampType(TimestampField.TIME, false, _) =>
        true
      case _ =>
        false

  private def isTemporal(t: Type): Boolean = isInstant(t) || isTime(t) || t == DurationType

  private def isNumberOrNull(t: Type): Boolean = TypeInference.isNumeric(t) || t == NullType

  private val plainTimestamp: Type = TimestampType(TimestampField.TIMESTAMP, withTimeZone = false)

  /**
    * Date arithmetic: days added to a date, the days between two dates, the duration between two
    * points in time, durations added to them and to a time of day, the timestamp of a date and a
    * time, and durations scaled by a number. NULL takes the other operand's type
    */
  private def temporalType(op: BinaryExprType, l: Type, r: Type): Option[Type] =
    val add = op == BinaryExprType.Add
    val sub = op == BinaryExprType.Subtract
    if op == BinaryExprType.Multiply && (
        l == DurationType && TypeInference.isNumeric(r) ||
          TypeInference.isNumeric(l) && r == DurationType
      )
    then
      Some(DurationType)
    else if op == BinaryExprType.Divide && l == DurationType && TypeInference.isNumeric(r) then
      Some(DurationType)
    else if !add && !sub then
      None
    else if l == NullType && isTemporal(r) then
      Some(r)
    else if r == NullType && isTemporal(l) then
      Some(l)
    else if l == DateType && isInteger(r) || add && isInteger(l) && r == DateType then
      Some(DateType)
    else if sub && l == DateType && r == DateType then
      Some(LongType)
    else if sub && isInstant(l) && isInstant(r) then
      Some(DurationType)
    else if isInstant(l) && r == DurationType || add && l == DurationType && isInstant(r) then
      Seq(l, r)
        .collectFirst { case t: TimestampType =>
          t
        }
        .orElse(Some(plainTimestamp))
    else if l == DurationType && r == DurationType then
      Some(DurationType)
    else if isTime(l) && r == DurationType then
      Some(l)
    else if add && l == DurationType && isTime(r) then
      Some(r)
    else if add && (l == DateType && isTime(r) || isTime(l) && r == DateType) then
      Some(plainTimestamp)
    else
      None
    end if

  end temporalType

  private def isNumericOrNull(t: Type): Boolean = TypeInference.isPlainNumeric(t) || t == NullType

  /**
    * An operand whose type is not known yet, so the operator result has to wait for it
    */
  private def isDeferredOperand(t: Type): Boolean =
    t match
      case _: Type.FunctionType =>
        true
      case other =>
        // NoType, unresolved data types, and type variables
        !other.isResolved

  /**
    * The smallest decimal holding both operands: the larger scale and the larger number of integer
    * digits, capped at 38 digits (past the cap, integer digits are given up)
    */
  private def decimalLub(l: DecimalType, r: DecimalType): DecimalType =
    (l.precision, l.scale, r.precision, r.scale) match
      case (IntConstant(p1), IntConstant(s1), IntConstant(p2), IntConstant(s2)) =>
        TypeInference.decimalOf((p1 - s1).max(p2 - s2).max(0), s1.max(s2))
      case _ =>
        // Unreachable: a resolved decimal has constant precision and scale
        l

  /**
    * The result type of `=` and `!=`: equality is allowed for any types (including null checks)
    */
  def equalityType(leftTpe: Type, rightTpe: Type): Type = BooleanType

  /**
    * The result type of an ordering comparison (`<`, `<=`, `>`, `>=`, named by `opName`)
    */
  def comparisonType(opName: String, leftTpe: Type, rightTpe: Type): Type =
    (leftTpe, rightTpe) match
      // Propagate operand errors first: ErrorType is not resolved, so the deferral below would
      // otherwise turn an error operand into a boolean
      case (e: ErrorType, _) =>
        e
      case (_, e: ErrorType) =>
        e
      // Numeric comparisons
      case (l, r) if TypeInference.isNumeric(l) && TypeInference.isNumeric(r) =>
        BooleanType
      // String comparisons
      case (l, r) if l.isText && r.isText =>
        BooleanType
      // Dates and timestamps compare with each other, and like times with strings that hold them
      case (l, r) if isInstant(l) && isInstant(r) =>
        BooleanType
      case (l, r) if (isInstant(l) || isTime(l)) && r.isText =>
        BooleanType
      case (l, r) if l.isText && (isInstant(r) || isTime(r)) =>
        BooleanType
      // Same types (for custom types that support ordering)
      case (l, r) if l == r && l != BooleanType =>
        BooleanType
      // Operands not typed yet (untyped, unresolved such as unknown columns, unbound generic
      // type parameters, or pre-inlining aggregation shorthands, or a function reference): a
      // comparison is boolean whatever they turn out to be
      case _ if isDeferredOperand(leftTpe) || isDeferredOperand(rightTpe) =>
        BooleanType
      case _ =>
        ErrorType(s"Cannot compare ${leftTpe} ${opName} ${rightTpe}: incompatible types")

  /**
    * The result type of a logical operator (`AND` or `OR`, named by `opName`)
    */
  def logicalType(opName: String, leftTpe: Type, rightTpe: Type): Type =
    (leftTpe, rightTpe) match
      // Propagate operand errors first, so that an untyped operand cannot hide them
      case (e: ErrorType, _) =>
        e
      case (_, e: ErrorType) =>
        e
      case (BooleanType, BooleanType) =>
        BooleanType
      // Operands not typed yet (untyped, unresolved, or a function reference) - defer
      case _ if isDeferredOperand(leftTpe) || isDeferredOperand(rightTpe) =>
        NoType
      case _ =>
        ErrorType(
          s"Type error in ${opName}: expected boolean operands, got ${leftTpe} ${opName} ${rightTpe}"
        )

  /**
    * Rules for typing Cast expressions
    *
    * TODO: When castType is an UnresolvedType (e.g., user-defined type alias), we need to resolve
    * it via symbol table lookup. Currently assumes castType is already resolved (works for
    * primitives).
    */
  def castRules(using ctx: Context): PartialFunction[Expression, Expression] = { case cast: Cast =>
    cast.tpe = cast.castType
    cast
  }

  /**
    * Rules for typing Case/When and if expressions
    */
  def caseExprRules(using ctx: Context): PartialFunction[Expression, Expression] = {
    case caseExpr: CaseExpr =>
      // Find common type among all WHEN result clauses and ELSE clause
      val resultTypes = caseExpr.whenClauses.map(_.result.tpe) ++ caseExpr.elseClause.map(_.tpe)

      // Filter out NoType (untyped)
      val typedResults = resultTypes.filter(_ != NoType)

      if typedResults.isEmpty then
        // No typed results yet, keep as NoType
        caseExpr.tpe = NoType
      else
        // Find common type
        val commonType = findCommonType(typedResults)
        caseExpr.tpe = commonType

      caseExpr
    case ifExpr: IfExpr =>
      val branches = List(ifExpr.onTrue.tpe, ifExpr.onFalse.tpe).filter(_ != NoType)
      if branches.nonEmpty then
        ifExpr.tpe = findCommonType(branches)
      ifExpr
  }

  /**
    * Rule for typing string interpolations. An s"..." interpolation always yields a string, while
    * sql"..." fragments have no statically known type
    */
  def interpolatedStringRules(using ctx: Context): PartialFunction[Expression, Expression] = {
    case s: InterpolatedString if s.prefix.fullName == "s" =>
      s.tpe = StringType
      s
  }

  /**
    * Rule for propagating the child type through parenthesized expressions
    */
  def parenRules(using ctx: Context): PartialFunction[Expression, Expression] = {
    case p: ParenthesizedExpression =>
      if p.child.dataType.isResolved then
        p.tpe = p.child.dataType
      else if p.child.isTyped then
        p.tpe = p.child.tpe
      p
  }

  /**
    * Rule for element access: xs[i] has the element type of an array, and m[k] the value type of a
    * map, e.g. this[__wv_i] in the DuckDB variant of zip_with
    */
  def arrayAccessRules(using ctx: Context): PartialFunction[Expression, Expression] = {
    case a: ArrayAccess =>
      a.arrayExpr.dataType match
        case DataType.AnyArrayType(elemType) if elemType.isResolved =>
          a.tpe = elemType
        case DataType.MapType(_, valueType) if valueType.isResolved =>
          a.tpe = valueType
        case _ =>
          ()
      a
  }

  /**
    * The type of `x` in `x.name`. A relation of the input named `x` hides the models, table values,
    * and functions of that name, but not a column, a name that the query binds, or a `val` of a
    * plain value, which GenSQL puts in place of its name
    */
  private[compiler] def identifierQualifierType(id: Identifier)(using ctx: Context): Type =
    def isHidden(sym: Symbol): Boolean =
      sym.isCompleting || (
        sym.symbolInfo match
          case v: ValSymbolInfo =>
            sym.tree.isInstanceOf[ValDef] && v.dataType.isInstanceOf[RelationType]
          case _ =>
            true
      )
    val mayNameRelation =
      id.tpe match
        case _: (ErrorType | Type.FunctionType) =>
          true
        case _: RelationType | DataType.UnknownType =>
          id.symbol != Symbol.NoSymbol && isHidden(id.symbol)
        case _ =>
          // A column, whose identifier may still have the symbol of an earlier pass
          false
    Option
      .when(mayNameRelation)(id.unquotedValue)
      .flatMap(RelationType.findRelation(ctx.inputType, _))
      .getOrElse(id.tpe)

  /**
    * Rules for typing DotRef expressions: field access on a schema-typed qualifier, or a method
    * reference (e.g. {{{x.to_double}}}) typed by the method's declared return type. Typing a method
    * reference lets an enclosing call resolve its qualifier type without inlining the reference
    */
  def dotRefRules(using ctx: Context): PartialFunction[Expression, Expression] = {
    case dotRef: DotRef =>
      val qualifierType =
        (dotRef.qualifier, dotRef.qualifier.tpe) match
          case (row: ContextInputRef, _: ErrorType) =>
            // `_.x` is the column x of the input row
            List(row.dataType, ctx.inputType)
              .collectFirst {
                case r: RelationType
                    if DataType.NamedType.named(dotRef.name.leafName, r.fields).isDefined =>
                  r
              }
              .getOrElse(row.tpe)
          case (id: Identifier, _) =>
            identifierQualifierType(id)
          case (_, t) =>
            t
      val fieldName = dotRef.name.leafName

      // Typing is best-effort: an ambiguous method reference (e.g. same-named defs in multiple
      // types with a still-unresolved qualifier) is not a type, not a user error. The inlining
      // path reports real ambiguity with a proper source location
      def methodReturnType: Option[DataType] =
        try
          FunctionInliner.findFunctionDef(dotRef).map(_.ft.returnType).filter(_.isResolved)
        catch
          case _: WvletLangException =>
            None

      // `t.s` of `from x as t`, where x also has a column t
      def relationColumn: Option[DataType] =
        dotRef.qualifier match
          case id: Identifier =>
            RelationType
              .findRelation(ctx.inputType, id.unquotedValue)
              .flatMap(r => DataType.NamedType.named(fieldName, r.fields))
              .map(_.dataType)
          case _ =>
            None

      qualifierType match
        case schema: RelationType =>
          // Look up field in schema
          DataType.NamedType.named(fieldName, schema.fields) match
            case Some(field) =>
              dotRef.tpe = field.dataType
            case None =>
              dotRef.tpe = methodReturnType.getOrElse(
                ErrorType(s"Field ${fieldName} not found in schema")
              )

        case r: DataType.RecordType if r.fieldType(fieldName).isDefined =>
          dotRef.tpe = relationColumn.orElse(r.fieldType(fieldName)).get

        case NoType =>
          // Qualifier not typed yet; a method reference may still resolve from the legacy
          // dataType of the qualifier
          methodReturnType.foreach { t =>
            dotRef.tpe = t
          }

        case _: ErrorType =>
          // Propagate error from qualifier unless this is a method reference
          dotRef.tpe = methodReturnType.getOrElse(qualifierType)

        case _ =>
          // A non-schema qualifier supports method references (e.g. primitive methods)
          dotRef.tpe = methodReturnType
            .orElse(relationColumn)
            .getOrElse(ErrorType(s"Type ${qualifierType} does not support field access via '.'"))
      end match

      dotRef
  }

  /**
    * Rules for typing FunctionApply expressions
    */
  def functionApplyRules(using ctx: Context): PartialFunction[Expression, Expression] = {
    case funcApply: FunctionApply =>
      // A call whose base is a plain function name passed through to the database engine
      // (e.g. count(*), regexp_matches(...)) is typed from the builtin signature table. The
      // base name itself is typed as a function type of the builtin signature. Method-style
      // calls of builtins (e.g. x.lower()) have a DotRef base and are looked up by the member
      // name
      def builtinReturnType: Option[DataType] =
        funcApply.base match
          case id: Identifier =>
            BuiltinFunctions
              .returnTypeOf(id.fullName, funcApply.args)
              .map { ret =>
                id.tpe = FunctionType(id.toTermName, Nil, ret, Nil)
                ret
              }
          case d: DotRef =>
            BuiltinFunctions.returnTypeOf(d.name.leafName, funcApply.args)
          case _ =>
            None

      // A column or a parameter of the function's name doesn't hide it in a call
      funcApply.base match
        case id: Identifier if id.tpe.isInstanceOf[DataType] =>
          ctx
            .findSymbolByName(id.toTermName)
            .filterNot(_.isCompleting)
            .map(_.symbolInfo)
            .foreach {
              case m: MethodSymbolInfo =>
                id.tpe = m.ft
              case _ =>
            }
        case _ =>

      // The type of a function application is the function's return type
      funcApply.base.tpe match
        case ft: Type.FunctionType =>
          funcApply.tpe = ft.returnType
        case dt: DataType if dt.isResolved && funcApply.base.isInstanceOf[DotRef] =>
          // A method reference typed by dotRefRules carries its declared return type, which
          // is also the type of applying it
          funcApply.tpe = dt
        case NoType =>
          // Base not typed yet
          builtinReturnType.foreach { t =>
            funcApply.tpe = t
          }
        case et: ErrorType =>
          // Propagate error from base unless this is a known builtin function
          funcApply.tpe = builtinReturnType.getOrElse(et)
        case other =>
          // Not a function type
          funcApply.tpe = builtinReturnType.getOrElse(
            ErrorType(s"Cannot apply non-function type ${other}")
          )
      funcApply
  }

  /**
    * Find common type among a list of types. Delegates to TypeInference.
    */
  private def findCommonType(types: Seq[Type]): Type = TypeInference.findCommonType(types)

  // ============================================
  // Relation Typing Rules
  // ============================================

  /**
    * Default rule for all relations. Sets tpe from relationType. The existing relationType methods
    * in the Relation type hierarchy handle schema computation, so this rule just bridges to the tpe
    * field.
    */
  def defaultRelationRules(using ctx: Context): PartialFunction[Relation, Relation] = {
    case r: Relation =>
      r.tpe = r.relationType
      r
  }

  // ============================================
  // Statement Typing Rules
  // ============================================

  /**
    * Typing rules for statements. Sets tpe field on all statement types to ensure all nodes are
    * typed after the typing phase.
    *
    * Note: FunctionDef and FieldDef are TypeElem (extend Expression, not LogicalPlan) and are
    * handled directly in Typer.typeTypeElem.
    */
  def typeStatement(plan: LogicalPlan)(using ctx: Context): Unit =
    plan match
      case p: PackageDef =>
        p.tpe = PackageType(wvlet.lang.compiler.Name.termName(p.name.fullName))
      case t: TypeDef =>
        t.tpe = t.symbol.dataType
      case m: ModelDef =>
        m.tpe = m.child.tpe
      case i: Import =>
        i.tpe = ImportType(i)
      case v: ValDef =>
        v.tpe = v.dataType
      case t: TopLevelFunctionDef =>
        t.tpe = t.functionDef.tpe
      case _ =>
        () // Other statements don't need typing

end TyperRules
