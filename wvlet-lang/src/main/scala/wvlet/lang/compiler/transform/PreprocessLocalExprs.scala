package wvlet.lang.compiler.transform

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.ExpressionRewriteRule
import wvlet.lang.compiler.Phase
import wvlet.lang.compiler.RewriteRule
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.Query
import wvlet.uni.log.LogSupport
import wvlet.uni.log.Logger

/**
  * Preprocess compile-time expressions, such as backquote strings and native expressions
  */
object PreprocessLocalExpr extends Phase("preprocess-local-expr") with LogSupport:

  private def rewriteRules: List[ExpressionRewriteRule] = EvalBackquoteInterpolation :: Nil

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    val newPlan = unit
      .unresolvedPlan
      .transformUp { case q: Query =>
        RewriteRule.rewriteExpr(q, rewriteRules, context)
      }
    unit.unresolvedPlan = newPlan
    unit

  object EvalBackquoteInterpolation extends ExpressionRewriteRule:
    override def apply(context: Context) =
      case b: BackquoteInterpolatedIdentifier =>
        val evaluatedParts = b.parts.map(eval(_, context))
        if evaluatedParts.exists(_.isEmpty) then
          // There is a parts that can't be resolved yet
          b
        else
          val str = evaluatedParts.map(_.get).mkString
          BackQuotedIdentifier(str, DataType.UnknownType, b.span)

  def eval(e: Expression, ctx: Context): Option[String] =
    e match
      case i: Identifier =>
        if i.resolved then
          Some(i.unquotedValue)
        else
          None
      case s: StringPart =>
        Some(s.value)
      case s: Literal =>
        Some(s.unquotedValue)
      case other =>
        integerValue(other) match
          case Some(v) =>
            Some(v.toString)
          case None =>
            ctx.workEnv.errorLogger.warn(s"can't evaluate expression: ${other}")
            None

  // Integer arithmetic over literals, e.g. a loop variable's value minus one in s`t_${i - 1}`
  private def integerValue(e: Expression): Option[Long] =
    e match
      case n: LongLiteral =>
        Some(n.value)
      case p: ParenthesizedExpression =>
        integerValue(p.child)
      case t: TypedExpression =>
        integerValue(t.child)
      case u: ArithmeticUnaryExpr if u.sign == Sign.Negative =>
        integerValue(u.child).flatMap(v => exact(Math.negateExact(v)))
      case u: ArithmeticUnaryExpr if u.sign == Sign.Positive =>
        integerValue(u.child)
      case b: ArithmeticBinaryExpr =>
        for
          l <- integerValue(b.left)
          r <- integerValue(b.right)
          v <-
            b.exprType match
              case BinaryExprType.Add =>
                exact(Math.addExact(l, r))
              case BinaryExprType.Subtract =>
                exact(Math.subtractExact(l, r))
              case BinaryExprType.Multiply =>
                exact(Math.multiplyExact(l, r))
              case _ =>
                None
        yield v
      case _ =>
        None

  // An overflowing value is left unevaluated
  private def exact(v: => Long): Option[Long] =
    try
      Some(v)
    catch
      case _: ArithmeticException =>
        None

end PreprocessLocalExpr
