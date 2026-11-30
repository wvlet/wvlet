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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.TestRelation

/**
  * Evaluate a `test` statement against the preceding query result. Pure expression evaluation over
  * the materialized [[QueryResult]] — no engine access — so it is shared by the JVM `QueryExecutor`
  * and the cross-platform `PlanExecutor` and behaves identically on JVM, Node.js, and Native.
  * (Extracted verbatim from `QueryExecutor.executeTest`.)
  */
object TestEvaluator:

  /** Whether a test reads the rows of the result, not only its size, columns, or display */
  def readsRows(test: TestRelation): Boolean =
    var found = false
    test
      .testExpr
      .traverseExpressions {
        case DotRef(i: Identifier, name, _, _)
            if i.fullName == "_" && (name.leafName == "rows" || name.leafName == "json") =>
          found = true
      }
    found

  /** Whether a test expects the query before it to fail */
  def readsError(test: TestRelation): Boolean =
    var found = false
    test
      .testExpr
      .traverseExpressions {
        case DotRef(i: Identifier, name, _, _) if i.fullName == "_" && name.leafName == "error" =>
          found = true
      }
    found

  // How much of a value a message shows: elements of a list, and characters of a text
  private val MaxShownElements = 40
  private val MaxShownChars    = 4000

  /**
    * @param displayRowLimit
    *   the rows that `_.output` displays, when `lastResult` has more
    */
  def evaluate(
      test: TestRelation,
      lastResult: QueryResult,
      workEnv: WorkEnv,
      displayRowLimit: Int = Int.MaxValue
  )(using context: Context): QueryResult =

    given unit: CompilationUnit = context.compilationUnit

    def isShortString(x: Any): Boolean =
      def fitToSingleLine(x: String): Boolean = x != null && x.length < 30 && !x.contains("\n")

      x match
        case s: String =>
          fitToSingleLine(s)
        case null =>
          true
        case x if fitToSingleLine(x.toString) =>
          true
        case _ =>
          false

    def pp(x: Any): String =
      x match
        case s: Seq[?] =>
          val more = s.size - MaxShownElements
          val tail =
            if more > 0 then
              f", ... (${more}%,d more)"
            else
              ""
          s"[${s.iterator.take(MaxShownElements).map(pp).mkString(", ")}${tail}]"
        case null =>
          "null"
        case _ =>
          val s = x.toString
          if s.length <= MaxShownChars then
            s
          else
            f"${s.take(MaxShownChars)}... (${s.length - MaxShownChars}%,d more characters)"

    def cmpMsg(op: String, l: Any, r: Any): String =
      (l, r) match
        case (l: Any, r: Any) if isShortString(l) && isShortString(r) =>
          s"${pp(l)} ${op} ${pp(r)}"
        case _ =>
          s"${pp(l)}\n${op}\n${pp(r)}"

    // Numeric values are compared by value, not by representation: the JDBC driver may
    // return java.math.BigDecimal for a decimal column while the expected literal
    // evaluates to a scala BigDecimal, Long, or Double (e.g. `1.2` vs DECIMAL '1.2')
    def valueEquals(l: Any, r: Any): Boolean =
      (l, r) match
        case (a: Seq[?], b: Seq[?]) =>
          a.size == b.size &&
          a.lazyZip(b)
            .forall { (x, y) =>
              valueEquals(x, y)
            }
        case (a: java.lang.Number, b: java.lang.Number) =>
          try
            BigDecimal(a.toString).compare(BigDecimal(b.toString)) == 0
          catch
            case _: NumberFormatException =>
              // NaN, Infinity, etc.
              a == b
        // Some column values arrive as strings (e.g. decimal columns through the JDBC codec),
        // so a string is compared numerically against an expected number when it parses
        case (a: String, b: java.lang.Number) =>
          try
            BigDecimal(a).compare(BigDecimal(b.toString)) == 0
          catch
            case _: NumberFormatException =>
              false
        case (a: java.lang.Number, b: String) =>
          valueEquals(b, a)
        // Booleans arrive as strings through the Trino REST protocol
        case (a: String, b: Boolean) =>
          a.toBooleanOption.contains(b)
        case (a: Boolean, b: String) =>
          valueEquals(b, a)
        case _ =>
          l == r

    // A test that can't be evaluated says nothing about the result, so it must fail
    def unsupported(msg: String): Nothing = throw StatusCode.TEST_FAILED.newException(msg)

    // Without a query result, an empty table would make tests such as `_.size should be 0` pass
    def table: TableRows =
      lastResult match
        case t: TableRows =>
          t
        case ErrorResult(e) =>
          unsupported(s"The query failed: ${TestedError.textOf(e)}")
        case _ =>
          unsupported("No query result to test")

    // The error must be stated: a negated test would pass on any other error
    def errorTest(e: Expression): QueryResult =
      val (exact, right) =
        e match
          case ShouldExpr(TestType.ShouldBe, ErrorRef(), s: StringLiteral, _) =>
            (true, s.unquotedValue.trim)
          case ShouldExpr(TestType.ShouldContain, ErrorRef(), s: StringLiteral, _) =>
            (false, s.unquotedValue.trim)
          case _ =>
            unsupported("Use _.error should contain 'text', or _.error should be 'text'")
      if right.isEmpty then
        unsupported("The expected error must have a text")
      lastResult match
        case ErrorResult(error) =>
          val text = TestedError.textOf(error)
          val same =
            if exact then
              text == right
            else
              text.contains(right)
          if same then
            TestSuccess(cmpMsg("was the error of", text, right), e.sourceLocation)
          else if exact then
            TestFailure(cmpMsg("was not equal to", text, right), e.sourceLocation)
          else
            TestFailure(cmpMsg("did not contain", text, right), e.sourceLocation)
        case _: TableRows =>
          TestFailure(
            s"The query succeeded, but its error was expected: ${right}",
            e.sourceLocation
          )
        case _ =>
          unsupported("No query to test")
    end errorTest

    def allRows: TableRows =
      if table.isTruncated then
        unsupported("The result has only a part of the rows, so they can't be tested")
      table

    def requireRows(left: Expression, what: String): Unit =
      left match
        case DotRef(i: Identifier, name, _, _) if i.fullName == "_" && name.leafName == "rows" =>
        case _                                                                                 =>
          unsupported(s"${what} compares only _.rows")

    // `difference` says how the rows differ, if they do
    def rowsResult(expectsSame: Boolean, difference: Option[String], e: Expression): QueryResult =
      difference match
        case Some(m) if expectsSame =>
          TestFailure(m, e.sourceLocation)
        case None if !expectsSame =>
          TestFailure("The rows are the same", e.sourceLocation)
        case Some(_) =>
          TestSuccess("The rows differ", e.sourceLocation)
        case None =>
          TestSuccess("The rows are the same", e.sourceLocation)

    def eval(e: Expression): QueryResult =
      e match
        case s @ ShouldExpr(
              TestType.ShouldBeExactly | TestType.ShouldNotBeExactly,
              left,
              right,
              _
            ) =>
          requireRows(left, "`exactly`")
          val expected = ExactValues.expectedRows(right)
          val actual   = ExactValues.rowsOf(allRows)
          val message  =
            right match
              case _: RowBag =>
                RowBags.difference(expected, actual)(_ == _)
              case _ =>
                Option.when(expected != actual)(
                  s"${pp(actual.toList)}\nwas not exactly\n${pp(expected.toList)}"
                )
          rowsResult(s.testType == TestType.ShouldBeExactly, message, s)
        case s @ ShouldExpr(TestType.ShouldBe | TestType.ShouldNotBe, left, bag: RowBag, _) =>
          requireRows(left, "`{...}`")
          val rows    = evalOp(left).asInstanceOf[List[Any]]
          val message = RowBags.difference(bag.rows.map(evalOp), rows)(valueEquals)
          rowsResult(s.testType == TestType.ShouldBe, message, s)
        case ShouldExpr(TestType.ShouldBe, left, right, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = trim(evalOp(right))
          if !valueEquals(leftValue, rightValue) then
            TestFailure(cmpMsg("was not equal to", leftValue, rightValue), e.sourceLocation)
          else
            TestSuccess(cmpMsg("was equal to", leftValue, rightValue), e.sourceLocation)
        case Eq(left, right, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = trim(evalOp(right))
          if !valueEquals(leftValue, rightValue) then
            TestFailure(cmpMsg("was not equal to", leftValue, rightValue), e.sourceLocation)
          else
            TestSuccess(cmpMsg("was equal to", leftValue, rightValue), e.sourceLocation)
        case ShouldExpr(TestType.ShouldNotBe, left, right, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = trim(evalOp(right))
          if valueEquals(leftValue, rightValue) then
            TestFailure(cmpMsg("was equal to", leftValue, rightValue), e.sourceLocation)
          else
            TestSuccess(cmpMsg("was not equal to", leftValue, rightValue), e.sourceLocation)
        case NotEq(left, right, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = trim(evalOp(right))
          if valueEquals(leftValue, rightValue) then
            TestFailure(cmpMsg("was equal to", leftValue, rightValue), e.sourceLocation)
          else
            TestSuccess(cmpMsg("was not equal to", leftValue, rightValue), e.sourceLocation)
        case IsNull(left, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = null
          if leftValue != rightValue then
            TestFailure(s"${pp(leftValue)} was not null", e.sourceLocation)
          else
            TestSuccess(s"${pp(leftValue)} was null", e.sourceLocation)
        case IsNotNull(left, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = null
          if leftValue == rightValue then
            TestFailure(s"${pp(leftValue)} was null", e.sourceLocation)
          else
            TestSuccess(s"${pp(leftValue)} was not null", e.sourceLocation)
        case ShouldExpr(TestType.ShouldContain, left, right, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = trim(evalOp(right))
          (leftValue, rightValue) match
            case (l: String, r: String) =>
              if l.contains(r) then
                TestSuccess(cmpMsg("contained", leftValue, rightValue), e.sourceLocation)
              else
                TestFailure(cmpMsg("did not contain", leftValue, rightValue), e.sourceLocation)
            case (l: List[?], r: Any) =>
              if l.exists(valueEquals(_, r)) then
                TestSuccess(cmpMsg("contained", leftValue, rightValue), e.sourceLocation)
              else
                TestFailure(cmpMsg("did not contain", leftValue, rightValue), e.sourceLocation)
            case _ =>
              TestFailure(
                s"`contain` operator is not supported for: ${pp(leftValue)} and ${pp(rightValue)}",
                e.sourceLocation
              )
        case ShouldExpr(TestType.ShouldNotContain, left, right, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = trim(evalOp(right))
          (leftValue, rightValue) match
            case (l: String, r: String) =>
              if l.contains(r) then
                TestFailure(cmpMsg("contained", leftValue, rightValue), e.sourceLocation)
              else
                TestSuccess(cmpMsg("did not contain", leftValue, rightValue), e.sourceLocation)
            case (l: List[?], r: Any) =>
              if l.exists(valueEquals(_, r)) then
                TestFailure(cmpMsg("contained", leftValue, rightValue), e.sourceLocation)
              else
                TestSuccess(cmpMsg("did not contain", leftValue, rightValue), e.sourceLocation)
            case _ =>
              TestFailure(
                s"`contain` operator is not supported for: ${pp(leftValue)} and ${pp(rightValue)}",
                e.sourceLocation
              )
        case LessThanOrEq(left, right, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = trim(evalOp(right))
          cmpAny(leftValue, rightValue)
            .map {
              case x if x <= 0 =>
                TestSuccess(
                  cmpMsg("was less than or equal to", leftValue, rightValue),
                  e.sourceLocation
                )
              case _ =>
                TestFailure(
                  cmpMsg("was not less than or equal to", leftValue, rightValue),
                  e.sourceLocation
                )
            }
            .getOrElse {
              TestFailure(s"Can't compare ${pp(leftValue)} and ${pp(rightValue)}", e.sourceLocation)
            }
        case LessThan(left, right, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = trim(evalOp(right))
          cmpAny(leftValue, rightValue)
            .map {
              case x if x < 0 =>
                TestSuccess(cmpMsg("was less than", leftValue, rightValue), e.sourceLocation)
              case _ =>
                TestFailure(cmpMsg("was not less than", leftValue, rightValue), e.sourceLocation)
            }
            .getOrElse {
              TestFailure(s"Can't compare ${pp(leftValue)} and ${pp(rightValue)}", e.sourceLocation)
            }
        case GreaterThanOrEq(left, right, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = trim(evalOp(right))
          cmpAny(leftValue, rightValue)
            .map {
              case x if x >= 0 =>
                TestSuccess(
                  cmpMsg("was greater than or equal to", leftValue, rightValue),
                  e.sourceLocation
                )
              case _ =>
                TestFailure(
                  cmpMsg("was not greater than or equal to", leftValue, rightValue),
                  e.sourceLocation
                )
            }
            .getOrElse {
              TestFailure(s"Can't compare ${pp(leftValue)} and ${pp(rightValue)}", e.sourceLocation)
            }
        case GreaterThan(left, right, _) =>
          val leftValue  = trim(evalOp(left))
          val rightValue = trim(evalOp(right))
          cmpAny(leftValue, rightValue)
            .map {
              case x if x > 0 =>
                TestSuccess(cmpMsg("was greater than", leftValue, rightValue), e.sourceLocation)
              case _ =>
                TestFailure(cmpMsg("was not greater than", leftValue, rightValue), e.sourceLocation)
            }
            .getOrElse {
              TestFailure(s"Can't compare ${pp(leftValue)} and ${pp(rightValue)}", e.sourceLocation)
            }
        case _ =>
          TestFailure(s"Unsupported test expression: ${e}", e.sourceLocation)

    def cmpAny(l: Any, r: Any): Option[Int] =
      (l, r) match
        case (l: String, r: String) =>
          Some(l.compareTo(r))
        case (l: Boolean, r: Boolean) =>
          Some(l.compareTo(r))
        case (l: java.lang.Number, r: java.lang.Number) =>
          try
            Some(BigDecimal(l.toString).compare(BigDecimal(r.toString)))
          catch
            case _: NumberFormatException =>
              // NaN, Infinity, etc.
              None
        case _ =>
          None

    def evalOp(e: Expression): Any =
      e match
        case DotRef(i: Identifier, name, _, _) if i.fullName == "_" =>
          name.leafName match
            case "output" =>
              table.take(displayRowLimit).toPrettyBox()
            case "columns" =>
              table.schema.fields.map(_.name.name).toList
            case "types" =>
              table.schema.fields.map(_.dataType.typeDescription).toList
            case "size" =>
              if table.hasMoreRows then
                unsupported("The query stopped early, so its number of rows is not known")
              table.totalRows
            case "json" =>
              allRows.toJsonLines
            case "rows" =>
              // Row maps keep one value of a repeated column name
              allRows.positionalRows match
                case Some(rows) =>
                  rows.map(_.toList).toList
                case None =>
                  allRows.rows.map(_.values.toList).toList
            case other =>
              throw StatusCode
                .TEST_FAILED
                .newException(s"Unsupported result inspection function: _.${other}")
          end match
        case l: StringLiteral =>
          l.unquotedValue
        case l: LongLiteral =>
          l.value
        case d: DoubleLiteral =>
          d.value
        case b: BooleanLiteral =>
          b.booleanValue
        case d: DecimalLiteral =>
          // Compare decimal literals numerically (e.g. `2.0` equals a double value 2.0)
          BigDecimal(d.value)
        case n: NullLiteral =>
          null
        case u: ArithmeticUnaryExpr =>
          // Signed literals in expected values (e.g. -1)
          (evalOp(u.child), u.sign) match
            case (l: Long, Sign.Negative) =>
              -l
            case (d: Double, Sign.Negative) =>
              -d
            case (b: BigDecimal, Sign.Negative) =>
              -b
            case (n @ (_: Long | _: Double | _: BigDecimal), _) =>
              n
            case (other, _) =>
              unsupported(s"A sign needs a number: ${pp(other)}")
        case a: ArrayConstructor =>
          a.values.map(evalOp)
        case m: MapValue =>
          m.entries
            .map { x =>
              evalOp(x.key) -> evalOp(x.value)
            }
            .toMap
        case other =>
          unsupported(s"Unsupported test expression: ${other}")

    def trim(v: Any): Any =
      v match
        case s: String =>
          s.trim
        case _ =>
          v

    try
      if readsError(test) then
        errorTest(test.testExpr)
      else
        eval(test.testExpr)
    catch
      case e: WvletLangException =>
        TestFailure(e.getMessage, test.sourceLocation)

  end evaluate

  /** `_.error` */
  private object ErrorRef:
    def unapply(e: Expression): Boolean =
      e match
        case DotRef(i: Identifier, name, _, _) =>
          i.fullName == "_" && name.leafName == "error"
        case _ =>
          false

end TestEvaluator
