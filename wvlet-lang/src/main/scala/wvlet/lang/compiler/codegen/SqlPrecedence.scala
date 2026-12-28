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

import wvlet.lang.model.expr.*

/**
  * How tightly the SQL printed for an expression binds. A substituted expression (an argument of a
  * def, a model, or a partial query, or a val) brings no parentheses of its own, so the generator
  * adds them where an operand binds more loosely than its operator
  */
private[codegen] object SqlPrecedence:
  val Lowest     = 0
  val Or         = 1
  val And        = 2
  val Not        = 3
  val Comparison = 4
  // Operators that are not standard SQL, e.g., ||
  val Other          = 5
  val Additive       = 6
  val Multiplicative = 7
  val Unary          = 8
  val Atom           = 9

  /** The precedence of the outermost operator of the expression as printed */
  def of(e: Expression): Int =
    e match
      case t: TypedExpression =>
        of(t.child)
      case f: FunctionArg if f.isPlainArg =>
        of(f.value)
      case s: SingleColumn if s.nameExpr.isEmpty =>
        of(s.expr)
      case _: wvlet.lang.model.expr.Or =>
        Or
      case _: wvlet.lang.model.expr.And =>
        And
      case _: wvlet.lang.model.expr.Not =>
        Not
      case a: ArithmeticBinaryExpr =>
        ofOperator(a.exprType)
      case a: ArithmeticUnaryExpr =>
        if a.sign == Sign.NoSign then
          of(a.child)
        else
          Unary
      case l: LongLiteral if l.value < 0 =>
        Unary
      case d: DoubleLiteral if d.value < 0 =>
        Unary
      case _: Collate =>
        // COLLATE takes a name, so a postfix operator after it needs parentheses
        Unary
      case _: LambdaExpr =>
        Lowest
      case _: LikeExpression | _: IsNull | _: IsNotNull | _: Between | _: NotBetween | _: In |
          _: NotIn | _: InRelation | _: NotInRelation | _: TupleIn | _: TupleNotIn |
          _: TupleInRelation | _: TupleNotInRelation =>
        Comparison
      case _: BinaryExpression =>
        Comparison
      case FunctionApply(DotRef(_, method, _, _), _, None, None, _, _)
          if SqlGenerator.operatorMethods(method.leafName) =>
        // `x.in(1)` is printed as `x in (1)`
        Comparison
      case i: InterpolatedString =>
        ofTemplate(i.parts)
      case _ =>
        Atom

  def ofOperator(op: BinaryExprType): Int =
    op match
      case BinaryExprType.Add | BinaryExprType.Subtract =>
        Additive
      case _ =>
        Multiplicative

  /**
    * The precedence of the operators outside parentheses in the text of a template. A template
    * whose text isn't a scalar expression (e.g., a query, a list) is left as it is
    */
  private def ofTemplate(allParts: List[Expression]): Int =
    val parts = allParts.filter {
      case s: StringPart =>
        s.value.trim.nonEmpty
      case _ =>
        true
    }
    parts match
      case List(p) if !p.isInstanceOf[StringPart] =>
        of(p)
      case _ =>
        ofText(
          parts
            .map {
              case s: StringPart =>
                s.value
              case _ =>
                // An operand, which [[isBounded]] guards
                " x "
            }
            .mkString
        )

  // Words of text that isn't a scalar expression
  private val NonScalar = Set(
    "select",
    "with",
    "from",
    "values",
    "distinct",
    "order",
    "lambda",
    "as"
  )

  private val InfixWords = Map(
    "is"      -> Comparison,
    "in"      -> Comparison,
    "like"    -> Comparison,
    "ilike"   -> Comparison,
    "between" -> Comparison,
    "similar" -> Comparison,
    "rlike"   -> Comparison,
    "regexp"  -> Comparison,
    "glob"    -> Comparison,
    "or"      -> Or,
    "and"     -> And,
    "div"     -> Multiplicative,
    "mod"     -> Multiplicative
  )

  // The longer operators first, as they are read greedily
  private val Operators = List(
    "->>" -> Lowest,
    "<=>" -> Comparison,
    "->"  -> Lowest,
    "::"  -> Atom,
    "||"  -> Other,
    "<="  -> Comparison,
    ">="  -> Comparison,
    "<>"  -> Comparison,
    "!="  -> Comparison,
    "=="  -> Comparison,
    "//"  -> Multiplicative,
    "="   -> Comparison,
    "<"   -> Comparison,
    ">"   -> Comparison,
    "+"   -> Additive,
    "-"   -> Additive,
    "*"   -> Multiplicative,
    "/"   -> Multiplicative,
    "%"   -> Multiplicative
  )

  private val TokenPattern =
    """'(?:[^']|'')*'|"(?:[^"]|"")*"|[A-Za-z0-9_][A-Za-z0-9_.]*|[(\[{]|[)\]}]|,|[^\s]""".r

  /** The precedence of SQL text, or Atom if it isn't one complete scalar expression */
  private[codegen] def ofText(sql: String): Int =
    var level    = Atom
    var depth    = 0
    var betweens = 0
    // True after a value, where an operator is expected
    var operand  = false
    var isScalar = true
    var prev     = ""
    var pos      = 0

    def infix(p: Int): Unit =
      if depth == 0 then
        if !operand && prev != "not" then
          isScalar = false
        level = math.min(level, p)
      operand = false

    while pos < sql.length && isScalar do
      TokenPattern.findPrefixMatchOf(sql.subSequence(pos, sql.length)) match
        case None =>
          pos += 1
        case Some(m) =>
          val rest  = sql.substring(pos)
          val op    = Operators.find((o, _) => rest.startsWith(o))
          val token = op.map(_._1).getOrElse(m.matched).toLowerCase
          pos += token.length
          token match
            case "(" | "[" | "{" =>
              depth += 1
              operand = false
            case ")" | "]" | "}" =>
              depth -= 1
              operand = true
            case "case" =>
              depth += 1
            case "end" if depth > 0 =>
              depth -= 1
              operand = true
            case _ if depth > 0 =>
              ()
            case "," =>
              isScalar = false
            case "+" | "-" if !operand =>
              level = math.min(level, Unary)
            case "not" if prev == "is" =>
              ()
            case "not" =>
              if !operand then
                level = math.min(level, Not)
            case "distinct" if prev == "is" || prev == "not" =>
              ()
            case "from" if prev == "distinct" =>
              ()
            case "and" if betweens > 0 =>
              betweens -= 1
              operand = false
            case w if NonScalar.contains(w) =>
              isScalar = false
            case w
                if InfixWords.contains(w) &&
                  (operand || prev == "not" || w == "and" || w == "or") =>
              if w == "between" then
                betweens += 1
              infix(InfixWords(w))
            case w if op.isDefined =>
              infix(op.get._2)
            case w if w.head.isLetterOrDigit || "_'\"".indexOf(w.head) >= 0 =>
              operand = true
            case w if "|&^~!:#@".indexOf(w.head) >= 0 =>
              level = math.min(level, Other)
              operand = false
            case _ =>
              operand = true
          end match
          prev = token
    end while
    if isScalar && operand then
      level
    else
      Atom

  end ofText

  private val WordsBefore = Set("select", "distinct", "from", "by", "when", "then", "else", "where")
  private val WordsAfter  = Set("as", "from", "order", "then", "when", "else", "end", "using")

  private val DistinctFromPattern = """(?i)\b(is|not)\s+distinct\s+from$""".r

  /**
    * True when the text around a value in a template delimits it, e.g., `f(${x}, 1)` and
    * `cast(${x} as t)`
    */
  def isBounded(before: String, after: String): Boolean =
    val b              = before.trim
    val a              = after.trim.toLowerCase
    val isDistinctFrom = DistinctFromPattern.findFirstIn(b).isDefined
    val startsHere     =
      b.isEmpty || "([,".indexOf(b.last) >= 0 ||
        WordsBefore.contains(b.toLowerCase.reverse.takeWhile(_.isLetter).reverse)
    val endsHere =
      a.isEmpty || ")],".indexOf(a.head) >= 0 || WordsAfter.contains(a.takeWhile(_.isLetter))
    startsHere && endsHere && !isDistinctFrom

  /** The precedence that a value needs where the text of a template doesn't delimit it */
  def neededBetween(before: String, after: String): Int =
    // A sign binds more loosely than x[1], x::t, and x ^ y, and -- starts a comment
    val a = after.trim
    if before.endsWith("-") || a.headOption.exists("[:^.".indexOf(_) >= 0) then
      Atom
    else
      Unary

end SqlPrecedence
