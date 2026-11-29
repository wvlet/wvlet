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
      case _: LambdaExpr =>
        Lowest
      case _: LikeExpression | _: IsNull | _: IsNotNull | _: Between | _: NotBetween | _: In |
          _: NotIn | _: InRelation | _: NotInRelation | _: TupleIn | _: TupleNotIn |
          _: TupleInRelation | _: TupleNotInRelation =>
        Comparison
      case _: BinaryExpression =>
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
  private def ofTemplate(parts: List[Expression]): Int =
    parts match
      case List(p) if !p.isInstanceOf[StringPart] =>
        of(p)
      case _ =>
        val text =
          parts
            .map {
              case s: StringPart =>
                s.value
              case _ =>
                // An operand, which [[isBounded]] guards
                " x "
            }
            .mkString
        ofText(text)

  private val NonScalar     = Set("select", "with", "from", "values", "distinct", "order", "lambda")
  private val ComparisonKey = Set("is", "in", "like", "ilike", "between", "similar", "rlike")

  private[codegen] def ofText(sql: String): Int =
    val s                   = sql.toLowerCase
    var level               = Atom
    var depth               = 0
    var i                   = 0
    var operand             = false
    var isScalar            = true
    def found(p: Int): Unit =
      if depth == 0 then
        level = math.min(level, p)
      operand = false
    while i < s.length do
      val c = s.charAt(i)
      if c == '\'' || c == '"' then
        val end = s.indexOf(c, i + 1)
        i =
          if end < 0 then
            s.length
          else
            end + 1
        operand = true
      else if c.isLetterOrDigit || c == '_' then
        val start = i
        while i < s.length &&
          (s.charAt(i).isLetterOrDigit || s.charAt(i) == '_' || s.charAt(i) == '.')
        do
          i += 1
        val word = s.substring(start, i)
        if word == "case" then
          depth += 1
        else if word == "end" then
          depth -= 1
          operand = true
        else if depth == 0 && NonScalar.contains(word) then
          isScalar = false
        else if word == "or" then
          found(Or)
        else if word == "and" then
          // The first `and` at the depth of a between belongs to it
          if depth == 0 && betweens > 0 then
            betweens -= 1
            operand = false
          else
            found(And)
        else if word == "not" then
          found(
            if operand then
              Comparison
            else
              Not
          )
        else if ComparisonKey.contains(word) then
          if word == "between" && depth == 0 then
            betweens += 1
          found(Comparison)
        else
          operand = true
      else
        c match
          case '(' | '[' | '{' =>
            depth += 1
            operand = false
            i += 1
          case ')' | ']' | '}' =>
            depth -= 1
            operand = true
            i += 1
          case ',' =>
            if depth == 0 then
              isScalar = false
            operand = false
            i += 1
          case '+' | '-' | '*' | '/' | '%' | '=' | '<' | '>' | '!' | '|' | '&' | '^' | '~' | ':' =>
            val start = i
            while i < s.length && "+-*/%=<>!|&^~:".indexOf(s.charAt(i)) >= 0 do
              i += 1
            s.substring(start, i) match
              case "+" | "-" =>
                found(
                  if operand then
                    Additive
                  else
                    Unary
                )
              case "*" | "/" | "//" | "%" =>
                found(Multiplicative)
              case "::" =>
                found(Atom)
              case "=" | "==" | "<" | ">" | "<=" | ">=" | "<>" | "!=" =>
                found(Comparison)
              case "->" | "->>" =>
                found(Lowest)
              case _ =>
                found(Other)
          case _ =>
            i += 1
      end if
    end while
    if isScalar then
      level
    else
      Atom

  end ofText

  private val WordsBefore = Set("distinct", "from", "by", "when", "then", "else", "where")
  private val WordsAfter  = Set("as", "from", "order", "then", "when", "else", "end", "using")

  /**
    * True when the text around a value in a template delimits it, e.g., `f(${x}, 1)` and
    * `cast(${x} as t)`
    */
  def isBounded(before: String, after: String): Boolean =
    val b          = before.trim
    val a          = after.trim.toLowerCase
    val startsHere =
      b.isEmpty || "([,".indexOf(b.last) >= 0 ||
        WordsBefore.contains(b.toLowerCase.reverse.takeWhile(_.isLetter).reverse)
    val endsHere =
      a.isEmpty || ")],".indexOf(a.head) >= 0 || WordsAfter.contains(a.takeWhile(_.isLetter))
    startsHere && endsHere

  /** The precedence that a value needs where the text of a template doesn't delimit it */
  def neededBetween(before: String, after: String): Int =
    // A sign binds more loosely than x[1], x::t, and x ^ y, and -- starts a comment
    val a = after.trim
    if before.endsWith("-") || a.headOption.exists("[:^.".indexOf(_) >= 0) then
      Atom
    else
      Unary

end SqlPrecedence
