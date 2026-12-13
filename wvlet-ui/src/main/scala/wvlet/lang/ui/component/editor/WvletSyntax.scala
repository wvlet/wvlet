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
package wvlet.lang.ui.component.editor

import wvlet.uni.text.syntax.*
import wvlet.uni.text.syntax.TokenKind.*

/**
  * Wvlet syntax coloring for uni's code editor and highlighter
  */
object WvletSyntax:
  val keywords: Set[String] =
    """asof case when test should be contain debug def inline type extends native show sample this
      |of in by as to with from agg select for let where group having order limit transform apply
      |pivot distinct asc desc join on left right full inner cross add exclude rename shift drop
      |describe concat dedup intersect except all over partition unbounded preceding following
      |current range row run import export package model execute val if then else end and or not
      |is like save append delete truncate count between exists explain unpivot update use create
      |call escape rows nulls first last merge true false null flow stage each depends activate
      |activity fork route wait""".stripMargin.split("\\s+").toSet

  val typeKeywords: Set[String] =
    """boolean double byte int short char void long float string array map date decimal
      |interval""".stripMargin.split("\\s+").toSet

  private val operators: Set[String] = Set(
    ":",
    "*",
    "?",
    "<-",
    "->",
    "=>",
    "=",
    "!=",
    "<",
    ">",
    "<=",
    ">=",
    "+",
    "-",
    "/",
    "//",
    "%",
    "!",
    "&",
    "|"
  )

  private def word(w: String): TokenKind =
    if keywords(w) then
      Keyword
    else if typeKeywords(w) then
      // Monaco colored type keywords apart from type names, in the hue uni gives constants
      Constant
    else
      Identifier

  private def symbol(s: String): TokenKind =
    if operators(s) then
      Operator
    else
      Text

  private val number  = "0[xX][0-9a-fA-F_]+|[0-9][0-9_]*(?:\\.[0-9]+)?(?:[eE][-+]?[0-9]+)?"
  private val symbols = "[=><!~?:&|+\\-*/^%]+"

  private val rules: RuleTokenizer = RuleTokenizer(
    SyntaxState(
      "root",
      Seq(
        // `---` opens a block comment, before `--` takes the rest of the line
        SyntaxRule("---", Comment).push("blockComment"),
        SyntaxRule("--.*", Comment),
        SyntaxRule.classify("[a-z_][A-Za-z_0-9]*")(word),
        SyntaxRule("[A-Z][A-Za-z_0-9.]*", Type),
        SyntaxRule("\"\"\"", String).push("longString"),
        SyntaxRule("\"", String).push("string"),
        SyntaxRule("'[^']*'", String),
        SyntaxRule("`[^`]*`", String),
        SyntaxRule(number, Number),
        SyntaxRule.classify(symbols)(symbol)
      )
    ),
    SyntaxState(
      "blockComment",
      Seq(SyntaxRule("---", Comment).pop, SyntaxRule("[^-]+|-", Comment)),
      Comment
    ),
    SyntaxState(
      "string",
      Seq(
        SyntaxRule("\"", String).pop,
        SyntaxRule("\\$\\{", String).push("interpolation"),
        SyntaxRule("\\\\.|[^\"$\\\\]+|\\$", String)
      ),
      String
    ),
    SyntaxState(
      "longString",
      Seq(
        SyntaxRule("\"\"\"", String).pop,
        SyntaxRule("\\$\\{", String).push("interpolation"),
        SyntaxRule("[^\"$]+|\"|\\$", String)
      ),
      String
    ),
    SyntaxState(
      "interpolation",
      Seq(
        SyntaxRule("\\}", String).pop,
        SyntaxRule.classify("[a-z_][A-Za-z_0-9]*")(word),
        SyntaxRule(number, Number),
        SyntaxRule.classify(symbols)(symbol)
      )
    )
  )

  /**
    * Colors names as function calls where the grammar alone can't, since rules have no look-ahead:
    * a name followed by `(`, and a name in `functionNames` right after a dot (`name.upper`). Any
    * other name after a dot is a field, even a keyword (`t.type`).
    */
  private class CallTokenizer(functionNames: Set[String]) extends Tokenizer:
    override def tokenizeLine(line: String, state: LineState): LineTokens =
      val lt     = rules.tokenizeLine(line, state)
      val tokens = lt
        .tokens
        .map { t =>
          if afterDot(line, t) then
            val name = line.substring(t.start, t.end)
            if functionNames.contains(name) || isCall(line, t.end) then
              t.copy(kind = Function)
            else
              t.copy(kind = Identifier)
          else if t.kind == Identifier && isCall(line, t.end) then
            t.copy(kind = Function)
          else
            t
        }
      LineTokens(tokens, lt.endState)

    private def isCall(line: String, end: Int): Boolean =
      var i = end
      while i < line.length && Character.isWhitespace(line.charAt(i)) do
        i += 1
      i < line.length && line.charAt(i) == '('

    private def afterDot(line: String, t: Token): Boolean =
      t.start > 0 && line.charAt(t.start - 1) == '.' &&
        (t.kind == Identifier || t.kind == Keyword || t.kind == Constant)

  end CallTokenizer

  /**
    * The Wvlet language
    *
    * @param functionNames
    *   member functions colored as calls after a dot, e.g. the standard library's
    * @param support
    *   completion and hover
    */
  def language(
      functionNames: Set[String] = Set.empty,
      support: LanguageSupport = LanguageSupport.empty
  ): Language = Language(
    "wvlet",
    CallTokenizer(functionNames),
    lineComment = Some("--"),
    closingPairs = Language.defaultClosingPairs('\'', '"', '`'),
    support = support
  )

end WvletSyntax
