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
package wvlet.lang.engine.generated

import scala.util.Random

/**
  * Damages a SQL text: one word is dropped, doubled, misspelled, or replaced, or words are added at
  * the end. Text that a parser drops then shows as a query that only Wvlet accepts
  */
object DamagedSql:
  private val word = "'(?:[^']|'')*'|[A-Za-z_][A-Za-z_0-9.]*|[0-9.]+|<>|<=|>=|[^\\s]".r

  // Not operands: another operand is another valid query, often of mixed types
  private val keywords = Seq(
    "select",
    "from",
    "where",
    "and",
    "by",
    "as",
    "on",
    "in",
    ",",
    "(",
    ")"
  )

  val AtTheEnd = "words at the end"

  private val extras = Seq(
    "foo bar",
    "where",
    "1",
    "limit",
    "a = 1 and",
    ")",
    "group",
    "x y z",
    "union"
  )

  /** The damaged text, and the kind of damage */
  def apply(sql: String, seed: Long): (String, String) =
    val r                     = Random(scala.util.hashing.byteswap64(seed))
    val ws                    = word.findAllIn(sql).toVector
    val i                     = r.nextInt(ws.size)
    def join(xs: Seq[String]) = xs.mkString(" ")
    r.nextInt(5) match
      case 0 =>
        (join(ws.patch(i, Nil, 1)), "a dropped word")
      case 1 =>
        (join(ws.patch(i, Seq(ws(i), ws(i)), 1)), "a doubled word")
      case 2 =>
        val words = ws.indices.filter(k => ws(k).matches("[a-z]+") && ws(k).length > 2)
        if words.isEmpty then
          (sql + " foo bar", AtTheEnd)
        else
          val k = words(r.nextInt(words.size))
          (join(ws.updated(k, ws(k).dropRight(1))), "a misspelled word")
      case 3 =>
        (join(ws.updated(i, keywords(r.nextInt(keywords.size)))), "a replaced word")
      case _ =>
        (s"${sql} ${extras(r.nextInt(extras.size))}", AtTheEnd)

  /**
    * Damage that Wvlet is known to accept, by the shape the damage made: each has a fixed query in
    * [[KnownDifferences]]. What Wvlet wrongly accepts is then counted apart, unless it returns rows
    * DuckDB doesn't
    */
  def knownShape(sql: String, damaged: String, duckdb: String): Option[String] =
    // Only a shape the damage made: the undamaged text can look like it
    val spaced = word.findAllIn(sql).mkString(" ")
    shapes
      .collectFirst {
        case (name, regex) if regex.findAllIn(damaged).size > regex.findAllIn(spaced).size =>
          name
      }
      .orElse(
        Option.when(duckdb.contains("must appear in the GROUP BY clause"))(
          "a column beside an aggregate"
        )
      )

  /** SqlParser never returns from a type whose parentheses don't close */
  def hangs(sql: String): Boolean =
    """cast \( [^()]* as \w+ \( (?!\d+ (?:, \d+ )?\))""".r.findFirstIn(sql).isDefined

  private val shapes = List(
    "an unknown type" ->
      """as (?!(?:boolean|integer|bigint|double|decimal|varchar|date|timestamp)\b)\w+ [()]""".r,
    "a literal of an unknown type" ->
      """(?<!as )\b(?!(?:date|timestamp|like|then|else|when|and|or|by|select|between|distinct|not|in|case)\b)[a-z]+ '\d{4}-"""
        .r,
    "NULLS without FIRST or LAST" -> """\bnulls (?!first\b|last\b)|\bnulls$""".r,
    // Only inside a list: elsewhere, adjacent operands are text that a parser may have dropped
    "a list without a comma" ->
      """\bin \( (?:(?!\bselect\b)(?:cast \( [^()]*(?:\([^()]*\) )?\)|[^()]))*?(?:[\d')]|\b(?:true|false)) (?:cast \(|true\b|false\b|'|\d|- \d|[rsq]\d+\.\w)"""
        .r,
    "a list with an empty item"   -> """, ,""".r,
    "an unknown column in EXISTS" -> """exists \( select (?!s\d+\.\w+ as c\d+ from\b)""".r,
    "SELECT without items"        -> """select from""".r,
    "a SELECT as an argument"     -> """, select\b""".r,
    "a keyword as an alias"       -> """as from\b""".r,
    "IS with a value"             -> """is (?:not )?(?:[rsq]\d+\.|- |\d|'|cast )""".r
  )

end DamagedSql
