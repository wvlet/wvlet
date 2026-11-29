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
package wvlet.lang.engine.plan

import wvlet.lang.api.Span
import wvlet.lang.api.WvletLangException
import wvlet.lang.model.expr.BackQuotedIdentifier
import wvlet.lang.model.expr.DoubleQuotedIdentifier
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.MapEntry
import wvlet.lang.model.expr.ParenthesizedExpression
import wvlet.lang.model.expr.ResolvedIdentifier
import wvlet.lang.model.expr.StringLiteral
import wvlet.lang.model.expr.TypedExpression
import wvlet.lang.model.expr.UnquotedIdentifier

/**
  * The identity of a compiler expression that isn't bound yet, for matching ORDER BY keys with
  * select items, grouping sets with each other, and the conjuncts of OR branches. It holds every
  * field but source positions, parentheses, resolved types, and the spelling of literals and names,
  * with `sql"..."` templates expanded. Generated SQL is no key: its line breaks don't differ from
  * the whitespace of a string, and what the generator leaves out is lost
  */
private[plan] object SourceKey:
  // Fields that don't change what an expression means
  private val ignoredFields = Set("span", "givenDataType", "stringValue", "paramName")

  def of(e: Expression): String =
    val b                  = StringBuilder()
    def loop(x: Any): Unit =
      x match
        case null =>
          b.append("null")
        case _: Span                    =>
        case p: ParenthesizedExpression =>
          loop(p.child)
        case t: TypedExpression =>
          loop(t.child)
        case MapEntry(k: DoubleQuotedIdentifier, v, _) =>
          // The key of map {"a": 1} is a string, not a column
          b.append("entry:")
          loop(k.unquotedValue)
          loop(v)
        case i: (
              UnquotedIdentifier | DoubleQuotedIdentifier | BackQuotedIdentifier |
                ResolvedIdentifier
            ) =>
          b.append("name:")
          loop(i.unquotedValue)
        // 'x', "x" and """x""" are one value
        case s: StringLiteral =>
          b.append("string:")
          loop(s.unquotedValue)
        case s: String =>
          // With the length, so that no two sequences of strings share a text
          b.append(s.length).append(':').append(s)
        case xs: Iterable[?] =>
          b.append('[')
          xs.foreach { v =>
            loop(v)
            b.append(',')
          }
          b.append(']')
        case p: Product =>
          b.append(p.productPrefix).append('(')
          p.productElementNames
            .zip(p.productIterator)
            .foreach { (name, v) =>
              if !ignoredFields.contains(name) then
                loop(v)
                b.append(',')
            }
          b.append(')')
        case d: Double =>
          // Scala.js prints -0.0 as 0
          b.append(java.lang.Double.doubleToLongBits(d)).append('d')
        case other =>
          val s = String.valueOf(other)
          b.append(s.length).append('=').append(s)
    val expanded =
      try
        Binder.expandTemplates(e)
      catch
        case _: WvletLangException =>
          // The binder reports a template that doesn't parse
          e
    loop(expanded)
    b.result()

  end of

end SourceKey
