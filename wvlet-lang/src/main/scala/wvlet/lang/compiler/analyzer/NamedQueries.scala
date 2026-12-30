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
package wvlet.lang.compiler.analyzer

import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * The queries that the `with` clauses around a place name, for [[AccessCheck]]. A reference counts
  * as one only where every engine reads it so, since any other name has to be checked as a table
  */
private[analyzer] case class NamedQueries(names: List[NameExpr] = Nil):

  /** Whether `ref` reads one of them, and never a table */
  def has(ref: NameExpr)(using ctx: Context): Boolean =
    NamedQueries.isPlain(ref) && names.exists(n => NamedQueries.isSame(n, ref))

  /**
    * Visit the queries and the body of `w`, each with the names that it sees: a query sees those
    * before it, and the part of a recursive one that repeats sees the query itself
    */
  def visit(w: WithQuery)(f: (LogicalPlan, NamedQueries) => Unit): Unit =
    val body =
      w.queryDefs
        .foldLeft(this) { (before, d) =>
          val after = NamedQueries(d.alias :: before.names)
          d.child match
            case u: Union if w.isRecursive =>
              f(u.left, before)
              f(u.right, after)
            case _ =>
              f(d, before)
          after
        }
    f(w.queryBody, body)

private[analyzer] object NamedQueries:
  private def isPlain(n: NameExpr): Boolean =
    n match
      case _: BackquoteInterpolatedIdentifier =>
        false
      case i: Identifier =>
        // The runner splits a quoted name at its dots
        i.nonEmpty && i.nameParts.size == 1 && !i.leafName.exists(".\"`".contains(_))
      case _ =>
        false

  private def isSame(a: NameExpr, b: NameExpr)(using ctx: Context): Boolean =
    def isAscii(s: String) = s.forall(_ < 128)
    // Snowflake keeps the case of a name in quotes, which the generated SQL also gives to keywords
    def hasNoCase(n: NameExpr) =
      ctx.dbType != DBType.Snowflake ||
        n.isInstanceOf[UnquotedIdentifier] && !NameExpr.requiresQuotation(n.leafName)
    isPlain(a) && (
      if hasNoCase(a) && hasNoCase(b) && isAscii(a.leafName) && isAscii(b.leafName) then
        a.leafName.equalsIgnoreCase(b.leafName)
      else
        a.leafName == b.leafName && (ctx.dbType != DBType.Snowflake || a.getClass == b.getClass)
    )

end NamedQueries
