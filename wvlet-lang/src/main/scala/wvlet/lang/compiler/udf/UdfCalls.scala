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
package wvlet.lang.compiler.udf

import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.UserFunctionCall
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.UserTableFunctionApply

/** Where typed plans call user-defined functions, which run only on the Wvlet engine */
object UdfCalls:
  /** Whether `e` calls a user-defined function, in subqueries too */
  def in(e: Expression): Boolean =
    var found = false
    e.traverseExpressions { case _: UserFunctionCall =>
      found = true
    }
    if !found then
      e.traversePlan { case p: LogicalPlan =>
        found ||= callsIn(p)
      }
    found

  /** Whether `p` calls a user-defined scalar or table function anywhere */
  def inPlan(p: LogicalPlan): Boolean =
    var found = false
    p.traverse { case q: LogicalPlan =>
      found ||= callsIn(q)
    }
    found

  /** Whether the operator `p` itself calls one */
  private def callsIn(p: LogicalPlan): Boolean =
    p match
      case _: UserTableFunctionApply =>
        true
      case _ =>
        var found = false
        p.childExpressions
          .foreach(
            _.traverseExpressions { case _: UserFunctionCall =>
              found = true
            }
          )
        found

end UdfCalls
