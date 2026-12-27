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
package wvlet.lang.engine.expr

import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** The rows or the error of evaluating an expression, for tests that compare two evaluations */
trait ExprOutcomes:
  self: UniTest =>

  type Outcome = Either[String, Seq[Any]]

  /** The rows of an evaluation, or its error */
  protected def outcome(e: VExpr, b: Batch): Outcome =
    try
      val v = e.eval(b)
      Right(
        (0 until v.size).map { i =>
          if v.isNull(i) then
            null
          else
            v.get(i) match
              // On Scala.js a boxed Int is a Double too, so the type decides
              case d: Double if v.ptype == PType.Float64 =>
                java.lang.Double.doubleToLongBits(d)
              case other =>
                other
        }
      )
    catch
      case e: Exception =>
        Left(errorOf(e))

  protected def errorOf(e: Exception): String = s"${e.getClass.getName}: ${e.getMessage}"

  /**
    * Equal outcomes. The JIT throws hot overflows of `Math.addExact` and the like without their
    * messages, so a missing message matches any of the same class
    */
  protected def same(a: Outcome, b: Outcome): Boolean =
    (a, b) match
      case (Left(x), Left(y)) if x.endsWith(": null") || y.endsWith(": null") =>
        x.takeWhile(_ != ':') == y.takeWhile(_ != ':')
      case _ =>
        a == b

  /** Fail unless `a` and `b` are the same outcome */
  protected def shouldBeSame(a: Outcome, b: Outcome): Unit =
    if !same(a, b) then
      a shouldBe b

end ExprOutcomes
