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

/**
  * The row function of `year(x)` or `date_trunc(unit, x)`: it maps a date or timestamp to its
  * calendar bucket of `unit`, never decreasing as x grows. Planning recognizes these functions by
  * it, as a [[RowFn]]'s name doesn't hold the unit. Buckets of one unit are equal, so that the same
  * call bound twice is one expression: a RowFn compares its name, arguments, and type too.
  *
  * @param isPart
  *   whether the value is a date part, which is NULL for both infinite dates, as `year(x)`. Then
  *   they share a group with NULL, while `date_trunc` keeps them as they are
  */
final class DateBucket(val unit: String, val isPart: Boolean, val f: Array[Any] => Any)
    extends KeyedFn:
  override def key: String                  = unit
  override def apply(args: Array[Any]): Any = f(args)
  override def hashCode: Int                = unit.hashCode
  override def equals(o: Any): Boolean      =
    o match
      case b: DateBucket =>
        b.unit == unit && b.isPart == isPart
      case _ =>
        false

object DateBucket:
  /** The function `f` as a bucket of `unit` (singular, in lower case) */
  def apply(unit: String)(f: Array[Any] => Any): DateBucket =
    new DateBucket(unit.toLowerCase.stripSuffix("s"), isPart = false, f)

  /** The function `f` as a date part whose values are buckets of `unit` */
  def ofPart(unit: String)(f: Array[Any] => Any): DateBucket =
    new DateBucket(unit, isPart = true, f)
