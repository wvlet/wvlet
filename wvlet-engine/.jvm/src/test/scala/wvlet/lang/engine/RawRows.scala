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
package wvlet.lang.engine

import java.math.BigDecimal as JBigDecimal

/**
  * Compares two engine results by raw engine values: types, value classes (`1` is not `1L`, also
  * inside lists and maps), decimal scales, and the sign of zero must match, unlike in
  * [[EngineConformance]], which ignores decimal scales and the width of top-level integers. Rows
  * are compared as multisets. Only doubles may differ, by a relative 1e-9: the order of additions
  * depends on how the rows are split
  */
object RawRows:

  /** How `actual` differs from `expected`, or None when they match */
  def diff(expected: EngineResult, actual: EngineResult): Option[String] = schemaDiff(
    expected,
    actual
  ).orElse(diffRows(expected.rows.map(canonical).toSeq, actual.rows.map(canonical).toSeq))

  /** How the column names or types differ */
  def schemaDiff(expected: EngineResult, actual: EngineResult): Option[String] =
    def columns(r: EngineResult): Seq[String] = r.schema.fields.map(f => s"${f.name}: ${f.ptype}")
    val (e, a)                                = (columns(expected), columns(actual))
    Option.when(e != a)(s"columns: expected ${e.mkString(", ")} but got ${a.mkString(", ")}")

  /**
    * How the values of `columns` differ when compared row by row: the order of the rows of a sorted
    * result, whose rows with equal keys may come in any order
    */
  def orderDiff(expected: EngineResult, actual: EngineResult, columns: Seq[Int]): Option[String] =
    def keys(r: EngineResult) = r.rows.map(row => columns.map(c => canonical(row(c))).toList).toSeq
    keys(expected)
      .zip(keys(actual))
      .zipWithIndex
      .collectFirst {
        case ((e, a), i) if !closeTo(e, a) =>
          s"row order: row ${i + 1} has the keys ${a}, expected ${e}"
      }

  /** The rows of both, compared as multisets of [[canonical]] values */
  def diffRows(expected: Seq[Any], actual: Seq[Any]): Option[String] =
    if expected.size != actual.size then
      Some(s"row count: expected ${expected.size} but got ${actual.size}")
    else
      val missing = expected.diff(actual)
      val extra   = actual.diff(expected)
      // Rows equal but for the doubles' last digits. A row may be close to several, so this finds a
      // pairing by augmenting paths rather than taking the first close row
      val pairOf                                                        = Array.fill(extra.size)(-1)
      def place(m: Int, seen: scala.collection.mutable.BitSet): Boolean = extra
        .indices
        .exists { i =>
          !seen(i) && closeTo(missing(m), extra(i)) && {
            seen += i
            pairOf(i) < 0 || place(pairOf(i), seen)
          } && {
            pairOf(i) = m
            true
          }
        }
      missing
        .indices
        .find(m => !place(m, scala.collection.mutable.BitSet.empty))
        .map { m =>
          val unpaired = extra.indices.find(pairOf(_) < 0).map(extra(_))
          s"row mismatch (${missing.size} rows differ):\nexpected: ${missing(
              m
            )}\nactual:   ${unpaired.getOrElse("")}"
        }

  /** A value with its class at every level, compared with `==` */
  def canonical(v: Any): Any =
    v match
      case null =>
        null
      case s: scala.collection.Map[?, ?] =>
        ("map", s.toSeq.map((k, x) => (canonical(k), canonical(x))).toMap)
      case s: scala.collection.Seq[?] =>
        ("seq", s.map(canonical).toList)
      case a: Array[?] =>
        ("array", a.map(canonical).toList)
      case d: Double =>
        D(java.lang.Double.doubleToLongBits(d))
      case b: JBigDecimal =>
        ("decimal", b.unscaledValue(), b.scale())
      case other =>
        (other.getClass.getName, other)

  /** A double by its bits: 0.0 and -0.0 differ, and NaN equals itself */
  private case class D(bits: Long):
    def value: Double             = java.lang.Double.longBitsToDouble(bits)
    override def toString: String = value.toString

  private def closeTo(x: Any, y: Any): Boolean =
    (x, y) match
      case (D(_), D(_)) =>
        val (a, b) = (x.asInstanceOf[D].value, y.asInstanceOf[D].value)
        // An infinity is close to nothing else: the relative bound of an infinity is an infinity
        x == y || (
          a.isFinite && b.isFinite && a != 0 && b != 0 &&
            math.abs(a - b) <= 1e-9 * math.max(math.abs(a), math.abs(b))
        )
      case (a: List[?], b: List[?]) =>
        a.size == b.size && a.zip(b).forall(closeTo)
      case (a: Map[?, ?], b: Map[?, ?]) =>
        val m = b.asInstanceOf[Map[Any, Any]]
        a.size == b.size && a.forall((k, v) => m.get(k).exists(closeTo(v, _)))
      case ((t1: String, a), (t2: String, b)) if t1 == t2 =>
        closeTo(a, b)
      case _ =>
        x == y

end RawRows
