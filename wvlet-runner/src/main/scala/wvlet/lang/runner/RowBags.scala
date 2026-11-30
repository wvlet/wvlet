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
package wvlet.lang.runner

/** Compares rows in any order, where duplicates count */
private[runner] object RowBags:
  private val MaxShownRows     = 20
  private val MaxShownElements = 40
  private val MaxShownChars    = 200

  /**
    * How the rows differ, or None. Equality may not be transitive ('1' and '1.0' equal 1, but not
    * each other), so rows are paired by augmenting paths instead of with the first equal row
    */
  def difference[A](expected: Seq[A], actual: Seq[A])(same: (A, A) => Boolean): Option[String] =
    val exp    = expected.toIndexedSeq
    val act    = actual.toIndexedSeq
    val pairOf = Array.fill(act.size)(-1)

    // Breadth-first, as a long path must not overflow the stack
    def place(start: Int): Boolean =
      val from  = Array.fill(act.size)(-1)
      val queue = scala.collection.mutable.Queue(start)
      var end   = -1
      while end < 0 && queue.nonEmpty do
        val e = queue.dequeue()
        var a = 0
        while end < 0 && a < act.size do
          if from(a) < 0 && same(act(a), exp(e)) then
            from(a) = e
            if pairOf(a) < 0 then
              end = a
            else
              queue += pairOf(a)
          a += 1
      val found = end >= 0
      while end >= 0 do
        val e        = from(end)
        val previous = pairOf.indexOf(e)
        pairOf(end) = e
        end =
          if e == start then
            -1
          else
            previous
      found

    end place

    val missing = exp.indices.filterNot(place).map(exp(_))
    val extra   = act.indices.filter(pairOf(_) < 0).map(act(_))
    Option.when(missing.nonEmpty || extra.nonEmpty)(
      s"Rows differ (in any order): ${missing.size} missing, ${extra.size} unexpected" +
        show("missing", missing) + show("unexpected", extra)
    )

  end difference

  private def show(label: String, rows: Seq[Any]): String =
    // In the order of their first appearance, by their text, as 1 and 1.0 are the same to Scala
    val counts = scala.collection.mutable.LinkedHashMap.empty[String, Int]
    rows.foreach { r =>
      val t = text(r)
      counts.update(t, counts.getOrElse(t, 0) + 1)
    }
    val counted = counts.toSeq
    val lines   = counted
      .take(MaxShownRows)
      .map { (r, n) =>
        val times =
          if n > 1 then
            s" (${n} times)"
          else
            ""
        s"\n${label}: ${r}${times}"
      }
    val more = counted.size - lines.size
    lines.mkString + (
      if more > 0 then
        s"\n${label}: ... ${more} more"
      else
        ""
    )

  private def text(v: Any): String =
    v match
      case s: Seq[?] =>
        val more =
          if s.size > MaxShownElements then
            s", ... ${s.size - MaxShownElements} more"
          else
            ""
        s.iterator.take(MaxShownElements).map(text).mkString("[", ", ", s"${more}]")
      case s: String =>
        s"'${shorten(s)}'"
      case other =>
        shorten(String.valueOf(other))

  private def shorten(s: String): String =
    if s.length > MaxShownChars then
      s"${s.take(MaxShownChars)}..."
    else
      s

end RowBags
