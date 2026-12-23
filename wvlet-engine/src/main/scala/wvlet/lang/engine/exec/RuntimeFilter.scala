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
package wvlet.lang.engine.exec

import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetFilter

/**
  * A row-group filter that a hash join's build gives a scan on its probe side: the [min, max] range
  * of the non-NULL values of build key `key`, over the scan column `column`. A probe row outside
  * the range has no match, and only joins that drop unmatched probe rows (on every operator between
  * the scan and the join) get one, so the scan may skip such rows. The build sets the filter once
  * built, before the probe side starts reading; a scan that starts earlier reads without it.
  *
  * With `rows` (`row_join_filters`), the build also sets a [[RowKeyFilter]] over its keys, which
  * the scan applies to every row it reads, from the first batch read after the build is done.
  *
  * `range(min, max)` translates the range of integer key values (epoch days for dates, micros for
  * timestamps) into the scan's filter, or None when it can't be expressed.
  *
  * String keys have no range: the build sets only [[stringKeys]], which a remote scan lists in its
  * query (`remote_string_key_filters`).
  */
final class RuntimeFilter(
    val key: Int,
    val column: String,
    range: (Long, Long) => Option[ParquetFilter],
    val rows: Boolean = false
):
  @volatile
  private var current: Option[ParquetFilter] = None

  @volatile
  private var perRow: RowKeyFilter = null

  /** The per-row filter, once the build has set it (null otherwise) */
  def rowFilter: RowKeyFilter = perRow

  /** The filter, once the build has set it */
  def filter: Option[ParquetFilter] = current

  @volatile
  private var bounds: Option[(Long, Long)] = None

  /** The [min, max] range of the non-NULL build keys, once the build has set it */
  def keyRange: Option[(Long, Long)] = bounds

  @volatile
  private var strings: Option[IndexedSeq[String]] = None

  /**
    * The distinct string build keys in ascending order, once the build has set them, when there are
    * at most [[wvlet.lang.engine.catalog.KeyFilter.MaxKeys]] of them within
    * [[wvlet.lang.engine.catalog.KeyFilter.MaxStringBytes]]
    */
  def stringKeys: Option[IndexedSeq[String]] = strings

  /** Set the filter from the build keys at rows `rows(0 until n)`, which are all non-NULL */
  def set(keys: Vec, rows: Array[Int], n: Int): Unit = RuntimeFilter.setAll(
    Seq(this),
    keys,
    rows,
    n,
    TaskRunner.Sequential
  )

  /** Set the range filter and, with `rows`, the per-row filter `perRow` */
  private[exec] def set(bounds: (Long, Long), perRow: => Option[RowKeyFilter]): Unit =
    setRange(bounds)
    if rows then
      perRow.foreach(this.perRow = _)

  /** Drop the per-row filter, once no scan of its probe side reads on; the range stays */
  private[exec] def dropRowFilter(): Unit = perRow = null

  /** Set the filter from the [min, max] range of the non-NULL build keys */
  def setRange(bounds: (Long, Long)): Unit =
    current = range(bounds._1, bounds._2)
    this.bounds = Some(bounds)

  override def toString: String = column

end RuntimeFilter

object RuntimeFilter:
  /**
    * Set the filters of one build key `keys` (at rows `rows(0 until n)`, all non-NULL), computing
    * its range and its per-row filter once for all of them (a probe-side UNION ALL gives each input
    * scan its own filter). `largeBitmaps`: see [[RowKeyFilter.of]]. A build past
    * [[RowKeyFilter.MaxKeys]] rows without a bitmap gets a [[RowKeyFilter.largeBloom]] when
    * `reserveBloom` counts its bytes; null for the range alone
    */
  def setAll(
      filters: Seq[RuntimeFilter],
      keys: Vec,
      rows: Array[Int],
      n: Int,
      runner: TaskRunner,
      largeBitmaps: Boolean = false,
      reserveBloom: Long => Boolean = null
  ): Unit =
    keys match
      case s: StrVec =>
        val set = distinctStrings(s, rows, n)
        filters.foreach(_.strings = set)
      case _ =>
        JoinBuildSteps
          .keyRange(keys, rows, n, runner)
          .foreach { bounds =>
            val (lo, hi)    = bounds
            lazy val perRow =
              RowKeyFilter.of(keys, rows, n, lo, hi, largeBitmaps) match
                case Some(f) if f.kind == RowKeyFilter.Kind.Range && reserveBloom != null =>
                  RowKeyFilter
                    .largeBloom(keys, rows, n, lo, hi, runner, reserveBloom)
                    .orElse(Some(f))
                case f =>
                  f
            filters.foreach(_.set(bounds, perRow))
          }

  /**
    * The distinct strings at rows `rows(0 until n)` of `keys` in ascending order, when none is NULL
    * (a build whose NULL keys match NULLs) and they are at most `KeyFilter.MaxKeys` within
    * `KeyFilter.MaxStringBytes` of quoted text; None otherwise, or for no rows
    */
  private[engine] def distinctStrings(
      keys: StrVec,
      rows: Array[Int],
      n: Int
  ): Option[IndexedSeq[String]] =
    import wvlet.lang.engine.catalog.KeyFilter
    if n == 0 then
      return None
    val seen  = scala.collection.mutable.HashSet.empty[String]
    var bytes = 0L
    var i     = 0
    while i < n do
      val v = keys.str(rows(i))
      if v == null then
        return None
      if seen.add(v) then
        // Quotes, a comma, and a space around each key
        bytes += utf8Length(v) + 4
        if seen.size > KeyFilter.MaxKeys || bytes > KeyFilter.MaxStringBytes then
          return None
      i += 1
    Some(seen.toArray.sorted.toIndexedSeq)

  /**
    * The UTF-8 length of `s` as a SQL literal: a lone surrogate counts as the 3 bytes of its
    * replacement, and `'` and `\` twice, as a dialect may double them
    */
  private def utf8Length(s: String): Long =
    var len = 0L
    var i   = 0
    while i < s.length do
      val c = s.charAt(i)
      if c == '\'' || c == '\\' then
        len += 2
      else if c < 0x80 then
        len += 1
      else if c < 0x800 then
        len += 2
      else if Character.isHighSurrogate(c) && i + 1 < s.length &&
        Character.isLowSurrogate(s.charAt(i + 1))
      then
        len += 4
        i += 1
      else
        len += 3
      i += 1
    len

end RuntimeFilter
