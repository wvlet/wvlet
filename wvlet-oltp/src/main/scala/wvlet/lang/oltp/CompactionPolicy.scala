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
package wvlet.lang.oltp

import wvlet.lang.api.StatusCode

/**
  * Picks the neighbouring runs of an LSM to merge into one, so that a row is rewritten a few times
  * while the database grows, instead of each time some memtables were flushed.
  *
  * Runs belong to size levels, each `mergeWidth` times larger than the one below. `mergeWidth` runs
  * of one level are merged, with the smaller ones between them, into about one of the next level.
  * Once the runs newer than the oldest one reach `maxNewerRatio` of its bytes or of its entries,
  * all are merged, which reclaims the space of overwritten and deleted rows. Entries count too,
  * since a delete takes few bytes but may hide a large row.
  */
case class CompactionPolicy(mergeWidth: Int = 4, maxNewerRatio: Double = 0.5):
  if mergeWidth < 2 then
    throw StatusCode
      .INVALID_ARGUMENT
      .newException(s"mergeWidth must be at least 2, but is ${mergeWidth}")

  /** The runs to merge next, as indexes into `runs` (newest first), if any */
  def pick(runs: IndexedSeq[CompactionPolicy.RunSize]): Option[Range] =
    def tooMuchNewer(size: CompactionPolicy.RunSize => Long): Boolean =
      runs.init.map(size).sum >= size(runs.last) * maxNewerRatio
    if runs.size < 2 then
      None
    else if tooMuchNewer(_.bytes) || tooMuchNewer(_.entries) then
      Some(runs.indices)
    else
      val levels = runs.map(r => level(r.bytes))
      levels.distinct.sorted.iterator.flatMap(pickLevel(levels, _)).nextOption()

  private def pickLevel(levels: IndexedSeq[Int], level: Int): Option[Range] =
    var from  = 0
    var found = Option.empty[Range]
    while found.isEmpty && from < levels.size do
      val end   = levels.indexWhere(_ > level, from)
      val until =
        if end < 0 then
          levels.size
        else
          end
      if levels.slice(from, until).count(_ == level) >= mergeWidth then
        found = Some(from until until)
      from = until + 1
    found

  private def level(size: Long): Int =
    var n    = 0
    var rest = size / mergeWidth
    while rest > 0 do
      n += 1
      rest /= mergeWidth
    n

end CompactionPolicy

object CompactionPolicy:
  /** The size of a run, with its deletes among the entries */
  case class RunSize(bytes: Long, entries: Long)
