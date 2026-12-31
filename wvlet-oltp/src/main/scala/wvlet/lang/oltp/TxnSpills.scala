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

/**
  * The writes that a transaction moved to files, as runs in key order. Sixteen runs of one size are
  * merged into the next size, so that few files are open and a read looks at few of them
  */
private[oltp] class TxnSpills:
  import TxnSpills.*

  // Newest first, so sizes only grow along the list
  private var runs = List.empty[Spill]

  def isEmpty: Boolean = runs.isEmpty

  /** Adds newer writes, in key order */
  def add(lsm: LsmStore, entries: Iterator[Versioned]): Unit =
    runs = Spill(0, lsm.writeTxnRun(entries, sync = false)) :: runs
    var same = runs.takeWhile(_.level == runs.head.level)
    while same.size >= FanIn do
      merge(lsm, same.size, same.head.level + 1, sync = false)
      same = runs.takeWhile(_.level == runs.head.level)

  private def merge(lsm: LsmStore, n: Int, level: Int, sync: Boolean): Unit =
    val (old, rest) = runs.splitAt(n)
    val merged      = lsm.writeTxnRun(LsmStore.mergeNewest(old.map(_.run.entries)), sync)
    runs = Spill(level, merged) :: rest
    old.foreach(_.drop())

  /** All writes with the newer `entries` as one synced run, which the caller holds from now on */
  def finish(lsm: LsmStore, entries: Iterator[Versioned]): FileRun =
    if entries.hasNext then
      runs = Spill(0, lsm.writeTxnRun(entries, sync = false)) :: runs
    // Also a single one, which isn't synced
    merge(lsm, runs.size, runs.last.level + 1, sync = true)
    val run = runs.head.run
    runs = Nil
    run

  /** The newest write of `key`, whose value is None for a delete */
  def get(key: Bytes): Option[Versioned] = runs
    .iterator
    .map(_.run.get(key, Long.MaxValue))
    .collectFirst { case Some(e) =>
      e
    }

  /** The writes in `range`, with those of the newer `entries` */
  def over(entries: Iterator[Versioned], range: KeyRange): Iterator[Versioned] =
    if runs.isEmpty then
      entries
    else
      LsmStore.mergeNewest(entries +: runs.map(_.run.scan(range.from, range.until, Long.MaxValue)))

  /** Deletes the files */
  def discard(): Unit =
    runs.foreach(_.drop())
    runs = Nil

end TxnSpills

private[oltp] object TxnSpills:
  private val FanIn = 16

  private case class Spill(level: Int, run: FileRun):
    def drop(): Unit =
      run.retire()
      run.release()
