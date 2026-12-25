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
package wvlet.lang.engine.catalog

import wvlet.lang.api.WvletLangException
import wvlet.uni.cloud.iceberg.IcebergSnapshotConflict

/**
  * The commit of a write that replaces files of an Iceberg table with rows made from them. uni puts
  * a commit that loses a race on top of any newer snapshot, also one that deletes rows of the
  * replaced files. So each try expects the snapshot that the last check saw, and a newer one is
  * checked before the next try
  *
  * @param load
  *   the table's metadata now, or None when there is no table
  * @param isUnchanged
  *   whether the table is still as the write read it, before the first try
  * @param hasReads
  *   whether the rows were made from the table's
  * @param listings
  *   the states that the replaced files were listed at
  */
private[catalog] class IcebergReplace(
    conflict: () => WvletLangException,
    load: () => Option[IcebergRead.Metadata],
    isUnchanged: Option[IcebergRead.Metadata] => Boolean,
    hasReads: Boolean,
    listings: Seq[IcebergListing] = Nil
):
  private var last  = Option.empty[IcebergRead.Metadata]
  private var raced = false

  /**
    * Fail if the commit of another writer may be undone by this one. After a race, rows that others
    * only added are fine, as they stay. Returns the snapshot that the commit must find
    */
  def check(): Option[Long] =
    val now  = load()
    val isOk =
      if raced then
        now.exists(m => last.forall(l => m.state.hasColumnsOf(l.state) && m.keepsRowsOf(l)))
      else
        isUnchanged(now)
    if !isOk || !listings.forall(l => now.exists(_.keepsRowsOf(l))) then
      throw conflict()
    last = now
    now.flatMap(_.state.currentSnapshot)

  /** [[check]], unless the write is made from no rows of the table, so that any change is fine */
  def checkReads(): Unit =
    if hasReads then
      check()

  /**
    * Runs `run`, whose commit expects the given snapshot, up to `tries` times. uni throws an
    * [[IcebergSnapshotConflict]] only when the commit didn't land. One that expects another
    * snapshot than the given one can't succeed later
    */
  def commit[A](tries: Int)(run: Option[Long] => A): A =
    val snapshot = check()
    try
      run(snapshot)
    catch
      case e: IcebergSnapshotConflict if tries > 1 && e.expected == snapshot =>
        raced = true
        commit(tries - 1)(run)

end IcebergReplace

private[catalog] object IcebergReplace:
  /** Tries of a commit of files that are already written, each with a few small requests */
  val MaxCommits = 10

  /** Tries of a commit that writes its files again each time */
  val MaxRewrites = 4
