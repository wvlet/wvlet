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
package wvlet.lang.engine.incremental

import scala.collection.mutable

/**
  * The apply of a change by key, file by file: a delete removes the table's row of its key,
  * whatever its other columns hold, and inserts are added. The apply fails when a key is deleted
  * twice, a delete finds no row of its key, two inserts share a key, or an insert's key stays in
  * the table. Key values match by value, NULL matching NULL. The Lean model is
  * `formal/WvletFormal/Incremental/Keyed.lean` (`keyedApply`)
  *
  * @param keys
  *   The positions of the key columns in the rows
  * @param deletes
  *   Rows whose keys are deleted, one copy each
  * @param inserts
  *   Rows added
  */
class KeyedDeletes(keys: IndexedSeq[Int], deletes: Seq[ZSet.Row], inserts: Seq[ZSet.Row]):
  private def keyOf(r: ZSet.Row): ZSet.Row = ZSet.keyOf(keys.map(r(_)))

  private val pending  = mutable.LinkedHashSet.empty[ZSet.Row]
  private val inserted = mutable.HashSet.empty[ZSet.Row]
  private var problem  = Option.empty[String]

  private def fail(msg: String): Unit =
    if problem.isEmpty then
      problem = Some(msg)

  private def show(k: ZSet.Row): String = k
    .map(v =>
      if v == null then
        "null"
      else
        v
    )
    .mkString(", ")

  deletes.foreach { r =>
    val k = keyOf(r)
    if !pending.add(k) then
      fail(s"deletes key (${show(k)}) twice")
  }

  inserts.foreach { r =>
    val k = keyOf(r)
    if !inserted.add(k) then
      fail(s"inserts key (${show(k)}) twice")
  }

  private val deleted = mutable.HashSet.empty[ZSet.Row]

  /** The keys of the inserts that replace no deleted row */
  def newKeys: Set[Seq[Any]] = inserted.iterator.filterNot(pending.contains).toSet

  /** Whether the change itself repeats a deleted or inserted key, before reading any file */
  val repeated: Boolean = problem.nonEmpty

  /** The values of the key columns of the deletes and inserts, by key column */
  def keyValues: IndexedSeq[Seq[Any]] = keys
    .indices
    .map(i => (deletes.iterator ++ inserts.iterator).map(r => r(keys(i))).toSeq)

  /**
    * The positions of the rows of one file that stay after the deletes, or None when the file holds
    * no row of a deleted key
    */
  def deleteFrom(rows: IndexedSeq[ZSet.Row]): Option[IndexedSeq[Int]] =
    val kept    = IndexedSeq.newBuilder[Int]
    var removed = false
    var i       = 0
    while i < rows.size do
      val k = keyOf(rows(i))
      if pending.contains(k) then
        removed = true
        deleted += k
      else
        if inserted.contains(k) then
          fail(s"inserts key (${show(k)}) that the table already holds")
        kept += i
      i += 1
    Option.when(removed)(kept.result())

  /** Why the apply fails, once every file that may hold a deleted or inserted key was read */
  def failure: Option[String] = problem.orElse(
    pending.find(k => !deleted.contains(k)).map(k => s"deletes key (${show(k)}) that no row holds")
  )

end KeyedDeletes
