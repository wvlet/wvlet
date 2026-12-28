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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.vector.Schema

/** Where one distributed write puts its files and commits them (a folder, or a table) */
trait WriteTarget:
  /** The target's version now, which [[publish]] checks its commit against */
  def version(): Long

  /**
    * From now on, another coordinator of the same write may send its commit too. The target then
    * takes the write id once, whoever sends it, and answers [[PublishResult.Refused]] only when no
    * coordinator's commit can land later
    */
  def share(): Unit = ()

  /** Make `files` the target's rows, or add them, in one commit that records this write's id */
  def publish(base: Long, files: Seq[WrittenFile]): PublishResult

  /** Whether a commit of this write is in the target. False, too, when it can't be told */
  def landed(): Boolean

  /**
    * The files of this write, committed or not. It may list other files too, which are left alone
    */
  def files(): Seq[String]

  def delete(paths: Seq[String]): Unit

  /** Make the target ready for files, or fail before the query runs */
  def prepare(): Unit = ()

  /**
    * Whether another process can finish the write with a target made for the same write id: that
    * one tells whether the write landed, and the target takes it once. Asked when the query is
    * planned
    */
  def isResumable: Boolean = false

  /**
    * The durable query `query` computes the rows, and another process may finish the write with it.
    * Called before anything says so elsewhere
    */
  def resumableAs(query: String): Unit = ()

  /** What it writes to and how: another target for the same write must have the same */
  def targetId: String = ""

  /** Remove what is left of the write but its files, once its outcome is known */
  def close(): Unit = ()

end WriteTarget

/** A table, as the target of one write */
trait SinkTarget extends WriteTarget:
  /**
    * The sink of rows with the columns of `schema`, each read from the query's column at `sources`.
    * Files carry column ids, so they are for the table's columns as they are now
    */
  def sink(schema: Schema, sources: IndexedSeq[Int]): WriteSink

/** A table of a warehouse, as the target of one write */
trait TableTarget extends SinkTarget:
  /** The table with the committed write */
  def table: WarehouseTable

/** The target's answer to a commit */
enum PublishResult:
  case Committed

  /**
    * The commit isn't in the target and won't be: another writer's commit came first, or the target
    * can't take it. Only for an answer of the target; an error without one is [[Unknown]]
    */
  case Refused(error: wvlet.lang.api.WvletLangException)

  /**
    * This call failed before it could change the target. The commit that another coordinator of the
    * same write sends may still land
    */
  case NotSent(error: wvlet.lang.api.WvletLangException)

  /** No answer: the commit may be in the target or not */
  case Unknown(reason: String)
