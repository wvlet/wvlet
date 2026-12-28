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
import wvlet.lang.engine.distributed.PublishResult
import wvlet.uni.cloud.iceberg.IcebergCommitId
import wvlet.uni.cloud.iceberg.IcebergCommitUncertain
import wvlet.uni.cloud.iceberg.IcebergDataFile
import wvlet.uni.cloud.iceberg.IcebergFileCommit
import wvlet.uni.cloud.parquet.ParquetException

/**
  * How the coordinators of one write commit it to an Iceberg table once (`design/distributed.md`,
  * Iceberg tables)
  *
  * @param find
  *   the snapshot of a commit in the table as it is now, if there is one
  */
private[catalog] class IcebergWriteId(writeId: String, find: IcebergCommitId => Option[Long]):
  import IcebergWriteId.*

  // Of the commit, once another coordinator may send it too
  private var isShared = false
  private var id       = Option.empty[IcebergCommitId]

  def share(): Unit = isShared = true

  /**
    * Publish with `send`, unless the commit is in the table `uuid` already, which had `sequence` as
    * its last sequence number when publishing was decided. No uuid: the write creates the table
    */
  def publish(uuid: Option[String], sequence: Long)(send: => Unit): PublishResult =
    if isShared then
      id = Some(IcebergCommitId(Property, writeId, uuid, sequence))
    try
      if !id.exists(isThere) then
        send
      PublishResult.Committed
    catch
      case e: IcebergCommitUncertain =>
        PublishResult.Unknown(e.getMessage)

  /** The answer to a commit that failed with `e` and isn't in the table */
  def refused(e: WvletLangException): PublishResult =
    if isShared then
      // Another coordinator may find a table that takes the files again, such as after a rename
      PublishResult.NotSent(e)
    else
      PublishResult.Refused(e)

  def commit(c: IcebergFileCommit, files: Seq[IcebergDataFile]): Unit =
    id match
      case Some(i) =>
        c.commit(files, i)
      case None =>
        c.commit(files)

  /** Whether the commit that `sending` sent, or one of another coordinator, is in the table */
  def landed(sending: Option[IcebergFileCommit]): Boolean =
    try
      sending.exists(_.landed().isDefined) ||
        isThere(id.getOrElse(IcebergCommitId(Property, writeId)))
    catch
      case _: IcebergCommitUncertain =>
        false

  // A table made again under the name doesn't have it, and refuses the commit when it is sent
  private def isThere(i: IcebergCommitId): Boolean =
    try
      find(i).isDefined
    catch
      case e: IcebergCommitUncertain =>
        throw e
      case _: ParquetException =>
        false

end IcebergWriteId

private[engine] object IcebergWriteId:
  /** The property of a snapshot's summary that holds the write id. Other engines see it */
  val Property = "wvlet.write-id"

  /** Whether the stored files `there` have all of those to commit */
  private[catalog] def hasAll(there: Seq[String], files: Seq[IcebergDataFile]): Boolean =
    val stored = there.toSet
    files.forall(f => stored.contains(f.path))
