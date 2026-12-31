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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableRead
import wvlet.lang.engine.catalog.WarehouseTable
import wvlet.lang.engine.distributed.*
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.CommitResult

/**
  * A write of the rows of table `key`, with the columns of `schema`: added to it when `append`, or
  * else all of its rows, with `properties` set. With `mustBeNew`, it only creates the table
  */
private[lstore] case class LogTableWrite(
    key: String,
    schema: Schema,
    append: Boolean,
    properties: Map[String, String],
    mustBeNew: Boolean = false
)

/**
  * Where the files of a write go: their folder in the database, and the table's column id and type
  * of each of their columns
  */
private[lstore] case class LogTableLayout(folder: String, columns: IndexedSeq[(Int, String)])

/**
  * An L-Store table that the tasks of a query write files to, committed as the one transaction
  * `writeId`, or that of `request` when given (`design/distributed.md`, L-Store tables). The files
  * are named by `writeId`, which differs between the attempts of a request. `reads` gives the table
  * versions the query read, once it ran
  */
class LogTableTarget(
    warehouse: LogWarehouse,
    key: String,
    writeId: String,
    append: Boolean,
    properties: Map[String, String] = Map.empty,
    mustBeNew: Boolean = false,
    reads: () => Seq[TableRead] = () => Nil,
    request: Option[String] = None
) extends TableTarget:
  private val catalog                                          = warehouse.catalog
  private var planned: Option[(LogTableWrite, LogTableLayout)] = None
  private var sent                                             = false
  // Whether `staging/<writeId>` may still exist: a commit without an answer keeps it
  private var recorded  = false
  private var committed = Option.empty[Long]

  def sink(schema: Schema, sources: IndexedSeq[Int]): WriteSink =
    val write       = LogTableWrite(key, schema, append, properties, mustBeNew)
    val (layout, _) = warehouse.stageWrite(StagedChanges.trial(catalog, writeId), write)
    planned = Some((write, layout))
    // The files get the table's column order, as reads without column maps need
    val order = LogWarehouse.tableOrder(layout.columns.map(c => Some(c._1)))
    WriteSink(
      layout.folder,
      Schema(order.map(schema.fields)),
      order.map(sources),
      database = Some(
        DatabaseSink(
          SourceDescriptor.absolute(warehouse.root),
          ObjectDatabases
            .databaseOf(s"${warehouse.root}/${layout.folder}")
            .map(LogDatabases.resolved),
          order.map(layout.columns(_)._1)
        )
      )
    )

  def version(): Long = catalog.head

  // The log takes the transaction `writeId` once. A replace that read the table is checked from the
  // version it read, which only this process knows
  override def isResumable: Boolean = request.isEmpty && (append || !warehouse.isRead(key, reads()))

  // A new table's folder doesn't tell its name
  override def targetId: String =
    s"table ${key} of ${catalog.protocol.id}/${catalog.branch}, append=${append}, new=${mustBeNew}"

  def publish(base: Long, files: Seq[WrittenFile]): PublishResult =
    if sent then
      // The first request may still land, and a second one would then add the files twice
      PublishResult.Unknown(s"transaction ${writeId} isn't in the log yet")
    else
      val tx = StagedChanges.at(catalog, writeId, base, request)
      try
        val (write, layout) = planned.get
        val (now, addFiles) = warehouse.stageWrite(tx, write, reads())
        if now != layout then
          throw StatusCode
            .COMMIT_CONFLICT
            .newException(
              s"Cannot commit the change of table ${key}: the table was replaced or its columns changed while the query ran"
            )
        tx.keepFooters(files, FooterIndex.MinBytes)
        addFiles(files.map(f => DataFile(f.path, f.rows, f.bytes, f.stats, f.checksum)))
        sent = true
        recorded = true
        tx.commit() match
          case CommitResult.Committed(seq) =>
            landedAt(seq)
            recorded = false
            PublishResult.Committed
          case CommitResult.Conflict(reason) =>
            recorded = false
            PublishResult.Refused(
              StatusCode
                .COMMIT_CONFLICT
                .newException(s"Cannot commit the change of table ${key}: ${reason}")
            )
          case CommitResult.Unknown(_, _) =>
            PublishResult.Unknown(s"transaction ${writeId} may not have landed")
      catch
        case e: Throwable if !sent =>
          tx.discard()
          e match
            case w: WvletLangException =>
              PublishResult.Refused(w)
            case other =>
              throw other
      end try

  def landed(): Boolean =
    request
      .fold(catalog.latest.commit(writeId).map(_.seq))(catalog.committedRequest)
      .foreach(landedAt)
    committed.isDefined

  // By this attempt, or by another one of the request, whose files the table then has
  private def landedAt(seq: Long): Unit =
    committed = Some(seq)
    if request.isDefined then
      LogWarehouse.closeRequest()

  override def close(): Unit =
    if recorded then
      catalog.storage.delete(StagedChanges.stagingPath(writeId))
      recorded = false

  def files(): Seq[String] = planned
    .toSeq
    .flatMap((_, l) => catalog.database.list(s"${l.folder}/${writeId}-", limit = Int.MaxValue))

  def delete(paths: Seq[String]): Unit = catalog.database.deleteAll(paths)

  def table: WarehouseTable = warehouse.tableAfter(key, committed.get)

end LogTableTarget
