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
package wvlet.lang.engine.catalog.hosted

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.IcebergRead
import wvlet.lang.engine.catalog.IcebergCheckedCommit
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.catalog.TableRead
import wvlet.lang.engine.vector.Schema
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergTableId

import scala.util.control.NonFatal

/**
  * What the query of a write read of the table `name` that it replaces, so that the write doesn't
  * drop what another writer committed since
  */
private[hosted] class IcebergRestReads(
    name: String,
    client: IcebergRestCatalog,
    id: IcebergTableId,
    requests: CatalogRequests,
    reads: Seq[TableRead]
):
  private val own: Seq[HostedRead] = IcebergRestReads.of(name, reads)

  private val replace = IcebergCheckedCommit(
    () => IcebergRead.changedMeanwhile(name),
    () => load(),
    now => own.forall(r => now.exists(_.file == r.metadata)),
    hasReads = own.nonEmpty
  )

  private def load(): Option[IcebergRead.Metadata] =
    try
      val t = requests.explained(s"load table ${name}")(client.loadTable(id))
      t.metadataLocation.map(IcebergRead.Metadata(_, Some(t.metadata)))
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
        None

  /**
    * Fail if the table has another metadata file than the one that the query read. During
    * [[commit]], after a race, only a change that the write may undo fails
    */
  def check(): Unit = replace.checkReads()

  /**
    * Commits the write with `run`, given the snapshot that a replace of [[replacedFiles]] must
    * find: up to `tries` times, as [[IcebergCheckedCommit.commit]] does. None for a write that
    * isn't made from the table's rows
    */
  def commit[A](tries: Int)(run: Option[Option[Long]] => A): A =
    if own.isEmpty then
      run(None)
    else
      replace.commit(tries)(s => run(Some(s)))

  /** The snapshot that a commit replacing every row must find, when it is made from the rows */
  def snapshot: Option[Option[Long]] = own.headOption.map(_.snapshotId)

  /**
    * The files that the write replaces, when it is made from the table's rows and keeps its
    * columns. [[check]] must follow, as the table may be a newer one
    */
  def replacedFiles(schema: Schema): Option[Seq[String]] =
    if own.isEmpty then
      None
    else
      requests.explained(s"read table ${name}") {
        val ds = client.dataset(id)
        try IcebergRead.replacedFiles(ds, schema)
        finally ds.close()
      }

  /**
    * An error of the commit that comes from a change of the table is a conflict, unless the change
    * may be this commit
    */
  def explaining[A](write: => A): A =
    try
      write
    catch
      case NonFatal(e) if !IcebergWriter.mayHaveLanded(e) =>
        try
          check()
        catch
          case c: WvletLangException if c.statusCode != StatusCode.COMMIT_CONFLICT =>
            e.addSuppressed(c)
        throw e

end IcebergRestReads

private[hosted] object IcebergRestReads:
  private def of(table: String, reads: Seq[TableRead]): Seq[HostedRead] = reads.collect {
    case r: HostedRead if r.table == table =>
      r
  }

  def isRead(table: String, reads: Seq[TableRead]): Boolean = of(table, reads).nonEmpty
