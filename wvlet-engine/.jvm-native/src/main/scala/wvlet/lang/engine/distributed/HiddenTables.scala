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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.LocalSnapshot
import wvlet.lang.engine.catalog.TableFolderMissing
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.runtime.SharedCTE
import wvlet.lang.engine.vector.*

import java.util.concurrent.ConcurrentHashMap

/**
  * The Iceberg tables whose folders workers of a cluster didn't see, by a metadata file of each.
  * Queries on them run on the local engine for a while instead of failing on the workers first
  */
final class HiddenTables:
  // Folders, with the time in milliseconds at which workers may be asked again
  private val until = ConcurrentHashMap[String, Long]()

  def add(metadataFile: String): Unit = until.put(
    HiddenTables.folderOf(metadataFile),
    System.currentTimeMillis() + HiddenTables.KeptMillis
  )

  def contains(metadataFile: String): Boolean =
    val folder = HiddenTables.folderOf(metadataFile)
    val t      = until.getOrDefault(folder, 0L)
    val hidden = System.currentTimeMillis() < t
    if !hidden && t > 0 then
      until.remove(folder, t)
    hidden

object HiddenTables:
  // As long as a worker's failures count against it
  private val KeptMillis: Long = ClusterCoordinator.StrikeKeptMillis

  val Reason: String = "workers don't see the folder of a table that the query reads"

  val Placement: String = s"the local engine: ${Reason}"

  // Of `<table>/metadata/<version>.metadata.json`
  private def folderOf(metadataFile: String): String = metadataFile.substring(
    0,
    math.max(0, metadataFile.lastIndexOf("/metadata/"))
  )

  /** The metadata files of the Iceberg tables on file systems that `plan` reads */
  def tablesOf(plan: RuntimePlan): Set[String] =
    val seen = java.util.IdentityHashMap[SharedCTE, java.lang.Boolean]()
    def loop(p: RuntimePlan): Set[String] =
      p match
        case s: RuntimePlan.Scan =>
          LocalSnapshot.metadataFileOf(s.source).toSet
        case RuntimePlan.CTERef(cte, _) =>
          if seen.put(cte, java.lang.Boolean.TRUE) == null then
            loop(cte.body)
          else
            Set.empty
        case _ =>
          p.children.iterator.flatMap(loop).toSet
    loop(plan)

end HiddenTables

/**
  * `first`, a query planned for a cluster. If its workers don't see a table before the first row is
  * returned and `moves` accepts that, the rows are those of `local`, the query planned again
  * without the cluster
  */
class MovableQuery(first: Operator, moves: TableFolderMissing => Boolean, local: () => Operator)
    extends Operator:
  private var current  = first
  private var returned = false

  def schema: Schema                        = first.schema
  override def name: String                 = first.name
  override def children: Seq[Operator]      = Seq(current)
  override def sharedInputs: Seq[Operator]  = first.sharedInputs
  override def explain(indent: Int): String = current.explain(indent)

  protected def nextBatch(): Batch =
    val b =
      try
        current.next()
      catch
        case e: TableFolderMissing if !returned && (current eq first) && moves(e) =>
          first.close()
          current = local()
          // The caller has the first plan's schema
          if current.schema.fields.map(_.noQualifier) != first.schema.fields.map(_.noQualifier) then
            throw StatusCode
              .QUERY_EXECUTION_FAILURE
              .newException(
                "The columns of a table changed while the query was reading it. Run the query again"
              )
          current.next()
    returned = true
    b

end MovableQuery

/** A [[MovableQuery]] that can write its rows on the workers */
class MovableWrite(
    first: WritingOperator,
    moves: TableFolderMissing => Boolean,
    local: () => Operator
) extends MovableQuery(first, moves, local)
    with WritingOperator:
  override def writePlacement: Option[String] = first.writePlacement

  def writeRows(sink: WriteSink, commit: WriteCommit): Unit =
    try
      first.writeRows(sink, commit)
    catch
      case e: TableFolderMissing if moves(e) =>
        throw WriteFolderMissing(HiddenTables.Reason, readsHere = true)

end MovableWrite
