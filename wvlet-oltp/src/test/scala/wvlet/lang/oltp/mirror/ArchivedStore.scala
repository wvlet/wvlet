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
package wvlet.lang.oltp.mirror

import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.oltp.LogArchive
import wvlet.lang.oltp.LogNode
import wvlet.lang.oltp.LsmStore
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.OltpTestDirs
import wvlet.lang.oltp.ReplicatedCommitLog
import wvlet.uni.cloud.storage.ObjectUri

import scala.collection.mutable

/**
  * An OLTP store over a log replicated on three nodes, whose truncated versions go to an archive in
  * memory, one segment per version, so a test can take any archived version away
  */
class ArchivedStore(prefix: String) extends AutoCloseable:
  private val dir         = OltpTestDirs.newDir(prefix)
  private val objects     = MemoryObjectStore()
  private val archiveRoot = ObjectUri("test", "oltp")
  private val nodes       = (0 until 3).map(i => LogNode(i, dir / s"node-${i}"))
  private val segments    = mutable.Map.empty[Long, (ObjectUri, Array[Byte])]

  val log: ReplicatedCommitLog = ReplicatedCommitLog.open(
    nodes,
    LogArchive(objects, archiveRoot),
    "writer",
    timeoutMillis = 5000
  )

  val store: OltpStore = OltpStore(OltpConfig(), log, LsmStore.inMemory())

  /** The last version the log's archive took; the nodes hold only the versions after it */
  def archived: Long = log.writer.archived

  /** Truncates the log through version `v`, archiving each version as its own segment */
  def archiveThrough(v: Long): Unit =
    while archived < v do
      log.truncateBefore(archived + 2)
    objects
      .list(archiveRoot.resolve("segments/"), recursive = true)
      .foreach { i =>
        val first = i.uri.key.split('/').last.toLong
        segments.getOrElseUpdate(first, i.uri -> objects.get(i.uri))
      }

  /** Leaves in the archive only the segments of the versions `keep` selects */
  def keepArchived(keep: Long => Boolean): Unit = segments.foreach { case (v, (uri, bytes)) =>
    if keep(v) then
      objects.putIfAbsent(uri, bytes)
    else
      objects.delete(uri)
  }

  override def close(): Unit =
    store.close()
    nodes.foreach(_.close())

end ArchivedStore
