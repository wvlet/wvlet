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

import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource

/**
  * The Parquet and L-Store sources a worker's tasks of one query read, opened once per query and
  * descriptor and shared by those tasks (`distributed_shared_task_sources`). The first task to read
  * a source lists its folder, and reads the footers it needs, while the query's other tasks wait
  * for it. A source is shared only within a query, so a later query lists its files again, as each
  * task did before; [[drop]] forgets a query's sources when it ends. At most `maxEntries` sources
  * are kept, evicting the least recently used; an evicted source isn't closed, since a running task
  * may still read it. With `sharedPlanning` (`distributed_shared_scan_splits`), a shared folder
  * also selects each scan's row groups once for the query's tasks, reading the files' footers in
  * parallel. With `parallelFooters` (`parallel_folder_footers`), a folder reads its files' footers
  * in parallel as it opens
  */
private[distributed] final class SharedSources(
    maxEntries: Int = SharedSources.MaxEntries,
    sharedPlanning: Boolean = false,
    parallelFooters: Boolean = false
):
  private final class Entry(d: SourceDescriptor.Files):
    lazy val source: TableSource = SourceDescriptor.openListed(d, sharedPlanning, parallelFooters)

  // Access-ordered, so that the eldest entry is the least recently used
  private val entries =
    new java.util.LinkedHashMap[(String, SourceDescriptor.Files), Entry](16, 0.75f, true):
      override def removeEldestEntry(
          e: java.util.Map.Entry[(String, SourceDescriptor.Files), Entry]
      ): Boolean = size() > maxEntries

  /** The source of `d` shared by the tasks of `query`, opened on first use */
  def open(query: String, d: SourceDescriptor.Files): TableSource =
    val e = entries.synchronized {
      val key = (query, d)
      var e   = entries.get(key)
      if e == null then
        e = Entry(d)
        entries.put(key, e)
      e
    }
    e.source

  /** Forget the sources of `query` */
  def drop(query: String): Unit = entries.synchronized {
    entries.keySet().removeIf(_._1 == query)
  }

end SharedSources

object SharedSources:
  /** Up to how many sources a worker keeps */
  val MaxEntries: Int = 64
