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
package wvlet.lang.lstore

import scala.collection.immutable.TreeMap

/** A [[LogStorage]] in memory, on every platform. It backs most tests */
class MemoryLogStorage extends LogStorage:
  private var entries = TreeMap.empty[String, Array[Byte]]
  // When each entry was last written
  private var times = Map.empty[String, Long]

  override def read(path: String): Option[Array[Byte]] =
    LogStorage.checkPath(path)
    synchronized(entries.get(path)).map(_.clone())

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    LogStorage.checkPath(path)
    val copy = bytes.clone()
    synchronized {
      if entries.contains(path) then
        false
      else
        entries = entries.updated(path, copy)
        times = times.updated(path, System.currentTimeMillis())
        true
    }

  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] =
    LogStorage.checkPrefix(prefix)
    val snapshot = synchronized(entries)
    val from     = after.filter(_ >= prefix).getOrElse(prefix)
    snapshot
      .keysIteratorFrom(from)
      .filter(k => !after.contains(k))
      .takeWhile(_.startsWith(prefix))
      .take(limit)
      .toSeq

  override def put(path: String, bytes: Array[Byte]): Unit =
    LogStorage.checkPath(path)
    val copy = bytes.clone()
    synchronized {
      entries = entries.updated(path, copy)
      times = times.updated(path, System.currentTimeMillis())
    }

  override def delete(path: String): Unit =
    LogStorage.checkPath(path)
    synchronized {
      entries = entries - path
      times = times - path
    }

  override def info(path: String): Option[LogFileInfo] =
    LogStorage.checkPath(path)
    synchronized(entries.get(path).map(b => LogFileInfo(b.length.toLong, times(path))))

end MemoryLogStorage
