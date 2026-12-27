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

/**
  * Values kept by key, each describing `chunksOf` column chunks of Parquet footers (row groups
  * times columns, about the parsed footers' size). [[put]] evicts the least recently used values
  * over its limits, but never the one it adds
  */
private[catalog] final class FooterLru[K, V](chunksOf: V => Long):
  // Access-ordered, so that the eldest entry is the least recently used
  private val entries = java.util.LinkedHashMap[K, V](16, 0.75f, true)
  private var chunks  = 0L

  /** The column chunks that the kept values describe */
  def keptChunks: Long = synchronized(chunks)

  def get(key: K): Option[V] = synchronized(Option(entries.get(key)))

  def contains(key: K): Boolean = synchronized(entries.containsKey(key))

  def put(key: K, value: V, maxEntries: Int, maxChunks: Long): Unit = synchronized {
    Option(entries.put(key, value)).foreach(old => chunks -= chunksOf(old))
    chunks += chunksOf(value)
    val it = entries.entrySet().iterator()
    while (entries.size() > maxEntries || chunks > maxChunks) && it.hasNext do
      val eldest = it.next()
      if eldest.getKey != key then
        chunks -= chunksOf(eldest.getValue)
        it.remove()
  }

  def remove(key: K): Unit = synchronized {
    Option(entries.remove(key)).foreach(old => chunks -= chunksOf(old))
  }

  def clear(): Unit = synchronized {
    entries.clear()
    chunks = 0
  }

end FooterLru
