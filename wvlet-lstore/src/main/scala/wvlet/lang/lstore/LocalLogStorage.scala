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

/**
  * A [[LogStorage]] in a local folder. `putIfAbsent` writes a temporary file, syncs it, and
  * hard-links it to its name, which fails when the name is taken; then it syncs the folder. A
  * reader therefore never sees a partial file.
  *
  * The JVM and Native share one implementation over java.nio.file; Node.js has its own over `fs`,
  * with the same files on disk. Browsers have none.
  */
object LocalLogStorage:
  /** Temporary files live here until they are linked or moved to their names */
  val tmpFolder = ".tmp"

  /** The storage in folder `root`, which is created on the first write */
  def apply(root: String): LogStorage = LocalLogStorageCompat.open(root)
