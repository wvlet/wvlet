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

import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri

/**
  * The object stores of the L-Store databases this process opened on S3, GCS, or Azure, by the URI
  * of each database's folder. Reads of a database's data files go through its store, so each
  * database uses the credentials and endpoint it was opened with, on any of the three services
  */
object ObjectDatabases:
  // Folder URIs ending with `/`, longest first
  private var roots = Vector.empty[(String, ObjectStore)]

  private def folder(root: String): String = root.stripSuffix("/") + "/"

  /** Reads of files under `root` (such as `s3://bucket/prefix/db`) go through `store` */
  def register(root: String, store: ObjectStore): Unit = synchronized {
    val f = folder(root)
    roots = ((f -> store) +: roots.filterNot(_._1 == f)).sortBy(-_._1.length)
  }

  /** The store of the database whose folder holds `path`, and the object's URI */
  def storeOf(path: String): Option[(ObjectStore, ObjectUri)] = synchronized(roots)
    .find((f, _) => path.startsWith(f))
    .map((_, s) => s -> ObjectUri.parse(path))

  /** Whether `path` is a file of a database registered here */
  def contains(path: String): Boolean = storeOf(path).isDefined

end ObjectDatabases
