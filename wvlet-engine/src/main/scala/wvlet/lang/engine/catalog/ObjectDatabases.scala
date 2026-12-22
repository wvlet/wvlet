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
  * How a process reaches a database on an object store, without the credentials: another process
  * resolves them from its own environment (the AWS profile of this name, or the default chain)
  *
  * @param s3
  *   the region, endpoint, and addressing of an `s3://` database
  * @param profile
  *   the AWS profile whose credentials sign the requests
  * @param endpoint
  *   the service URL of a `gs://` or `az://` database (an Azure one names the account)
  */
case class StoreAccess(
    s3: S3Settings = S3Settings.default,
    profile: Option[String] = None,
    endpoint: Option[String] = None
):
  def withS3(s: S3Settings): StoreAccess   = copy(s3 = s)
  def withProfile(p: String): StoreAccess  = copy(profile = Some(p))
  def noProfile(): StoreAccess             = copy(profile = None)
  def withEndpoint(u: String): StoreAccess = copy(endpoint = Some(u))
  def noEndpoint(): StoreAccess            = copy(endpoint = None)

/** The database at the folder `root` of an object store, and how to reach it */
case class ObjectDatabase(root: String, access: StoreAccess)

/**
  * The object stores of the L-Store databases this process opened on S3, GCS, or Azure, by the URI
  * of each database's folder. Reads of a database's data files go through its store, so each
  * database uses the credentials and endpoint it was opened with, on any of the three services
  */
object ObjectDatabases:
  // Folder URIs ending with `/`, longest first
  private var roots = Vector.empty[(String, ObjectStore, StoreAccess)]

  private def folder(root: String): String = root.stripSuffix("/") + "/"

  /**
    * Reads of files under `root` (such as `s3://bucket/prefix/db`) go through `store`, which was
    * opened with `access`
    */
  def register(root: String, store: ObjectStore, access: StoreAccess): Unit = synchronized {
    val f = folder(root)
    roots = ((f, store, access) +: roots.filterNot(_._1 == f)).sortBy(-_._1.length)
  }

  /** The store of the database whose folder holds `path`, and the object's URI */
  def storeOf(path: String): Option[(ObjectStore, ObjectUri)] = synchronized(roots)
    .find((f, _, _) => path.startsWith(f))
    .map((_, s, _) => s -> ObjectUri.parse(path))

  /** The database whose folder holds `path` */
  def databaseOf(path: String): Option[ObjectDatabase] = synchronized(roots)
    .find((f, _, _) => path.startsWith(f))
    .map((f, _, a) => ObjectDatabase(f.stripSuffix("/"), a))

  /** Whether `path` is a file of a database registered here */
  def contains(path: String): Boolean = storeOf(path).isDefined

end ObjectDatabases
