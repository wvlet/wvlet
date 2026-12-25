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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.uni.cloud.parquet.ByteSource

/**
  * Objects on S3 that an L-Store table reads outside its database, checked against the process's
  * remote access policy
  */
private[engine] object ExternalObjects:
  private def locationOf(path: String): RemoteLocation =
    val loc = RemoteLocation.parse(path)
    if loc.scheme != "s3" then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"An L-Store table reads local files and s3:// objects outside it: ${path}")
    RemoteAccess.check(loc)

  /** The current version of the object at `path` */
  def open(path: String, s3: S3Settings): ByteSource = RemoteFiles
    .openDataFile(locationOf(path), s3)
    .source()

  /** The paths of the objects directly under `folder` */
  def list(folder: String, s3: S3Settings): Seq[String] = RemoteS3.list(
    locationOf(s"${folder}/"),
    s3
  )

end ExternalObjects
