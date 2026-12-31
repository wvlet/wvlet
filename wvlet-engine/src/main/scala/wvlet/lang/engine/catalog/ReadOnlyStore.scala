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

import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectOutputStream
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.http.HttpMethod
import wvlet.uni.rx.Rx

/** An object store that refuses every write */
private[catalog] trait ReadOnlyStore extends ObjectStore:
  private def sync[A](a: => A): Rx[A] = Rx.single(()).map(_ => a)

  override def headAsync(uri: ObjectUri): Rx[Option[ObjectInfo]] = sync(head(uri))
  override def getAsync(uri: ObjectUri): Rx[Array[Byte]]         = sync(get(uri))
  override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long): Rx[Array[Byte]] = sync(
    getRange(uri, offset, length)
  )

  override def listAsync(uri: ObjectUri, recursive: Boolean): Rx[Seq[ObjectInfo]] = sync(
    list(uri, recursive)
  )

  private def readOnly: Nothing =
    throw UnsupportedOperationException(
      s"Writing to remote paths is not supported by the wvlet engine yet"
    )

  override def put(uri: ObjectUri, content: Array[Byte], contentType: String): Unit = readOnly
  override def putAsync(uri: ObjectUri, content: Array[Byte], contentType: String): Rx[Unit] =
    readOnly

  override def putIfAbsent(
      uri: ObjectUri,
      content: Array[Byte],
      contentType: String
  ): Option[String] = readOnly

  override def putIfAbsentAsync(
      uri: ObjectUri,
      content: Array[Byte],
      contentType: String
  ): Rx[Option[String]] = readOnly

  override def putIfMatch(
      uri: ObjectUri,
      content: Array[Byte],
      version: String,
      contentType: String
  ): Option[String] = readOnly

  override def putIfMatchAsync(
      uri: ObjectUri,
      content: Array[Byte],
      version: String,
      contentType: String
  ): Rx[Option[String]] = readOnly

  override def delete(uri: ObjectUri): Unit                                             = readOnly
  override def deleteAsync(uri: ObjectUri): Rx[Unit]                                    = readOnly
  override def newOutputStream(uri: ObjectUri, contentType: String): ObjectOutputStream = readOnly

  override def presign(uri: ObjectUri, method: HttpMethod, expiresSeconds: Long): String = readOnly

end ReadOnlyStore
