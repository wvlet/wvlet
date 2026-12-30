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
package wvlet.lang.server.auth

import wvlet.lang.api.StatusCode
import wvlet.lang.server.PrivateFile
import wvlet.uni.json.JSON
import wvlet.uni.weaver.Weaver

import java.nio.file.Files
import java.nio.file.Path
import scala.util.control.NonFatal

/**
  * An API token as it is stored: never its secret, only the SHA-256 of the whole token
  *
  * @param user
  *   who the token acts as
  * @param isService
  *   whether `user` is a service account of `org`, which only tokens can act as
  * @param byKey
  *   whether an operator's API key made it, so that it lives as long as the user has a key
  */
case class TokenRecord(
    id: String,
    sha256: String,
    name: String,
    user: String,
    org: Option[String] = None,
    isService: Boolean = false,
    byKey: Boolean = false,
    createdBy: String,
    createdAtMillis: Long,
    expiresAtMillis: Long,
    lastUsedAtMillis: Option[Long] = None,
    revokedAtMillis: Option[Long] = None,
    revokedBy: Option[String] = None
)

/**
  * What the identity provider last told about a user, in a sign-in token they sent
  *
  * @param issuedAtMillis
  *   when the provider made that token. An older one tells nothing new
  */
case class SeenUser(
    user: String,
    org: Option[String] = None,
    groups: Seq[String] = Nil,
    seenAtMillis: Long,
    issuedAtMillis: Long
)

/** All that a [[TokenStore]] holds */
case class TokenData(
    formatVersion: Int = TokenStore.FormatVersion,
    tokens: Seq[TokenRecord] = Nil,
    users: Seq[SeenUser] = Nil
)

/**
  * Keeps [[TokenData]]. One server owns a store, reads it once at its start, and writes it on every
  * change. [[save]] returns only when the data would survive a crash, since a revocation that is
  * lost would let the token in again
  */
trait TokenStore:
  /** What was saved last, or empty for a new store. Fails if there is data that can't be read */
  def load(): TokenData
  def save(data: TokenData): Unit

object TokenStore:
  val FormatVersion: Int = 1

/** A [[TokenStore]] in one JSON file that only the server's user can read */
class FileTokenStore(file: Path) extends TokenStore:
  private val weaver = Weaver.of[TokenData]

  override def load(): TokenData =
    if !Files.exists(file) then
      // A link that leads nowhere, or a folder that can't be looked into, isn't a new store
      if !Files.notExists(file) || Files.isSymbolicLink(file) then
        throw unreadable("it can't be looked up", null)
      TokenData()
    else
      val data =
        try
          weaver.fromJSONValue(JSON.parse(Files.readString(file)))
        catch
          case NonFatal(e) =>
            throw unreadable(e.toString, e)
      if data.formatVersion != TokenStore.FormatVersion then
        throw unreadable(s"its format version ${data.formatVersion} is unknown", null)
      data

  private def unreadable(why: String, cause: Throwable) = StatusCode
    .INVALID_ARGUMENT
    .newException(
      s"The API tokens in ${file} can't be read: ${why}. Without them, the server would forget " +
        "which tokens were revoked. Put back a copy, or delete the file to make every token invalid",
      cause
    )

  override def save(data: TokenData): Unit = PrivateFile.replace(file, weaver.toJson(data))

end FileTokenStore
