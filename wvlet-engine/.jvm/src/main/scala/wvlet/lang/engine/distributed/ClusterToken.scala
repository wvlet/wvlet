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

import wvlet.lang.api.StatusCode
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.concurrent.atomic.AtomicBoolean

import scala.util.control.NonFatal

/**
  * The secret the processes of a cluster send each other. A process sends [[current]] and accepts
  * every token it knows, so that a cluster can change its token while it runs: the new one is added
  * on every host before any host sends it.
  */
sealed trait ClusterToken:
  protected def tokens: Seq[String]

  /** The token to send */
  def current: String = tokens.head

  /** Whether `sent` is one of the tokens, compared in constant time */
  def accepts(sent: String): Boolean =
    val bytes = sent.getBytes(StandardCharsets.UTF_8)
    tokens.count(t => MessageDigest.isEqual(bytes, t.getBytes(StandardCharsets.UTF_8))) > 0

  override def toString: String = "ClusterToken"

object ClusterToken extends LogSupport:
  final val Env = "WVLET_CLUSTER_TOKEN"

  /** Names a file with one token per line, the one to send first */
  final val FileEnv = "WVLET_CLUSTER_TOKEN_FILE"

  private final class Fixed(token: String) extends ClusterToken:
    protected def tokens: Seq[String] = Seq(token)

  /** Reads the file again after `reloadMillis`, and keeps its last tokens while it has none */
  private final class InFile(path: IOPath, reloadMillis: Long) extends ClusterToken:
    @volatile
    private var last = read()

    @volatile
    private var readAt = System.nanoTime()

    @volatile
    private var failing = false

    private val reading = AtomicBoolean(false)

    protected def tokens: Seq[String] =
      // One reader at a time: a slow one must not bring older tokens back
      if System.nanoTime() - readAt > reloadMillis * 1_000_000L &&
        reading.compareAndSet(false, true)
      then
        try
          last = read()
          failing = false
        catch
          case NonFatal(e) =>
            if !failing then
              warn(s"Keeping the cluster token read before: ${e.getMessage}")
            failing = true
        finally
          readAt = System.nanoTime()
          reading.set(false)
      last

    private def read(): Seq[String] =
      val lines =
        try
          FileSystem.readString(path).linesIterator.map(_.trim).filter(_.nonEmpty).toSeq
        catch
          case NonFatal(e) =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Can't read the cluster token file ${path}: ${e.getMessage}")
      if lines.isEmpty then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"The cluster token file ${path} has no token")
      lines

  end InFile

  /** One token that doesn't change */
  def apply(token: String): ClusterToken =
    if token.isBlank then
      throw StatusCode.INVALID_ARGUMENT.newException("A cluster needs a non-empty token")
    Fixed(token)

  /** The tokens in the file at `path`, one per line, followed as the file changes */
  def ofFile(path: String, reloadMillis: Long = 1_000): ClusterToken = InFile(
    IOPath.parse(path),
    reloadMillis
  )

  /** The token set by [[Env]] or [[FileEnv]] */
  def fromEnv(env: Map[String, String] = sys.env): Option[ClusterToken] =
    (env.get(Env).filter(_.nonEmpty), env.get(FileEnv).filter(_.nonEmpty)) match
      case (Some(_), Some(_)) =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Set ${Env} or ${FileEnv}, not both")
      case (token, file) =>
        token.map(apply).orElse(file.map(ofFile(_)))

end ClusterToken
