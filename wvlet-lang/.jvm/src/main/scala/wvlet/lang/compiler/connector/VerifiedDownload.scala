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
package wvlet.lang.compiler.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException

import java.io.IOException
import java.io.OutputStream
import java.net.HttpURLConnection
import java.net.URI
import java.nio.file.FileSystemException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.security.DigestInputStream
import java.security.MessageDigest
import java.util.HexFormat
import java.util.UUID
import scala.util.Using

/**
  * Downloads a file into place only if its SHA-256 matches, through a temporary file in the same
  * folder, so a partial or tampered download never appears at the target path
  */
object VerifiedDownload:

  /**
    * Download `url` into `target` unless it has this file already, checking `sha256`. `starting`
    * receives the size text, e.g. " (70 MB)", before the download. `failed` makes the error of an
    * I/O failure; a checksum mismatch fails with CONNECTOR_NOT_INSTALLED
    */
  def fetch(
      url: String,
      target: Path,
      sha256: String,
      starting: String => Unit,
      failed: IOException => WvletLangException
  ): Unit =
    if !isVerified(target, sha256) then
      download(url, target, sha256, starting, failed)

  private def download(
      url: String,
      target: Path,
      sha256: String,
      starting: String => Unit,
      failed: IOException => WvletLangException
  ): Unit =
    // Files.createTempFile would make a file that only this account can read
    val tmp = target.resolveSibling(s"${target.getFileName}.${UUID.randomUUID()}.part")
    try
      Files.createDirectories(target.getParent)
      val conn = URI(url).toURL.openConnection()
      conn.setConnectTimeout(30 * 1000)
      conn.setReadTimeout(60 * 1000)
      conn match
        case http: HttpURLConnection if http.getResponseCode != HttpURLConnection.HTTP_OK =>
          throw IOException(s"HTTP ${http.getResponseCode} ${http.getResponseMessage}")
        case _ =>
      val size = conn.getContentLengthLong
      starting(
        if size > 0 then
          f" (${size / 1024.0 / 1024.0}%.0f MB)"
        else
          ""
      )
      val digest = MessageDigest.getInstance("SHA-256")
      Using.resources(
        DigestInputStream(conn.getInputStream, digest),
        Files.newOutputStream(tmp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
      )(_.transferTo(_))
      val actual = HexFormat.of().formatHex(digest.digest())
      if !actual.equalsIgnoreCase(sha256) then
        throw StatusCode
          .CONNECTOR_NOT_INSTALLED
          .newException(
            s"The checksum of ${url} does not match: expected SHA-256 ${sha256}, got ${actual}"
          )
      Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE)
    catch
      // Another process may have installed the same verified file meanwhile
      case e: IOException if !isVerified(target, sha256) =>
        throw failed(
          e match
            // Its message is only a path
            case f: FileSystemException =>
              IOException(f.toString, f)
            case other =>
              other
        )
      case _: IOException =>
    finally
      try
        Files.deleteIfExists(tmp)
      catch
        // It would hide the error of a folder that can't be read
        case _: IOException =>
    end try

  end download

  /** Whether `file` can be read and has the checksum */
  private def isVerified(file: Path, sha256: String): Boolean =
    Files.isRegularFile(file) && (
      try
        val digest = MessageDigest.getInstance("SHA-256")
        Using.resource(DigestInputStream(Files.newInputStream(file), digest))(
          _.transferTo(OutputStream.nullOutputStream())
        )
        HexFormat.of().formatHex(digest.digest()).equalsIgnoreCase(sha256)
      catch
        case _: IOException =>
          false
    )

end VerifiedDownload
