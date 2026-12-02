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
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString

import java.nio.charset.StandardCharsets
import scala.util.control.NonFatal

/**
  * Which files of an Iceberg table on the web are read, and at which URLs: the one rule for the
  * playground's [[HeldTable]] and the engine's [[RemoteTable]]. Only files under the table's folder
  * are read, and their names are percent-encoded unless the metadata records URLs.
  */
private[engine] object IcebergUrls:
  /** The most bytes of `metadata/version-hint.text` */
  val MaxHintBytes = 1024

  def error(message: String): Nothing =
    throw StatusCode.QUERY_EXECUTION_FAILURE.newException(UrlRedaction.redact(message))

  /** Whether `path` is the URL of an Iceberg table: of a metadata file, or of its folder */
  def isTableUrl(path: String): Boolean = isMetadataUrl(path) || isFolderUrl(path)

  // A signed URL is of one file only
  private def isPlainUrl(path: String): Boolean =
    (path.startsWith("https://") || path.startsWith("http://")) &&
      !path.exists(c => c == '?' || c == '#') && !RemoteFiles.isGlob(path)

  def isMetadataUrl(path: String): Boolean = isPlainUrl(path) && path.endsWith(".metadata.json")

  /**
    * Whether `path` names a folder on https: a name with a dot is a file's, unless a slash follows
    */
  def isFolderUrl(path: String): Boolean = isPlainUrl(path) && isFolderPath(path)

  /** Whether `path` names a folder on S3, read as an Iceberg table */
  def isS3Folder(path: String): Boolean =
    path.startsWith("s3://") && !path.exists(c => c == '?' || c == '#') &&
      !RemoteFiles.isGlob(path) && isFolderPath(path)

  private def isFolderPath(path: String): Boolean =
    val names = path.substring(path.indexOf("://") + 3).split("/", -1)
    names.length > 1 && names(1).nonEmpty && !names.last.contains('.')

  /** The URL of the version hint of the table in the folder `url` */
  def hintUrl(url: String): String = s"${url.stripSuffix("/")}/metadata/version-hint.text"

  /** The error of a folder whose version hint can't be read */
  def noHint(url: String, why: String): WvletLangException = StatusCode
    .QUERY_EXECUTION_FAILURE
    .newException(
      UrlRedaction.redact(
        s"${why}. A table's folder is read by its metadata/version-hint.text. If it has none, give the URL of a metadata file (${url
            .stripSuffix("/")}/metadata/….metadata.json)"
      )
    )

  /** The URLs that the metadata file of a version hint may have, in the folder `url` */
  def metadataUrls(url: String, hint: Array[Byte]): List[String] =
    val text  = String(hint, StandardCharsets.UTF_8).trim
    val names =
      if text.nonEmpty && text.forall(c => c >= '0' && c <= '9') then
        List(s"v${text}.metadata.json", s"v${text}.gz.metadata.json", s"v${text}.metadata.json.gz")
      else if text.endsWith(".metadata.json") && !text.exists(c => c == '/' || c == '?' || c == '#')
      then
        List(text)
      else
        Nil
    if names.isEmpty then
      error("its metadata/version-hint.text doesn't name a version")
    names.map(n => s"${url.stripSuffix("/")}/metadata/${n}")

  /** The table's folder: the one above `metadata/`, or that of the metadata file */
  def rootOf(metadataUrl: String): String =
    val folder = metadataUrl.substring(0, metadataUrl.lastIndexOf('/') + 1)
    val top    = folder.stripSuffix("metadata/")
    // A host named `metadata` is no folder: checking the rest fails unless it has a host
    if top.endsWith("/") && !top.endsWith("://") then
      top
    else
      folder

  /**
    * The URL to read the table's file `name` from. uni puts the table's folder `root` before the
    * names under the location that the metadata records
    *
    * @param encoded
    *   whether the metadata records URLs, whose names are percent-encoded already
    */
  def urlOf(name: String, metadataUrl: String, root: String, encoded: Boolean): String =
    if name == metadataUrl then
      metadataUrl
    else if !name.startsWith(root) then
      error(
        s"its file ${RemoteFiles.display(
            name
          )} is outside the table's folder, ${root}. Only files under the folder are read"
      )
    else if encoded then
      name
    else
      s"${root}${percentEncode(name.substring(root.length))}"

  /** Whether the location recorded in a metadata file is a URL. Compressed metadata has none */
  def recordsUrls(metadata: Array[Byte]): Boolean =
    val isGzip = metadata.length >= 2 && metadata(0) == 0x1f && metadata(1) == 0x8b.toByte
    !isGzip && {
      val json =
        try
          JSON.parse(String(metadata, StandardCharsets.UTF_8))
        catch
          case NonFatal(_) =>
            notMetadata
      json match
        case o: JSONObject =>
          o.get("location") match
            case Some(JSONString(l)) =>
              l.startsWith("https://") || l.startsWith("http://")
            case _ =>
              notMetadata
        case _ =>
          notMetadata
    }

  private def notMetadata: Nothing = error("the file is not the metadata of an Iceberg table")

  private val unreserved = "-._~!$&'()*,;=:@/".toSet

  /** The path of a URL for a file name, whose `%` isn't an escape. S3 reads a `+` as a space */
  private def percentEncode(name: String): String =
    val b = StringBuilder()
    name
      .getBytes(StandardCharsets.UTF_8)
      .foreach { x =>
        val c = (x & 0xff).toChar
        if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || unreserved(c)
        then
          b += c
        else
          b ++= f"%%${x & 0xff}%02X"
      }
    b.toString

end IcebergUrls
