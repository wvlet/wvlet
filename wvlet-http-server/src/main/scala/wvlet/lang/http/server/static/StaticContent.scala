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
package wvlet.lang.http.server.static

import java.io.{File, IOException}
import wvlet.uni.http.{ContentType, HttpContent, HttpHeader, HttpStatus, Response}
import wvlet.uni.log.LogSupport

import java.nio.file.{Files, Paths}
import scala.annotation.tailrec
import scala.util.Try

/**
  * Helper for returning static contents
  */
object StaticContent:

  private def isSafeRelativePath(path: String): Boolean =
    @tailrec
    def loop(pos: Int, path: List[String]): Boolean =
      if pos < 0 then
        false
      else if path.isEmpty then
        true
      else if path.head == ".." then
        loop(pos - 1, path.tail)
      else if path.head.isEmpty || path.head == "." then
        loop(pos, path.tail)
      else
        loop(pos + 1, path.tail)

    // Check for null characters
    if path.indexOf(0) >= 0 then
      false
    else if path.startsWith("/") || path.isEmpty || path.contains("//") then
      false
    else if Try(Paths.get(path)).isFailure then
      false
    else
      loop(0, path.split("/").toList.filter(_.nonEmpty))

  private def findContentType(filePath: String): String =
    val leaf = filePath.split("/").lastOption.getOrElse("")
    val ext  =
      val pos = leaf.lastIndexOf(".")
      if pos > 0 then
        leaf.substring(pos + 1)
      else
        ""
    ext match
      case "html" | "htm" =>
        "text/html"
      case "gif" =>
        "image/gif"
      case "png" =>
        "image/png"
      case "jpeg" | "jpg" =>
        "image/jpeg"
      case "svg" =>
        "image/svg+xml"
      case "ico" =>
        "image/x-icon"
      case "css" =>
        "text/css"
      case "gz" =>
        "application/gzip"
      case "txt" =>
        "text/plain"
      case "xml" =>
        "application/xml"
      case "json" =>
        "application/json"
      case "zip" =>
        "application/zip"
      case "js" | "mjs" =>
        "text/javascript"
      case "map" =>
        "application/json"
      case "woff2" =>
        "font/woff2"
      case _ =>
        "application/octet-stream"
    end match

  end findContentType

  /** The files in a folder, by their paths relative to it */
  def fromDirectory(folder: String): StaticContent = StaticContent(File(folder))

end StaticContent

import wvlet.lang.http.server.static.StaticContent.*

/** Serves the files in a folder, but none outside it, also when a symbolic link leads there */
class StaticContent(folder: File) extends LogSupport:

  private def find(relativePath: String): Option[File] = Some(File(folder, relativePath)).filter {
    f =>
      f.isFile && isInFolder(f)
  }

  private def isInFolder(f: File): Boolean =
    try
      f.getCanonicalFile.toPath.startsWith(folder.getCanonicalFile.toPath)
    catch
      case e: IOException =>
        warn(s"Failed to resolve ${f}", e)
        false

  def apply(relativePath: String): Response =
    if !isSafeRelativePath(relativePath) then
      Response(HttpStatus.Forbidden_403)
    else
      find(relativePath)
        .map { file =>
          val mediaType = findContentType(relativePath)
          // The content carries the type: the server writes the content's type over a
          // Content-Type header, and browsers refuse module scripts sent as octet-stream
          Response(HttpStatus.Ok_200)
            .withContent(HttpContent.bytes(Files.readAllBytes(file.toPath), ContentType(mediaType)))
            .setHeader(HttpHeader.ContentType, mediaType)
        }
        .getOrElse {
          Response(HttpStatus.NotFound_404)
        }

end StaticContent
