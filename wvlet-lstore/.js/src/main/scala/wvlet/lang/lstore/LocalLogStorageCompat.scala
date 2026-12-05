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

import wvlet.uni.util.ULID
import wvlet.lang.api.StatusCode

import scala.scalajs.js
import scala.scalajs.js.Dynamic.global as g
import scala.scalajs.js.annotation.JSImport
import scala.scalajs.js.typedarray.Int8Array
import scala.scalajs.js.typedarray.Uint8Array
import scala.scalajs.js.typedarray.byteArray2Int8Array

private[lstore] object LocalLogStorageCompat:
  def open(root: String): LogStorage =
    if !NodeLocalLogStorage.isNode then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"Local log storage needs Node.js; browsers have none: ${root}")
    NodeLocalLogStorage(root)

/** [[LocalLogStorage]] on Node.js, with the same steps and files as the JVM and Native */
class NodeLocalLogStorage(rootPath: String) extends LogStorage:
  import NodeLocalLogStorage.*

  // Keeps the separator of a root folder: Windows reads `C:` as drive C's current folder
  private val root =
    val r = rootPath.stripSuffix("/").stripSuffix("\\")
    if r.isEmpty || r.endsWith(":") then
      rootPath
    else
      r

  private val tmpDir       = s"${root}/${LocalLogStorage.tmpFolder}"
  private val syncsFolders = g.process.platform.asInstanceOf[String] != "win32"

  override def read(path: String): Option[Array[Byte]] =
    LogStorage.checkPath(path)
    fs {
      try
        val buf = NodeFs.readFileSync(resolve(path))
        Some(Int8Array(buf.buffer, buf.byteOffset, buf.length).toArray)
      catch
        case e: js.JavaScriptException if codeOf(e) == "ENOENT" =>
          None
    }

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    LogStorage.checkPath(path)
    fs {
      val target = resolve(path)
      val tmp    = writeTemp(bytes)
      try
        makeFolder(parentOf(target))
        val created =
          try
            NodeFs.linkSync(tmp, target)
            true
          catch
            case e: js.JavaScriptException if codeOf(e) == "EEXIST" =>
              false
        // Also when another process took the name: it may have crashed before syncing, and the
        // caller acts on what is there
        syncFolder(parentOf(target))
        created
      finally
        deleteIfExists(tmp)
    }

  override def put(path: String, bytes: Array[Byte]): Unit =
    LogStorage.checkPath(path)
    fs {
      val target = resolve(path)
      val tmp    = writeTemp(bytes)
      try
        makeFolder(parentOf(target))
        NodeFs.renameSync(tmp, target)
        syncFolder(parentOf(target))
      finally
        deleteIfExists(tmp)
    }

  override def delete(path: String): Unit =
    LogStorage.checkPath(path)
    fs {
      val target = resolve(path)
      if deleteIfExists(target) then
        syncFolder(parentOf(target))
    }

  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] =
    LogStorage.checkPrefix(prefix)
    fs {
      val slash = prefix.lastIndexOf('/')
      val start =
        if slash < 0 then
          ""
        else
          prefix.substring(0, slash)
      val found = Vector.newBuilder[String]

      def walk(rel: String): Unit =
        val dir =
          if rel.isEmpty then
            root
          else
            resolve(rel)
        val entries =
          try
            NodeFs.readdirSync(dir, js.Dynamic.literal(withFileTypes = true))
          catch
            // A folder another process removed, or a missing start folder
            case e: js.JavaScriptException if codeOf(e) == "ENOENT" || codeOf(e) == "ENOTDIR" =>
              js.Array[js.Dynamic]()
        entries.foreach { entry =>
          val name = entry.name.asInstanceOf[String]
          val p    =
            if rel.isEmpty then
              name
            else
              s"${rel}/${name}"
          if entry.isDirectory().asInstanceOf[Boolean] then
            if p != LocalLogStorage.tmpFolder then
              walk(p)
          else if entry.isFile().asInstanceOf[Boolean] && !name.startsWith(".") then
            if p.startsWith(prefix) && after.forall(p > _) then
              found += p
        }

      walk(start)
      found.result().sorted.take(limit)
    }

  end list

  private def resolve(path: String): String = s"${root}/${path}"

  private def parentOf(path: String): String =
    val slash = path.lastIndexOf('/')
    if slash < 0 then
      "."
    else
      path.substring(0, slash)

  private def writeTemp(bytes: Array[Byte]): String =
    NodeFs.mkdirSync(tmpDir, js.Dynamic.literal(recursive = true))
    val tmp = s"${tmpDir}/${ULID.newULIDString}"
    try
      val fd = NodeFs.openSync(tmp, "wx")
      try
        val arr     = byteArray2Int8Array(bytes)
        val buf     = Uint8Array(arr.buffer, arr.byteOffset, arr.length)
        var written = 0
        while written < buf.length do
          written += NodeFs.writeSync(fd, buf, written, buf.length - written)
        NodeFs.fsyncSync(fd)
      finally
        NodeFs.closeSync(fd)
      tmp
    catch
      case e: Throwable =>
        deleteIfExists(tmp)
        throw e

  /** Creates `dir` and its missing parents, syncing the parent of each folder it creates */
  private def makeFolder(dir: String): Unit =
    if !isDirectory(dir) then
      makeFolder(parentOf(dir))
      try
        NodeFs.mkdirSync(dir, js.Dynamic.literal())
        syncFolder(parentOf(dir))
      catch
        case e: js.JavaScriptException if codeOf(e) == "EEXIST" =>
          ()

  // A new name is durable only after its folder is synced. Windows can't open a folder as a file
  private def syncFolder(dir: String): Unit =
    if syncsFolders then
      val fd = NodeFs.openSync(dir, "r")
      try NodeFs.fsyncSync(fd)
      finally NodeFs.closeSync(fd)

  private def isDirectory(path: String): Boolean =
    try
      NodeFs.statSync(path).isDirectory().asInstanceOf[Boolean]
    catch
      case e: js.JavaScriptException if codeOf(e) == "ENOENT" =>
        false

  private def deleteIfExists(path: String): Boolean =
    try
      NodeFs.unlinkSync(path)
      true
    catch
      case e: js.JavaScriptException if codeOf(e) == "ENOENT" =>
        false

end NodeLocalLogStorage

object NodeLocalLogStorage:
  /** Whether this runs on Node.js, which has a file system */
  def isNode: Boolean =
    js.typeOf(g.process) != "undefined" && !js.isUndefined(g.process.versions) &&
      !js.isUndefined(g.process.versions.node)

  /** An `fs` error, as an IOException, so that callers retry it as on the JVM */
  class NodeFsException(val code: String, message: String) extends java.io.IOException(message)

  /** Runs `body`, turning the `fs` errors it doesn't handle into [[NodeFsException]] */
  private def fs[A](body: => A): A =
    try
      body
    catch
      case e: js.JavaScriptException =>
        throw NodeFsException(codeOf(e), e.getMessage)

  private def codeOf(e: js.JavaScriptException): String =
    e.exception match
      case d: js.Object =>
        d.asInstanceOf[js.Dynamic].code.asInstanceOf[js.UndefOr[String]].getOrElse("")
      case _ =>
        ""

/** The synchronous Node.js `fs` calls that [[NodeLocalLogStorage]] uses */
@js.native
@JSImport("fs", JSImport.Namespace)
private object NodeFs extends js.Object:
  def readFileSync(path: String): Uint8Array                                = js.native
  def openSync(path: String, flags: String): Int                            = js.native
  def writeSync(fd: Int, buffer: Uint8Array, offset: Int, length: Int): Int = js.native
  def fsyncSync(fd: Int): Unit                                              = js.native
  def closeSync(fd: Int): Unit                                              = js.native
  def linkSync(existingPath: String, newPath: String): Unit                 = js.native
  def renameSync(oldPath: String, newPath: String): Unit                    = js.native
  def unlinkSync(path: String): Unit                                        = js.native
  def mkdirSync(path: String, options: js.Object): Unit                     = js.native
  def readdirSync(path: String, options: js.Object): js.Array[js.Dynamic]   = js.native
  def statSync(path: String): js.Dynamic                                    = js.native
