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
package wvlet.lang.oltp

import wvlet.uni.io.CRC32
import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileSystemBase
import wvlet.uni.io.IOPath
import wvlet.uni.io.WriteOptions

import java.io.ByteArrayOutputStream
import java.io.DataOutputStream

/** Writes run files and manifests as the builds before [[RunFile]] did */
object OldRunFiles:
  def write(
      path: IOPath,
      maxVersion: Long,
      entries: Seq[Versioned],
      fs: FileSystemBase = FileSystem
  ): Unit =
    val bytes = ByteArrayOutputStream()
    val out   = DataOutputStream(bytes)
    out.writeInt(0x57564f52)
    out.writeLong(maxVersion)
    out.writeInt(entries.size)
    entries.foreach(writeEntry(out, _))
    out.writeInt(CRC32.compute(bytes.toByteArray, 0, bytes.size()))
    fs.writeBytes(path, bytes.toByteArray, WriteOptions.default.withSync(true))

  /** A run as older builds published it: data blocks of `perBlock` entries, then one flat index */
  def published(maxVersion: Long, entries: Seq[Versioned], perBlock: Int): Array[Byte] =
    val file  = ByteArrayOutputStream()
    val index = ByteArrayOutputStream()
    val idx   = DataOutputStream(index)
    val parts = entries.grouped(perBlock).toSeq
    idx.writeInt(parts.size)
    parts.foreach { es =>
      val block = ByteArrayOutputStream()
      val out   = DataOutputStream(block)
      es.foreach(writeEntry(out, _))
      idx.writeLong(file.size())
      idx.writeInt(block.size())
      idx.writeInt(CRC32.compute(block.toByteArray, 0, block.size()))
      idx.writeInt(es.head.key.length)
      idx.write(es.head.key.toArray)
      file.write(block.toByteArray)
    }
    idx.writeInt(entries.last.key.length)
    idx.write(entries.last.key.toArray)
    val footer = DataOutputStream(file)
    val offset = file.size()
    footer.write(index.toByteArray)
    footer.writeLong(offset)
    footer.writeInt(index.size())
    footer.writeInt(CRC32.compute(index.toByteArray, 0, index.size()))
    footer.writeLong(maxVersion)
    footer.writeInt(0x57564f42)
    file.toByteArray

  private def writeEntry(out: DataOutputStream, e: Versioned): Unit =
    out.writeInt(e.key.length)
    out.write(e.key.toArray)
    out.writeLong(e.version)
    out.writeInt(e.value.fold(-1)(_.length))
    e.value.foreach(v => out.write(v.toArray))

  /** `files` are newest first */
  def writeManifest(
      dir: IOPath,
      flushedVersion: Long,
      files: Seq[String],
      fs: FileSystemBase = FileSystem
  ): Unit = fs.writeBytes(
    dir / LsmStore.manifestName,
    (flushedVersion.toString +: files).mkString("", "\n", "\n").getBytes("UTF-8"),
    WriteOptions.default.withSync(true)
  )

end OldRunFiles
