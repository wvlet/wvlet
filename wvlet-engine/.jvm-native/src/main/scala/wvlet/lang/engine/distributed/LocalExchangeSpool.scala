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

import wvlet.lang.engine.exec.FileSpillSpace

import java.io.File
import java.io.FileOutputStream
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.channels.ClosedByInterruptException
import java.nio.channels.ClosedChannelException
import java.nio.channels.FileChannel
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption

/**
  * A spool on the producer's local disk: one data file `<dir>/data` of the attempt's pages, and the
  * index `<dir>/index`, written to a temporary file and renamed into place. Pages are written
  * without buffering, so a page is readable as soon as [[write]] returns.
  *
  * With `concurrentReads` (`distributed_concurrent_spool_reads`), [[read]] reads at the page's
  * offset of one shared `FileChannel` (`pread`), so the fetches of many consumers read at once;
  * otherwise reads take turns on one seek-and-read file
  */
final class LocalExchangeSpool(val dir: File, concurrentReads: Boolean = true)
    extends ExchangeSpool:
  private val dataFile              = File(dir, "data")
  private var out: FileOutputStream = null
  private var in: RandomAccessFile  = null
  @volatile
  private var channel: FileChannel = null

  private var position = 0L
  @volatile
  private var deleted = false

  def bytesWritten: Long = synchronized(position)

  def write(page: ExchangePage): SpoolLocation =
    synchronized {
      require(!deleted, s"Writing to deleted spool ${dir}")
      if out == null then
        if !dir.isDirectory && !dir.mkdirs() && !dir.isDirectory then
          throw java.io.IOException(s"Cannot create spool folder ${dir}")
        FileSpillSpace.ownerOnly(dir)
        out = FileOutputStream(dataFile)
    }
    out.write(page.bytes)
    synchronized {
      val loc = SpoolLocation(0, position, page.size)
      position += page.size
      loc
    }

  def read(loc: SpoolLocation): ExchangePage =
    if concurrentReads then
      readAt(loc)
    else
      readLocked(loc)

  private def readAt(loc: SpoolLocation): ExchangePage =
    var ch = channel
    if ch == null then
      ch = synchronized {
        require(!deleted, s"Reading deleted spool ${dir}")
        if channel == null then
          channel = FileChannel.open(dataFile.toPath, StandardOpenOption.READ)
        channel
      }
    val buf = ByteBuffer.allocate(loc.length)
    try
      while buf.hasRemaining do
        if ch.read(buf, loc.offset + buf.position()) < 0 then
          throw java.io.EOFException(s"Spool ${dir} ends before ${loc}")
    catch
      // An interrupted read closes the channel for every reader: the next read opens it again
      case _: ClosedByInterruptException =>
        synchronized {
          if channel eq ch then
            channel = null
        }
        Thread.currentThread().interrupt()
        throw java.io.InterruptedIOException(s"Interrupted reading spool ${dir}")
      case _: ClosedChannelException if deleted =>
        throw IllegalArgumentException(s"Reading deleted spool ${dir}")
      // Closed by another reader's interrupt
      case _: ClosedChannelException =>
        synchronized {
          if channel eq ch then
            channel = null
        }
        return readAt(loc)
    ExchangePage.read(buf.array())

  end readAt

  private def readLocked(loc: SpoolLocation): ExchangePage =
    val bytes = new Array[Byte](loc.length)
    synchronized {
      require(!deleted, s"Reading deleted spool ${dir}")
      if in == null then
        in = RandomAccessFile(dataFile, "r")
      in.seek(loc.offset)
      in.readFully(bytes)
    }
    ExchangePage.read(bytes)

  def flush(): Unit =
    if out != null then
      out.flush()

  def writeIndex(index: SpoolIndex): Unit = synchronized {
    require(!deleted, s"Writing the index of deleted spool ${dir}")
    flush()
    dir.mkdirs()
    val tmp = File(dir, "index.tmp")
    Files.write(tmp.toPath, index.encode)
    Files.move(tmp.toPath, File(dir, "index").toPath, StandardCopyOption.REPLACE_EXISTING)
  }

  def delete(): Unit = synchronized {
    if !deleted then
      deleted = true
      Seq(out, in, channel).foreach { c =>
        if c != null then
          try
            c.close()
          catch
            case _: Throwable =>
      }
      Seq("data", "index", "index.tmp").foreach(n => File(dir, n).delete())
      dir.delete()
  }

end LocalExchangeSpool

object LocalExchangeSpool:
  /** The spool of `attempt` of `task` in `<root>/<query>/<stage>/<task>/<attempt>` */
  def apply(
      root: String,
      task: ProducerTask,
      attempt: Int,
      concurrentReads: Boolean = true
  ): LocalExchangeSpool =
    new LocalExchangeSpool(File(root, ExchangePaths.attemptPath(task, attempt)), concurrentReads)

  /** The index of the attempt whose spool is in `dir`, if it was written */
  def readIndex(dir: File): Option[SpoolIndex] =
    val f = File(dir, "index")
    Option.when(f.isFile)(SpoolIndex.decode(Files.readAllBytes(f.toPath)))
