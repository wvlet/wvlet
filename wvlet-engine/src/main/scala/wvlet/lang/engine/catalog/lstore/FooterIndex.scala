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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.exec.WireInput
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.ParquetFooterReader
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.lstore.CheckedBytes.byteAt
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.lang.lstore.index.IndexFiles
import wvlet.uni.log.LogSupport
import wvlet.uni.cloud.parquet.ByteSource
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetSchema
import wvlet.uni.cloud.parquet.format.*
import wvlet.uni.io.CRC32

import java.io.ByteArrayOutputStream
import scala.collection.immutable.ArraySeq
import scala.collection.mutable
import scala.util.control.NonFatal

/** The footer of the data file `path` (relative to the database), which has `size` bytes */
case class IndexedFooter(
    path: String,
    size: Long,
    base: ArraySeq[Byte],
    rowGroups: IndexedSeq[RowGroupMeta]
)

/**
  * An opened footer index: the Parquet footers of data files, from which a scan reads them with no
  * request for a footer (design/lstore-format.md, Footer indexes). `read(offset, length)` gives the
  * bytes of the index file, fewer at its end. A column's chunks are read when they are first asked
  * for, or together by [[load]]. Safe to use from several threads
  */
class FooterIndex private (
    name: String,
    groups: IndexedSeq[FooterIndex.Group],
    read: (Long, Int) => Array[Byte]
) extends LogSupport:
  import FooterIndex.*

  // The blocks read, by their position in `blocks`
  private val blocks: IndexedSeq[Block]           = groups.flatMap(g => g.files +: g.columns)
  private val loaded: Array[AnyRef]               = new Array(blocks.size)
  private val firstBlock: IndexedSeq[Int]         = groups.scanLeft(0)(_ + _.columns.size + 1)
  private lazy val filesOf: IndexedSeq[FileTable] =
    fetch(groups.indices.map(firstBlock))
    groups.indices.map(g => block(firstBlock(g))(FileTable.decode(_, groups(g).rowGroups)))

  private lazy val byPath: Map[String, (Int, Int)] =
    filesOf.zipWithIndex.flatMap((t, g) => t.paths.zipWithIndex.map((p, i) => p -> (g, i))).toMap

  /** All that it holds. Their column chunks are decoded each time they are read */
  private[lstore] def footers: Seq[IndexedFooter] = files.map { (path, size) =>
    val (g, _) = byPath(path)
    IndexedFooter(
      path,
      size,
      ArraySeq.unsafeWrapArray(groups(g).base),
      footer(path, size).get.rowGroups
    )
  }

  /** The data files whose footers it holds, with their sizes */
  def files: Seq[(String, Long)] = filesOf.flatMap(t => t.paths.zip(t.sizes))

  /**
    * The footer of data file `path` with `size` bytes; None when the index holds none for it. When
    * the index can't be read any more, `own` gives the footer in the file instead
    */
  def footer(
      path: String,
      size: Long,
      own: Option[() => FileMetaData] = None
  ): Option[FileMetaData] = byPath
    .get(path)
    .filter((g, i) => filesOf(g).sizes(i) == size)
    .map { (g, i) =>
      val t         = filesOf(g)
      val from      = t.starts(i)
      lazy val file = own.map(_())
      val rowGroups = (from until t.starts(i + 1)).map(r =>
        RowGroupMeta(
          Chunks(g, r, own.map(_ => c => file.get.rowGroups(r - from).columns(c))),
          t.bytes(r),
          t.rows(r),
          Option.when(t.ordinals(r) > 0)(t.ordinals(r).toInt - 1),
          t.sorting(t.sortings(r).toInt)
        )
      )
      groups(g).metadata.copy(numRows = rowGroups.map(_.numRows).sum, rowGroups = rowGroups)
    }

  /**
    * Read the chunks of the leaf columns that `wanted` picks from each schema now, with as few
    * requests as they need
    */
  def load(wanted: ParquetSchema => Iterable[Int]): Unit =
    val columns = groups
      .indices
      .flatMap(g =>
        wanted(groups(g).schema)
          .filter(groups(g).columns.indices.contains)
          .map(firstBlock(g) + 1 + _)
      )
    if !isLost then
      try
        fetch(groups.indices.map(firstBlock) ++ columns)
      catch
        case NonFatal(e) =>
          isLost = true
          throw e

  /** The bytes of the index that were read */
  private[lstore] def bytesRead: Long = synchronized(fetchedBytes)
  private var fetchedBytes            = 0L

  // Whether a part of the index couldn't be read, so that the footers in the files are used instead
  // of what isn't loaded
  @volatile
  private var isLost = false

  private def isLoaded(i: Int): Boolean = synchronized(loaded(i) != null)

  // The column chunks of row group `r` of a schema group: a list whose elements are read when asked
  private[lstore] class Chunks(g: Int, r: Int, own: Option[Int => ColumnChunkMeta])
      extends scala.collection.immutable.AbstractSeq[ColumnChunkMeta]
      with IndexedSeq[ColumnChunkMeta]:
    /** Those of the top-level columns that `name` accepts */
    def named(name: String => Boolean): Seq[ColumnChunkMeta] = groups(g)
      .schema
      .columns
      .filter(c => name(c.path.head))
      .map(c => apply(c.columnIndex))

    override def length: Int                    = groups(g).columns.size
    override def apply(i: Int): ColumnChunkMeta =
      if i < 0 || i >= length then
        throw IndexOutOfBoundsException(s"column ${i} of ${length}")
      val at    = firstBlock(g) + 1 + i
      val table =
        try
          if isLost && own.isDefined && !isLoaded(at) then
            None
          else
            Some(block(at)(ChunkTable.decode(_, groups(g).rowGroups)))
        catch
          case NonFatal(e) if own.isDefined =>
            // An older build's garbage collection may delete an index that is in use
            debug(s"Reading the footers of data files: ${e.getMessage}")
            isLost = true
            None
      table.fold(own.get(i))(_.chunk(r))

  // Block `i`, decoded once
  private def block[A <: AnyRef](i: Int)(decode: Input => A): A = synchronized {
    if loaded(i) == null then
      fetch(Seq(i))
    loaded(i) match
      case raw: Array[Byte] =>
        val a = checked(name)(decode(Input(raw)))
        loaded(i) = a
        a
      case a =>
        a.asInstanceOf[A]
  }

  private def fetch(wanted: Seq[Int]): Unit = synchronized {
    val missing = wanted.distinct.filter(loaded(_) == null).sorted
    val runs    = mutable.ArrayBuffer.empty[mutable.ArrayBuffer[Int]]
    missing.foreach { i =>
      if runs.nonEmpty && blocks(i).offset - blocks(runs.last.last).end <= MaxGap &&
        blocks(i).end - blocks(runs.last.head).offset <= MaxRead
      then
        runs.last += i
      else
        runs += mutable.ArrayBuffer(i)
    }
    val answers =
      LogCatalog.parallelCalls(runs.size) { k =>
        val from = blocks(runs(k).head).offset
        val to   = blocks(runs(k).last).end
        read(from, (to - from).toInt)
      }
    runs
      .zip(answers)
      .foreach { (run, bytes) =>
        fetchedBytes += bytes.length
        keep(run.toSeq, blocks(run.head).offset, bytes)
      }
  }

  // Keep the blocks `run` from `bytes`, which are at `offset`
  private def keep(run: Seq[Int], offset: Long, bytes: Array[Byte]): Unit = run.foreach { i =>
    val b    = blocks(i)
    val from = b.offset - offset
    if from + b.bytes > bytes.length then
      throw corrupted(name, "it ends early")
    val part = java.util.Arrays.copyOfRange(bytes, from.toInt, from.toInt + b.bytes)
    if CRC32.compute(part, 0, part.length) != b.crc then
      throw corrupted(name, "checksum mismatch")
    loaded(i) = part
  }

end FooterIndex

object FooterIndex extends LogSupport:
  /** The version of the format, which is also in the names of the files */
  val FormatVersion: Int = 1

  /**
    * The least bytes that a transaction adds to a table for an index of their footers. Fewer are as
    * well read whole, each file in one request with its footer
    */
  val MinBytes: Long = 1L << 20

  /** What the first request reads: all of a small index */
  val FirstRead: Int = 64 * 1024

  // Blocks this close are read in one request
  private val MaxGap  = 256 * 1024
  private val MaxRead = 64 * 1024 * 1024
  // More than writers make, as an index has a few bytes for any number of row groups that are alike
  private val MaxRowGroups = 1 << 24
  private val Kind         = "footers-"
  private val Magic        = "WVFI".getBytes("US-ASCII")

  private case class Block(offset: Long, bytes: Int, crc: Int):
    def end: Long = offset + bytes

  // The files with one schema, writer, and key-value metadata, which are in `base`
  private case class Group(
      base: Array[Byte],
      rowGroups: Int,
      files: Block,
      columns: IndexedSeq[Block]
  ):
    private lazy val opened: (FileMetaData, ParquetSchema) =
      val f = Parquet.open(ByteSource.ofBytes(base))
      try (f.metadata, f.schema)
      finally f.close()

    def metadata: FileMetaData = opened._1
    def schema: ParquetSchema  = opened._2

  // `<folder>/<attempt id>` of the data file `data/<folder>/<attempt id>-<n>.parquet`
  private[lstore] def attemptOf(dataPath: String): Option[String] =
    dataPath.split('/') match
      case Array("data", folder, name) if name.contains('-') && name.endsWith(".parquet") =>
        Some(s"${folder}/${name.takeWhile(_ != '-')}")
      case _ =>
        None

  /**
    * The index that holds the footer of the data file at `dataPath` if there is one: that of the
    * files which its transaction added to its table. None for a file whose name writers don't give
    */
  def pathOf(dataPath: String): Option[String] = attemptOf(dataPath).map(pathOfAttempt)

  private[lstore] def pathOfAttempt(attempt: String): String =
    s"${IndexFiles.Folder}${attempt}.${Kind}${FormatVersion}"

  /**
    * `<folder>/<attempt id>` ([[attemptOf]]) of the footer index of any version at `path`; None for
    * another file
    */
  private[lstore] def attemptOfIndex(path: String): Option[String] =
    val dot = path.lastIndexOf('.')
    Option.when(path.startsWith(IndexFiles.Folder) && path.startsWith(Kind, dot + 1))(
      path.substring(IndexFiles.Folder.length, dot)
    )

  private def corrupted(name: String, why: String) = StatusCode
    .CORRUPTED_LOG_RECORD
    .newException(s"Footer index ${name} is damaged: ${why}")

  private def checked[A](name: String)(body: => A): A =
    try
      body
    catch
      case e: wvlet.lang.api.WvletLangException =>
        throw e
      case NonFatal(e) =>
        throw corrupted(name, e.toString)

  /**
    * What an index keeps of the Parquet footer `footer` of a data file; None for one that it can't
    * give back, which readers read from the file
    */
  def footerOf(path: String, size: Long, footer: Array[Byte]): Option[IndexedFooter] =
    ParquetFooterReader
      .split(footer, size)
      .filter(s =>
        val leaves = s.rowGroups.headOption.map(_.columns.size)
        s.rowGroups
          .forall(g =>
            leaves.contains(g.columns.size) &&
              g.columns.forall(c => c.filePath.isEmpty && !c.isEncrypted)
          )
      )
      .map(s => IndexedFooter(path, size, ArraySeq.unsafeWrapArray(s.base), s.rowGroups))

  /**
    * The column chunks of `meta` of the top-level columns that `name` accepts. Of a footer from an
    * index, this reads only the parts for these columns
    */
  private[catalog] def chunksOf(meta: RowGroupMeta, name: String => Boolean): Seq[ColumnChunkMeta] =
    meta.columns match
      case c: FooterIndex#Chunks =>
        c.named(name)
      case all =>
        all.filter(c => name(c.path.head))

  /** The least bytes of a transaction for which a write to a database puts indexes, if any */
  private[engine] def minBytes(
      onObjectStore: Boolean,
      options: => OptimizerOptions = OptimizerOptions.fromSystem()
  ): Option[Long] =
    Option.when(onObjectStore && options.isEnabled(Optimization.LogFooterIndex))(MinBytes)

  /**
    * Put the indexes of the data files that a transaction added, of at least `minBytes` per table,
    * from the index of each one's footer (`WrittenFile.footer`). An index is never replaced, so
    * that a reader's ranges are all of one file. Readers do without them, so a failure is only
    * logged
    */
  private[lstore] def put(storage: LogStorage, footers: Seq[Array[Byte]], minBytes: Long): Unit =
    try
      val indexes =
        footers
          .flatMap(ofBytes("a new file", _).footers)
          .groupBy(f => pathOf(f.path))
          .collect {
            case (Some(path), fs) if fs.iterator.map(_.size).sum >= minBytes =>
              path -> fs
          }
          .toIndexedSeq
      LogCatalog.parallelCalls(indexes.size)(i =>
        storage.putIfAbsent(indexes(i)._1, encode(indexes(i)._2))
      )
      storage match
        case o: ObjectLogStorage =>
          indexes.foreach((path, _) => LogDataFiles.indexed(s"${o.rootUri}/${path}"))
        case _ =>
    catch
      case NonFatal(e) =>
        warn(s"Couldn't keep the footers of new data files: ${e.getMessage}")

  /** The index at `path` of a database; None when there is none */
  def read(storage: LogStorage, path: String): Option[FooterIndex] =
    open(path)((offset, length) => storage.readRange(path, offset, length))

  /** The index whose file is `bytes` */
  def ofBytes(name: String, bytes: Array[Byte]): FooterIndex =
    open(name) { (offset, length) =>
      val from = math.min(offset, bytes.length).toInt
      Some(
        java
          .util
          .Arrays
          .copyOfRange(bytes, from, math.min(from.toLong + length, bytes.length).toInt)
      )
    }.get

  /** The bytes of an index of `footers` */
  def encode(footers: Seq[IndexedFooter]): Array[Byte] =
    val groups = mutable
      .LinkedHashMap
      .empty[(ArraySeq[Byte], Int), mutable.ArrayBuffer[IndexedFooter]]
    footers.foreach { f =>
      // A file without row groups has no columns to tell, so it can't share a group
      val leaves = f.rowGroups.headOption.fold(0)(_.columns.size)
      groups.getOrElseUpdate((f.base, leaves), mutable.ArrayBuffer.empty) += f
    }
    val head                   = Output()
    val body                   = ByteArrayOutputStream()
    def block(o: Output): Unit =
      val b = o.toByteArray
      head.varint(b.length)
      head.fixed(CRC32.compute(b, 0, b.length))
      body.write(b, 0, b.length)
    head.varint(FormatVersion)
    head.varint(groups.size)
    val sorted = groups
      .toSeq
      .map { case ((base, leaves), fs) =>
        (base, leaves, fs.sortBy(_.path).toIndexedSeq)
      }
    sorted.foreach { (base, leaves, fs) =>
      head.bytes(base.toArray)
      head.varint(fs.map(_.rowGroups.size).sum)
      head.varint(leaves)
      block(FileTable.encode(fs))
      val rowGroups = fs.flatMap(_.rowGroups)
      (0 until leaves).foreach(i => block(ChunkTable.encode(rowGroups.map(_.columns(i)))))
    }
    val h   = head.toByteArray
    val out = Output()
    out.raw(Magic)
    out.fixed(h.length)
    out.raw(h)
    out.fixed(CRC32.compute(out.toByteArray, 0, out.size))
    out.raw(body.toByteArray)
    out.toByteArray

  end encode

  /**
    * The index that `read(offset, length)` gives the bytes of, fewer at its end; None when `read`
    * finds no file. `name` is its path, for errors
    */
  def open(name: String)(read: (Long, Int) => Option[Array[Byte]]): Option[FooterIndex] = read(
    0,
    FirstRead
  ).map { first =>
    if first.length < 12 || !Magic.indices.forall(i => first(i) == Magic(i)) then
      throw corrupted(name, "it has another format")
    def rest(offset: Long, length: Int): Array[Byte] = read(offset, length).getOrElse(
      throw corrupted(name, "it is gone")
    )
    val length = Input(first, 4).fixed()
    if length < 0 || length > Int.MaxValue - 12 then
      throw corrupted(name, "its head has no length")
    val start = 12 + length
    val head  =
      if start <= first.length then
        first
      else
        first ++ rest(first.length, start - first.length)
    if head.length < start || CRC32.compute(head, 0, start - 4) != Input(head, start - 4).fixed()
    then
      throw corrupted(name, "checksum mismatch")
    checked(name) {
      val in     = Input(head, 8)
      val format = in.varint()
      if format != FormatVersion then
        throw corrupted(name, s"it has format ${format}")
      var offset         = start.toLong
      def block(): Block =
        val size = in.varint()
        if size < 0 || size > Int.MaxValue - 16 then
          throw corrupted(name, s"it has a part of ${size} bytes")
        val b = Block(offset, size.toInt, in.fixed())
        offset = b.end
        b
      val groups =
        IndexedSeq.fill(in.count()) {
          val base      = in.bytes()
          val rowGroups = in.varint()
          val leaves    = in.count()
          if rowGroups < 0 || rowGroups > MaxRowGroups then
            throw corrupted(name, s"it has ${rowGroups} row groups")
          val files = block()
          Group(base, rowGroups.toInt, files, IndexedSeq.fill(leaves)(block()))
        }
      val index = FooterIndex(name, groups, rest)
      index.fetchedBytes = head.length
      // The blocks that came with the head
      val here = index.blocks.indices.takeWhile(i => index.blocks(i).end <= head.length)
      index.keep(here, 0, head)
      index
    }
  }

  // Numbers of 64 bits, most of them small or near the one before
  private[lstore] class Output:
    private val out                 = ByteArrayOutputStream()
    def size: Int                   = out.size
    def toByteArray: Array[Byte]    = out.toByteArray
    def raw(b: Array[Byte]): Unit   = out.write(b, 0, b.length)
    def bytes(b: Array[Byte]): Unit =
      varint(b.length)
      raw(b)

    def string(s: String): Unit = bytes(s.getBytes("UTF-8"))
    def fixed(n: Int): Unit     = (0 until 4).foreach(i => out.write(n >>> (8 * i)))
    def varint(n: Long): Unit   =
      var v = n
      while (v & ~0x7fL) != 0 do
        out.write(((v & 0x7f) | 0x80).toInt)
        v >>>= 7
      out.write(v.toInt)

    private def zigzag(n: Long): Unit = varint((n << 1) ^ (n >> 63))

    /** The numbers `v`, whose count the reader knows: one, each, or each minus the one before */
    def numbers(v: Array[Long]): Unit =
      if v.isEmpty || v.forall(_ == v(0)) then
        out.write(0)
        zigzag(v.headOption.getOrElse(0L))
      else
        val plain = Output()
        v.foreach(plain.zigzag)
        val deltas = Output()
        var last   = 0L
        v.foreach { n =>
          deltas.zigzag(n - last)
          last = n
        }
        if deltas.size < plain.size then
          out.write(2)
          raw(deltas.toByteArray)
        else
          out.write(1)
          raw(plain.toByteArray)

  end Output

  /** Reads what [[Output]] wrote. Reading past the end throws IndexOutOfBoundsException */
  private[lstore] class Input(in: Array[Byte], var at: Int = 0):
    private def byte(): Int =
      val b = in.byteAt(at) & 0xff
      at += 1
      b

    def size: Int = in.length

    def raw(n: Int): Array[Byte] =
      if n < 0 || n > in.length - at then
        throw IndexOutOfBoundsException(s"${n} bytes at ${at} of ${in.length}")
      val b = java.util.Arrays.copyOfRange(in, at, at + n)
      at += n
      b

    /** The number of elements or bytes that follow, of at least one byte each */
    def count(): Int =
      val n = varint()
      if n < 0 || n > in.length - at then
        throw IndexOutOfBoundsException(s"${n} elements at ${at} of ${in.length}")
      n.toInt

    def bytes(): Array[Byte] = raw(count())
    def string(): String     = String(bytes(), "UTF-8")
    def fixed(): Int         = (0 until 4).map(i => byte() << (8 * i)).reduce(_ | _)
    def varint(): Long       =
      var v     = 0L
      var shift = 0
      var b     = byte()
      while b >= 0x80 do
        v |= (b & 0x7fL) << shift
        shift += 7
        if shift > 63 then
          throw IndexOutOfBoundsException("a number is too long")
        b = byte()
      v | b.toLong << shift

    private def zigzag(): Long =
      val n = varint()
      (n >>> 1) ^ -(n & 1)

    def numbers(count: Int): Numbers =
      val kind = byte()
      if kind != 0 && count > in.length - at then
        throw IndexOutOfBoundsException(s"${count} numbers at ${at} of ${in.length}")
      kind match
        case 0 =>
          Numbers(count, Array(zigzag()))
        case 1 =>
          Numbers(count, Array.fill(count)(zigzag()))
        case 2 =>
          var last = 0L
          Numbers(
            count,
            Array.fill(count) {
              last += zigzag()
              last
            }
          )
        case other =>
          throw IndexOutOfBoundsException(s"numbers of kind ${other}")

  end Input

  // `count` numbers, one value standing for all when they are equal
  private[lstore] class Numbers(val count: Int, values: Array[Long]):
    /**
      * Checks that each number is from 0 to `max`. Scala.js may read a wrong element at an index
      * out of bounds, not fail
      */
    def upTo(max: Long): this.type =
      if count > 0 then
        values.foreach { v =>
          if v < 0 || v > max then
            throw IndexOutOfBoundsException(s"${v} is not from 0 to ${max}")
        }
      this

    def isConstant: Boolean = values.length == 1
    def sum: Long           =
      if isConstant then
        values(0) * count
      else
        values.sum

    def apply(i: Int): Long =
      if values.length == 1 then
        values(0)
      else
        values(i)

  // Distinct values, and the position of each element's in them
  private class Dictionary[A]:
    private val positions = mutable.LinkedHashMap.empty[A, Long]
    def of(a: A): Long    = positions.getOrElseUpdate(a, positions.size)
    def values: Seq[A]    = positions.keys.toSeq

  private[lstore] class FileTable(
      val paths: IndexedSeq[String],
      val sizes: IndexedSeq[Long],
      // The first row group of each file, and the end
      val starts: IndexedSeq[Int],
      val rows: Numbers,
      val bytes: Numbers,
      // Plus 1, 0 for none
      val ordinals: Numbers,
      val sorting: IndexedSeq[IndexedSeq[SortingColumn]],
      val sortings: Numbers
  )

  private[lstore] object FileTable:
    def encode(files: IndexedSeq[IndexedFooter]): Output =
      val out  = Output()
      var last = ""
      out.varint(files.size)
      files.foreach { f =>
        val same = last.lazyZip(f.path).takeWhile(_ == _).size
        out.varint(same)
        out.string(f.path.substring(same))
        last = f.path
      }
      out.numbers(files.map(_.size).toArray)
      out.numbers(files.map(_.rowGroups.size.toLong).toArray)
      val groups = files.flatMap(_.rowGroups)
      out.numbers(groups.map(_.numRows).toArray)
      out.numbers(groups.map(_.totalByteSize).toArray)
      out.numbers(groups.map(_.ordinal.fold(0L)(_ + 1L)).toArray)
      val sorting  = Dictionary[IndexedSeq[SortingColumn]]()
      val sortings = groups.map(g => sorting.of(g.sortingColumns)).toArray
      out.varint(sorting.values.size)
      sorting
        .values
        .foreach { cs =>
          out.varint(cs.size)
          cs.foreach { c =>
            out.varint(c.columnIdx)
            out.varint(
              (
                if c.descending then
                  1
                else
                  0
              ) | (
                if c.nullsFirst then
                  2
                else
                  0
              )
            )
          }
        }
      out.numbers(sortings)
      out

    end encode

    def decode(in: Input, rowGroups: Int): FileTable =
      val n       = in.count()
      var last    = ""
      val lengths = WireInput.SharedText(in.size)
      val paths   =
        ArraySeq.fill(n) {
          val shared = in.varint()
          if shared < 0 || shared > last.length then
            throw IndexOutOfBoundsException(s"${shared} characters of a path of ${last.length}")
          last = last.substring(0, shared.toInt) + in.string()
          // A path that repeats most of the one before takes few bytes here
          lengths.add(last.length)
          last
        }
      val sizes    = in.numbers(n)
      val counts   = in.numbers(n)
      val rows     = in.numbers(rowGroups)
      val bytes    = in.numbers(rowGroups)
      val ordinals = in.numbers(rowGroups)
      val sorting  =
        ArraySeq.fill(in.count())(
          ArraySeq.fill(in.count()) {
            val column = in.varint().toInt
            val flags  = in.varint()
            SortingColumn(column, (flags & 1) != 0, (flags & 2) != 0)
          }
        )
      if counts.upTo(rowGroups).sum != rowGroups then
        throw IndexOutOfBoundsException(s"${counts.sum} row groups, not ${rowGroups}")
      val starts = (0 until n).map(counts(_).toInt).scanLeft(0)(_ + _)
      FileTable(
        paths,
        (0 until n).map(sizes(_)),
        starts,
        rows,
        bytes,
        ordinals,
        sorting,
        in.numbers(rowGroups).upTo(sorting.size - 1)
      )

    end decode

  end FileTable

  // What the chunks of a column nearly always have in common
  private[lstore] case class Shape(
      path: Seq[String],
      physicalType: PhysicalType,
      codec: CompressionCodec,
      encodings: Seq[Encoding]
  )

  // The optional numbers of a chunk, by the bit of its flags that tells it has one
  private val optional: IndexedSeq[ColumnChunkMeta => Option[Long]] = IndexedSeq(
    _.dictionaryPageOffset,
    _.statistics.flatMap(_.nullCount),
    _.statistics.flatMap(_.distinctCount),
    _.offsetIndexOffset,
    _.offsetIndexLength.map(_.toLong),
    _.columnIndexOffset,
    _.columnIndexLength.map(_.toLong),
    _.bloomFilterOffset,
    _.bloomFilterLength.map(_.toLong)
  )

  // The flags above those of `optional`: statistics, their kind, and two bits for each exactness
  private val HasStatistics = 1L << 9
  private val IsLegacy      = 1L << 10
  private val HasMin        = 1L << 11
  private val HasMax        = 1L << 12
  private val MinExactShift = 13
  private val MaxExactShift = 15

  private def exactness(e: Option[Boolean]): Long =
    e match
      case None =>
        0
      case Some(false) =>
        1
      case Some(true) =>
        2

  private[lstore] class ChunkTable(
      shapes: IndexedSeq[Shape],
      shapeOf: Numbers,
      flags: Numbers,
      values: Numbers,
      uncompressed: Numbers,
      compressed: Numbers,
      dataPages: Numbers,
      options: IndexedSeq[Numbers],
      mins: Binaries,
      maxs: Binaries
  ):
    def chunk(i: Int): ColumnChunkMeta =
      val f                 = flags(i)
      val shape             = shapes(shapeOf(i).toInt)
      def option(k: Int)    = Option.when((f & (1L << k)) != 0)(options(k)(i))
      def exact(shift: Int) = ((f >>> shift) & 3) match
        case 0 =>
          None
        case n =>
          Some(n == 2)
      ColumnChunkMeta(
        path = shape.path,
        physicalType = shape.physicalType,
        encodings = shape.encodings,
        codec = shape.codec,
        numValues = values(i),
        totalUncompressedSize = uncompressed(i),
        totalCompressedSize = compressed(i),
        dataPageOffset = dataPages(i),
        dictionaryPageOffset = option(0),
        statistics =
          Option.when((f & HasStatistics) != 0)(
            Statistics(
              min = Option.when((f & HasMin) != 0)(mins(i)),
              max = Option.when((f & HasMax) != 0)(maxs(i)),
              nullCount = option(1),
              distinctCount = option(2),
              isMinExact = exact(MinExactShift),
              isMaxExact = exact(MaxExactShift),
              isLegacyMinMax = (f & IsLegacy) != 0
            )
          ),
        offsetIndexOffset = option(3),
        offsetIndexLength = option(4).map(_.toInt),
        columnIndexOffset = option(5),
        columnIndexLength = option(6).map(_.toInt),
        bloomFilterOffset = option(7),
        bloomFilterLength = option(8).map(_.toInt),
        filePath = None,
        isEncrypted = false
      )

    end chunk

  end ChunkTable

  // Byte strings one after another; that of element `i` starts at `starts(i)`
  private[lstore] class Binaries(lengths: Numbers, bytes: Array[Byte]):
    private val starts: Array[Int] =
      if lengths.isConstant then
        null
      else
        (0 until lengths.count).iterator.map(lengths(_).toInt).scanLeft(0)(_ + _).toArray

    def apply(i: Int): Array[Byte] =
      val from =
        if starts == null then
          lengths(i).toInt * i
        else
          starts(i)
      val until = from + lengths(i).toInt
      java.util.Arrays.copyOfRange(bytes, from, until)

  private[lstore] object ChunkTable:
    def encode(chunks: IndexedSeq[ColumnChunkMeta]): Output =
      val out                                       = Output()
      def numbers(f: ColumnChunkMeta => Long): Unit = out.numbers(chunks.map(f).toArray)
      val shapes                                    = Dictionary[Shape]()
      val shapeOf                                   =
        chunks.map(c => shapes.of(Shape(c.path, c.physicalType, c.codec, c.encodings))).toArray
      out.varint(shapes.values.size)
      shapes
        .values
        .foreach { s =>
          out.varint(s.path.size)
          s.path.foreach(out.string)
          out.varint(s.physicalType.id)
          out.varint(s.codec.id)
          out.varint(s.encodings.size)
          s.encodings.foreach(e => out.varint(e.id))
        }
      out.numbers(shapeOf)
      numbers { c =>
        val present = optional.indices.filter(k => optional(k)(c).isDefined).map(1L << _).sum
        present |
          c.statistics
            .fold(0L)(s =>
              HasStatistics | (
                if s.isLegacyMinMax then
                  IsLegacy
                else
                  0L
              ) | (
                if s.min.isDefined then
                  HasMin
                else
                  0L
              ) | (
                if s.max.isDefined then
                  HasMax
                else
                  0L
              ) | exactness(s.isMinExact) << MinExactShift |
                exactness(s.isMaxExact) << MaxExactShift
            )
      }
      numbers(_.numValues)
      numbers(_.totalUncompressedSize)
      numbers(_.totalCompressedSize)
      numbers(_.dataPageOffset)
      optional.foreach(f => numbers(f(_).getOrElse(0L)))
      def binaries(f: Statistics => Option[Array[Byte]]): Unit =
        val bs = chunks.map(_.statistics.flatMap(f).getOrElse(Array.emptyByteArray))
        out.numbers(bs.map(_.length.toLong).toArray)
        bs.foreach(out.raw)
      binaries(_.min)
      binaries(_.max)
      out

    end encode

    def decode(in: Input, count: Int): ChunkTable =
      val shapes =
        ArraySeq.fill(in.count())(
          Shape(
            Vector.fill(in.count())(in.string()),
            PhysicalType.of(in.varint().toInt),
            CompressionCodec.of(in.varint().toInt),
            Vector.fill(in.count())(Encoding.of(in.varint().toInt))
          )
        )
      val shapeOf              = in.numbers(count).upTo(shapes.size - 1)
      val flags                = in.numbers(count)
      val values               = in.numbers(count)
      val uncompressed         = in.numbers(count)
      val compressed           = in.numbers(count)
      val dataPages            = in.numbers(count)
      val options              = optional.map(_ => in.numbers(count))
      def binaries(): Binaries =
        val lengths = in.numbers(count).upTo(Int.MaxValue)
        val total   = lengths.sum
        if total > Int.MaxValue then
          throw IndexOutOfBoundsException(s"${total} bytes of statistics")
        Binaries(lengths, in.raw(total.toInt))
      ChunkTable(
        shapes,
        shapeOf,
        flags,
        values,
        uncompressed,
        compressed,
        dataPages,
        options,
        binaries(),
        binaries()
      )

    end decode

  end ChunkTable

end FooterIndex
