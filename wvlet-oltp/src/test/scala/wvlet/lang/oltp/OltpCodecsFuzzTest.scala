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

import wvlet.lang.engine.ReaderFuzzTest
import wvlet.lang.oltp.table.*
import wvlet.uni.io.CRC32

import java.nio.ByteBuffer

/** The log records, messages, checkpoints, runs, and rows of the OLTP engine */
class OltpCodecsFuzzTest extends ReaderFuzzTest:
  // The tests of the JVM run in wvlet-oltp/.jvm
  override protected def corpusDir: String =
    if isScalaNative then
      "wvlet-oltp/src/test/resources/fuzz"
    else
      "../src/test/resources/fuzz"

  private val records = (1 to 3).map(v =>
    TxnRecord(
      v,
      IndexedSeq(Write(Bytes(s"key${v}"), Some(Bytes("value"))), Write(Bytes(s"gone${v}"), None))
    )
  )

  // A record whose length and checksum are those of its body, so that the body is read
  private def framed(body: Array[Byte]): Array[Byte] = ByteBuffer
    .allocate(8 + body.length)
    .putInt(body.length)
    .putInt(CRC32.compute(body, 0, body.length))
    .put(body)
    .array()

  test("should end any log record in a record or an error") {
    records.foreach(r => TxnRecordCodec.decodeAll(framed(TxnRecordCodec.encode(Seq(r)).drop(8))))
    fuzz("oltp-records").withSeedBytes(records.map(r => TxnRecordCodec.encode(Seq(r)).drop(8))*) {
      b =>
        bounded(b)(TxnRecordCodec.decodeAll(framed(b)))
    }
    fuzz("oltp-log").withSeedBytes(TxnRecordCodec.encode(records)) { b =>
      bounded(b)(TxnRecordCodec.decodeAll(b))
    }
  }

  test("should end any message between nodes in a value or an error") {
    val request = CommitRequest(
      Isolation.SI,
      3,
      IndexedSeq(Bytes("a")),
      IndexedSeq(KeyRange(Bytes("a"), Some(Bytes("b"))), KeyRange(Bytes("c"), None)),
      records.head.writes
    )
    val seeds = Seq(
      0.toByte +: ReplicaWire.encodeRequest(request),
      1.toByte +: LogNodeWire.encodeSeal(Some(SealReply(1, "disk", 2, 0, 5))),
      1.toByte +: LogNodeWire.encodeSeal(None),
      2.toByte +: LogNodeWire.encodeDelivery(DeliveryReply("disk", Delivery.Stale(1, 2))),
      2.toByte +: LogNodeWire.encodeDelivery(DeliveryReply("disk", Delivery.Taken(1))),
      3.toByte +: LogNodeWire.encodeInfo(LogNodeInfo("disk", Some("log")))
    )
    def read(b: Array[Byte]): Any =
      val message = b.drop(1)
      (b(0) & 0xff) % 4 match
        case 0 =>
          ReplicaWire.decodeRequest(message)
        case 1 =>
          LogNodeWire.decodeSeal(message)
        case 2 =>
          LogNodeWire.decodeDelivery(message)
        case _ =>
          LogNodeWire.decodeInfo(message)
    seeds.foreach(read)
    fuzz("oltp-messages").withSeedBytes(seeds*) { b =>
      if b.nonEmpty then
        bounded(b)(read(b))
    }
  }

  test("should end any checkpoint in a checkpoint or an error") {
    val checkpoint = Checkpoint(9, 3, IndexedSeq(RunRef("a.run", 100, 9, Bytes("a"), Bytes("k"))))
    fuzz("oltp-checkpoint").withSeedBytes(CheckpointStore.encode(checkpoint)) { b =>
      bounded(b)(CheckpointStore.decode("c", sealedBytes(b)))
    }
  }

  private class BytesRun(bytes: Array[Byte]) extends PagedRun("x", BlockCache(1L << 20)):
    override protected def fileSize: Long                                = bytes.length
    override protected def fetch(offset: Long, length: Int): Array[Byte] = bytes.slice(
      offset.toInt,
      offset.toInt + length
    )

    def lastKey: Bytes   = root.lastKey
    def size: Long       = root.entries
    def maxVersion: Long = root.maxVersion

  private val entries = (0 until 40).map(i =>
    Versioned(Bytes(f"k${i}%03d"), 1 + i % 3, Option.when(i % 5 != 0)(Bytes("v" * i)))
  )

  test("should end any run in rows or an error") {
    def read(b: Array[Byte]): Any =
      val run = BytesRun(b)
      run.get(Bytes("k007"), 9)
      run.scan(Bytes("k001"), None, 9).size
    val runs = Seq(
      BlockRun.encode(entries.iterator, 3, blockBytes = 100).bytes,
      OldRunFiles.published(3, entries, 7)
    )
    runs.foreach(read)
    fuzz("oltp-run").withMaxLength(8192).withSeedBytes(runs*)(b => bounded(b)(read(b)))
  }

  test("should end any part of a run in a value or an error") {
    val run    = BlockRun.encode(entries.iterator, 3, blockBytes = 100).bytes
    val footer = BlockRun.decodeFooter("x", run.takeRight(BlockRun.footerBytes))
    val root   = run.slice(footer.root.offset.toInt, footer.root.offset.toInt + footer.root.length)
    val leaves = BlockRun.decodeRoot("x", footer, root).leaves
    val leafAt = leaves.ref(0)
    val leaf   = run.slice(leafAt.offset.toInt, leafAt.offset.toInt + leafAt.length)
    val block  = run.take(BlockRun.decodeLeaf("x", leafAt, leaf).refs.ref(0).length)
    // Their checksums are made right
    def read(b: Array[Byte]): Any =
      val part = b.drop(1)
      val ref  = BlockRun.BlockRef(0, part.length, CRC32.compute(part, 0, part.length))
      def readRefs(refs: BlockRun.Block): Unit = (0 until refs.size).foreach { i =>
        refs.key(i)
        refs.ref(i)
      }
      (b(0) & 0xff) % 4 match
        case 0 =>
          val blocks = BlockRun.decodeBlock("x", ref, part)
          (0 until blocks.size).foreach(blocks.entry)
        case 1 =>
          val l = BlockRun.decodeLeaf("x", ref, part)
          l.mayContain(Bytes("k001"))
          readRefs(l.refs)
        case 2 =>
          readRefs(BlockRun.decodeRoot("x", BlockRun.Footer(ref, 3, isV1 = false), part).leaves)
        case _ =>
          readRefs(BlockRun.decodeRoot("x", BlockRun.Footer(ref, 3, isV1 = true), part).leaves)
    val old       = OldRunFiles.published(3, entries, 7)
    val oldFooter = BlockRun.decodeFooter("x", old.takeRight(BlockRun.footerBytes))
    val index     = old.slice(
      oldFooter.root.offset.toInt,
      oldFooter.root.offset.toInt + oldFooter.root.length
    )
    val seeds = Seq(block, leaf, root, index).zipWithIndex.map((b, i) => i.toByte +: b)
    seeds.foreach(read)
    fuzz("oltp-run-parts").withSeedBytes(seeds*) { b =>
      if b.nonEmpty then
        bounded(b)(read(b))
    }
  }

  test("should end any stored row in values or an error") {
    val columns = ColumnType.values.map(t => OltpColumn(t.toString, t)).toSeq
    val table   = OltpTable("t", columns, Seq("Text", "Int8"))
    val row     = columns
      .map(
        _.tpe match
          case ColumnType.Int8 =>
            1L
          case ColumnType.Int4 =>
            2
          case ColumnType.Float8 =>
            1.5
          case ColumnType.Bool =>
            true
          case ColumnType.Text =>
            "text"
      )
      .toArray[Any]
    val key = table.keyOfRow(row).toArray
    table.decodeRow(Bytes.wrap(key), table.encodeRow(row)).toSeq shouldBe row.toSeq
    fuzz("oltp-rows")
      .withSeedBytes(key.length.toByte +: (key ++ table.encodeRow(row).toArray))
      .withExpectedCases {
        case _: TableError                        =>
        case _: wvlet.lang.api.WvletLangException =>
      } { b =>
        if b.nonEmpty then
          val (k, v) = b.drop(1).splitAt(b(0) & 0xff)
          bounded(b)(table.decodeRow(Bytes.wrap(k), Bytes.wrap(v)))
      }
  }

end OltpCodecsFuzzTest
