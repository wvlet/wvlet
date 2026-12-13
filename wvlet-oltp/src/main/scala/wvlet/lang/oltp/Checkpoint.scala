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

import wvlet.lang.api.StatusCode
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.CRC32
import wvlet.uni.util.ULID

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

/**
  * A run published to object storage: its object name under the checkpoint root, its size, its
  * newest version, and its key range, so a read skips a run that cannot hold its key.
  */
case class RunRef(name: String, size: Long, maxVersion: Long, firstKey: Bytes, lastKey: Bytes):
  /** Whether the run may hold keys in [from, until) */
  def overlaps(from: Bytes, until: Option[Bytes]): Boolean =
    lastKey >= from && until.forall(firstKey < _)

/**
  * The store's sorted runs at `version`: a read at v reads them as the log prefix 1..v when
  * `horizon` ≤ v ≤ `version`, since compaction dropped only versions shadowed at or below the
  * horizon (`Replica.lean`, `checkpoint_valid`). Runs are newest first.
  */
case class Checkpoint(version: Long, horizon: Long, runs: IndexedSeq[RunRef])

/**
  * The checkpoints and published runs of a store under `root`: `runs/<name>` and
  * `checkpoints/<version>`. Every object is created once with put-if-absent and never changed, so a
  * replica can fetch any part of a run at any time and read the same bytes.
  */
class CheckpointStore(val store: ObjectStore, val root: ObjectUri):
  import CheckpointStore.*

  private def checkpointUri(v: Long): ObjectUri = root.resolve(f"checkpoints/${v}%020d")

  /** The object of the run named `name` */
  def runUri(name: String): ObjectUri = root.resolve(s"runs/${name}")

  /** Uploads a run's entries in the block layout and returns its reference */
  def publishRun(
      entries: Iterator[Versioned],
      maxVersion: Long,
      blockBytes: Int = BlockRun.defaultBlockBytes
  ): RunRef =
    val bytes = BlockRun.encode(entries, maxVersion, blockBytes)
    val name  = s"${ULID.newULIDString}.run"
    if store.putIfAbsent(runUri(name), bytes).isEmpty then
      throw StatusCode.UNEXPECTED_STATE.newException(s"Published run ${name} already exists")
    val (offset, length, crc, _) = BlockRun.decodeFooter(
      name,
      bytes.takeRight(BlockRun.footerBytes)
    )
    val index = BlockRun.decodeIndex(
      name,
      bytes.slice(offset.toInt, offset.toInt + length),
      crc,
      maxVersion
    )
    RunRef(name, bytes.length, maxVersion, index.firstKey.getOrElse(Bytes.empty), index.lastKey)

  /**
    * Publishes `c`. Returns false when a checkpoint at its version exists already, which holds the
    * same versions and is as good.
    */
  def publish(c: Checkpoint): Boolean =
    store.putIfAbsent(checkpointUri(c.version), encode(c)).isDefined

  /** The checkpoint with the newest version, if any */
  def latest: Option[Checkpoint] = store
    .list(root.resolve("checkpoints/"))
    .flatMap(i => i.uri.key.split('/').last.toLongOption)
    .maxOption
    .map(read)

  /** The checkpoint at version `v` */
  def read(v: Long): Checkpoint = decode(checkpointUri(v).toString, store.get(checkpointUri(v)))

end CheckpointStore

object CheckpointStore:
  private val magic = 0x57564f43 // "WVOC"

  def encode(c: Checkpoint): Array[Byte] =
    val names = c.runs.map(_.name.getBytes(StandardCharsets.UTF_8))
    val size  =
      24 +
        c.runs.zip(names).map((r, n) => 28 + n.length + r.firstKey.length + r.lastKey.length).sum +
        4
    val buf = ByteBuffer.allocate(size)
    buf.putInt(magic).putLong(c.version).putLong(c.horizon)
    buf.putInt(c.runs.size)
    c.runs
      .zip(names)
      .foreach { (r, n) =>
        buf.putInt(n.length).put(n).putLong(r.size).putLong(r.maxVersion)
        buf.putInt(r.firstKey.length).put(r.firstKey.unsafeArray)
        buf.putInt(r.lastKey.length).put(r.lastKey.unsafeArray)
      }
    buf.putInt(CRC32.compute(buf.array(), 0, buf.position()))
    buf.array()

  def decode(name: String, bytes: Array[Byte]): Checkpoint =
    def corrupt(msg: String) = StatusCode
      .CORRUPTED_DATA_FILE
      .newException(s"Checkpoint ${name}: ${msg}")
    if bytes.length < 28 then
      throw corrupt("too short")
    val b = ByteBuffer.wrap(bytes)
    if b.getInt(bytes.length - 4) != CRC32.compute(bytes, 0, bytes.length - 4) then
      throw corrupt("CRC mismatch")
    if b.getInt() != magic then
      throw corrupt("bad magic")
    def chunk(): Array[Byte] =
      val a = new Array[Byte](b.getInt())
      b.get(a)
      a
    val version = b.getLong()
    val horizon = b.getLong()
    val runs    =
      IndexedSeq.fill(b.getInt()) {
        val n    = String(chunk(), StandardCharsets.UTF_8)
        val size = b.getLong()
        val maxV = b.getLong()
        RunRef(n, size, maxV, Bytes.wrap(chunk()), Bytes.wrap(chunk()))
      }
    Checkpoint(version, horizon, runs)

end CheckpointStore
