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
import wvlet.uni.cloud.storage.StorageException
import wvlet.uni.io.CRC32
import wvlet.uni.util.ULID

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets

/**
  * A run published to object storage: its object name under the checkpoint root, its size, its
  * newest version, and its key range, so a read skips a run that cannot hold its key.
  */
case class RunRef(name: String, size: Long, maxVersion: Long, firstKey: Bytes, lastKey: Bytes):
  /**
    * Whether a large transaction wrote it: its entries have no version inside, and all of them have
    * `maxVersion`
    */
  def isTxn: Boolean = name.endsWith(RunFile.txnSuffix)

  /** Whether the run may hold keys in [from, until) */
  def overlaps(from: Bytes, until: Option[Bytes]): Boolean =
    lastKey >= from && until.forall(firstKey < _)

/**
  * The files of the store's sorted runs at `version`: a read at v reads them as the log prefix 1..v
  * when `horizon` ≤ v ≤ `version`, since compaction dropped only versions shadowed at or below the
  * horizon (`Replica.lean`, `checkpoint_valid`). Runs are newest first, and a run's files are in
  * key order.
  */
case class Checkpoint(version: Long, horizon: Long, runs: IndexedSeq[RunRef])

/**
  * The checkpoints and published runs of a store under `root`: `runs/<name>` and
  * `checkpoints/<version>`. Every such object is created once with put-if-absent and never changed,
  * so a replica can fetch any part of a run at any time and read the same bytes, until [[collect]]
  * deletes it. `checkpoints/latest` holds the newest version, so [[latest]] needs no listing.
  */
class CheckpointStore(val store: ObjectStore, val root: ObjectUri):
  import CheckpointStore.*

  private def checkpointUri(v: Long): ObjectUri        = checkpointUri(f"${v}%020d")
  protected def checkpointUri(name: String): ObjectUri = root.resolve(s"checkpoints/${name}")
  private val latestUri: ObjectUri                     = root.resolve("checkpoints/latest")

  protected def newRunName(): String = s"${ULID.newULIDString}.run"

  /** The object of the run named `name` */
  def runUri(name: String): ObjectUri = root.resolve(s"runs/${name}")

  /**
    * Uploads a run's entries in the block layout, as the object `name` or a new one, and returns
    * its reference
    */
  def publishRun(
      entries: Iterator[Versioned],
      maxVersion: Long,
      blockBytes: Int = BlockRun.defaultBlockBytes,
      name: Option[String] = None
  ): RunRef =
    val run = BlockRun.encode(entries, maxVersion, blockBytes)
    val n   = name.getOrElse(newRunName())
    if store.putIfAbsent(runUri(n), run.bytes).isEmpty && name.isEmpty then
      throw StatusCode.UNEXPECTED_STATE.newException(s"Published run ${n} already exists")
    RunRef(n, run.bytes.length, maxVersion, run.firstKey, run.lastKey)

  /**
    * Uploads a run's file under its own name, unless it was published before, such as before a
    * restart: names are unique and files never change, so the object has the same bytes
    */
  def publishFile(f: RunFile): RunRef =
    if store.head(runUri(f.name)).isEmpty then
      store.putIfAbsent(runUri(f.name), f.readAll())
    RunRef(f.name, f.bytes, f.maxVersion, f.firstKey, f.lastKey)

  // The files of large transactions that a store may need which opens from the newest checkpoint, by
  // the version of the commit, or `unanswered` (`SharedTxnFiles.lean`)
  private val txnFiles = java.util.concurrent.ConcurrentHashMap[String, Long]()
  // Held by the client that uploads a file of a large transaction
  private val uploading = Object()

  /** The name of the object that a commit uploads `f` as */
  protected def txnFileName(f: RunFile): String = f.name

  /**
    * Uploads the files of a large transaction, before the log gets its record, and returns their
    * names. They stay until [[dropTxnFiles]], or until a checkpoint has the version that
    * [[keepTxnFiles]] gives them
    */
  def publishTxnFiles(files: Seq[RunFile]): Vector[String] =
    val names = files.map(txnFileName).toVector
    // Before the uploads, so that a collection which sees a file knows it, too
    keepTxnFiles(names, unanswered)
    try
      files
        .zip(names)
        .foreach { (f, n) =>
          // Only this commit uses the name, so an object that is there came from a repeated request.
          // One at a time, since the whole file is on the heap
          uploading.synchronized(store.putIfAbsent(runUri(n), f.readAll()))
        }
      names
    catch
      case e: Throwable =>
        dropTxnFiles(names)
        throw e

  /** Keeps the files of the log's record at `version` until a checkpoint has that version */
  def keepTxnFiles(names: Seq[String], version: Long): Unit = names.foreach(
    txnFiles.put(_, version)
  )

  /** Lets [[collect]] delete the files of a commit that certainly isn't in the log */
  def dropTxnFiles(names: Seq[String]): Unit = names.foreach(txnFiles.remove(_))

  /** The reference of `f` if a commit uploaded it, also in an earlier epoch */
  protected def uploadedByTxn(f: RunFile): Option[RunRef] = Option
    .when(f.name.endsWith(RunFile.txnSuffix)) {
      val it = txnFiles.keySet.iterator
      Iterator.continually(it).takeWhile(_.hasNext).map(_.next()).find(isFile(_, f))
    }
    .flatten
    .map(n => RunRef(n, f.bytes, f.maxVersion, f.firstKey, f.lastKey))

  /** Whether the object `name` was uploaded from the file `f`, or the other way around */
  protected def isFile(name: String, f: RunFile): Boolean = name == f.name

  /**
    * The published runs that neither `named` nor a large transaction needs, once the newest
    * checkpoint is at `newest`
    */
  protected def unusedRuns(named: Set[String], newest: Long): Seq[String] =
    txnFiles.values.removeIf(_ <= newest)
    runNames.filterNot(n => named.contains(n) || txnFiles.containsKey(n))

  /** The object of a file that the log's record names, for a folder that doesn't have it */
  def txnFile(f: TxnFile): Option[SharedRun] = store
    .head(runUri(f.name))
    .map(o => SharedRun(RunRef(f.name, o.size, 0, f.firstKey, f.lastKey), this))

  /**
    * Publishes `c` and points `checkpoints/latest` at it. Returns false when a checkpoint at its
    * version exists already, which holds the same versions and is as good.
    */
  def publish(c: Checkpoint): Boolean =
    val created = store.putIfAbsent(checkpointUri(c.version), encode(c)).isDefined
    store.put(latestUri, ByteBuffer.allocate(8).putLong(c.version).array())
    created

  /**
    * The checkpoint with the newest version, if any. It reads the `latest` pointer and lists the
    * checkpoints only when the pointer is missing or names a collected checkpoint.
    */
  def latest: Option[Checkpoint] =
    val pointed =
      if store.head(latestUri).isEmpty then
        None
      else
        val b = store.get(latestUri)
        if b.length == 8 then
          readOption(ByteBuffer.wrap(b).getLong())
        else
          None
    pointed.orElse(versions.lastOption.flatMap(readOption))

  /** The versions of the published checkpoints, oldest first */
  def versions: IndexedSeq[Long] =
    store
      .list(root.resolve("checkpoints/"))
      .flatMap(i => i.uri.key.split('/').last.toLongOption)
      .sorted
      .toIndexedSeq

  /** The checkpoint at version `v` */
  def read(v: Long): Checkpoint = decode(checkpointUri(v).toString, store.get(checkpointUri(v)))

  /** The checkpoint at version `v`, or None once collected */
  def readOption(v: Long): Option[Checkpoint] =
    try
      Some(read(v))
    catch
      case e: StorageException if e.isNotFound =>
        None

  /** The names of the published runs */
  def runNames: Seq[String] = store
    .list(root.resolve("runs/"))
    .map(_.uri.key.split('/').last)
    .filter(_.nonEmpty)

  /**
    * Deletes every checkpoint below `floor` but the newest, then every run no remaining checkpoint
    * names (`Checkpoints.lean`, `collect`). Checkpoints go first, so a remaining checkpoint never
    * names a deleted run. Called by one thread, the store's publishing thread, between publishes.
    *
    * @param openSince
    *   the version that the oldest open transaction reads. An archived log after it stays, since a
    *   large transaction is compared with it
    */
  def collect(floor: Long, openSince: Long = Long.MaxValue): CollectedObjects =
    val vs      = versions
    val dropped = vs.dropRight(1).filter(_ < floor)
    dropped.foreach(v => store.delete(checkpointUri(v)))
    val named = vs.filterNot(dropped.contains).flatMap(readOption).flatMap(_.runs.map(_.name)).toSet
    val runs  = unusedRuns(named, vs.lastOption.getOrElse(0L))
    runs.foreach(n => store.delete(runUri(n)))
    CollectedObjects(dropped, runs)

end CheckpointStore

/** What one [[CheckpointStore.collect]] deleted */
case class CollectedObjects(checkpoints: Seq[Long], runs: Seq[String])

/**
  * Publishes a store's runs and checkpoints to `checkpoints`, uploading each run once. Called by
  * one thread, the store's publishing thread.
  */
class CheckpointPublisher(val checkpoints: CheckpointStore):
  private var published = java.util.IdentityHashMap[Run, IndexedSeq[RunRef]]()
  private var last      = Option.empty[Checkpoint]

  /**
    * Publishes the runs of `s` as the checkpoint at its flushed version with `horizon`, or returns
    * the one published at that version before. Runs compacted since are then not uploaded: no
    * checkpoint would name them, so the collector would delete them.
    */
  def publish(s: LsmState, horizon: Long): Checkpoint = last
    .filter(_.version == s.flushedVersion)
    .orElse(checkpoints.readOption(s.flushedVersion))
    .getOrElse(upload(s, horizon))

  // The file of a large transaction doesn't have the version of the commit inside
  private def versioned(ref: RunRef, r: Run): RunRef =
    if ref.isTxn then
      ref.copy(maxVersion = r.maxVersion)
    else
      ref

  private def upload(s: LsmState, horizon: Long): Checkpoint =
    val next = java.util.IdentityHashMap[Run, IndexedSeq[RunRef]]()
    val refs = s
      .runs
      .filter(_.size > 0)
      .flatMap { r =>
        val rs = Option(published.get(r)).getOrElse(
          if r.files.isEmpty then
            IndexedSeq(checkpoints.publishRun(r.entries, r.maxVersion))
          else
            r.files.map(checkpoints.publishFile).map(versioned(_, r))
        )
        next.put(r, rs)
        rs
      }
    published = next
    val c = Checkpoint(s.flushedVersion, horizon, refs)
    checkpoints.publish(c)
    last = Some(c)
    c

end CheckpointPublisher

object CheckpointStore:
  private val magic = 0x57564f43 // "WVOC"
  // For a checkpoint with files of large transactions, whose versions older builds would read wrong
  private val txnMagic = 0x57564f44 // "WVOD"

  // The version of a commit without an answer: the log may have it at any later version
  private val unanswered = Long.MaxValue

  def encode(c: Checkpoint): Array[Byte] =
    val names = c.runs.map(_.name.getBytes(StandardCharsets.UTF_8))
    val size  =
      24 +
        c.runs.zip(names).map((r, n) => 28 + n.length + r.firstKey.length + r.lastKey.length).sum +
        4
    val buf   = ByteBuffer.allocate(size)
    val first =
      if c.runs.exists(_.isTxn) then
        txnMagic
      else
        magic
    buf.putInt(first).putLong(c.version).putLong(c.horizon)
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
    val first = b.getInt()
    if first != magic && first != txnMagic then
      throw corrupt("bad magic")
    def chunk(): Array[Byte] = TxnRecordCodec.readBytes(b)
    try
      val version = b.getLong()
      val horizon = b.getLong()
      val runs    =
        IndexedSeq.fill(TxnRecordCodec.readCount(b, 28)) {
          val n    = String(chunk(), StandardCharsets.UTF_8)
          val size = b.getLong()
          val maxV = b.getLong()
          RunRef(n, size, maxV, Bytes.wrap(chunk()), Bytes.wrap(chunk()))
        }
      Checkpoint(version, horizon, runs)
    catch
      case _: java.nio.BufferUnderflowException =>
        throw corrupt("it ends early")

end CheckpointStore
