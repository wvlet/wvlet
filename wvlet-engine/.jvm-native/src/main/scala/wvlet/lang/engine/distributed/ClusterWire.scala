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

import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.exec.WireInput

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream

/**
  * The binary messages of the cluster's control plane ([[CoordinatorApi]]) and of page fetches
  * ([[FetchResult]]), as sent over HTTP. Each message starts with [[ClusterWire.Version]]; a peer
  * of another build is rejected, as fragments are.
  */
object ClusterWire:
  final val Version: Int = 14

  /** Write a message with `f` */
  def write(f: DataOutputStream => Unit): Array[Byte] =
    val bytes = ByteArrayOutputStream()
    val out   = DataOutputStream(bytes)
    out.writeInt(Version)
    f(out)
    out.flush()
    bytes.toByteArray

  /** Read a message written by [[write]] with `f` */
  def read[A](bytes: Array[Byte])(f: WireInput.Message => A): A =
    WireInput.reading("A message of the cluster") {
      val in = WireInput.Message(bytes)
      val v  = in.readInt()
      if v != Version then
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"Cluster message version ${v} is not ${Version}: workers and coordinator must run the same build"
          )
      f(in)
    }

  def writeAttempt(out: DataOutputStream, a: AttemptId): Unit =
    out.writeUTF(a.query)
    out.writeInt(a.stage)
    out.writeInt(a.task)
    out.writeInt(a.attempt)

  def readAttempt(in: DataInputStream): AttemptId = AttemptId(
    in.readUTF(),
    in.readInt(),
    in.readInt(),
    in.readInt()
  )

  def writeTask(out: DataOutputStream, t: ProducerTask): Unit =
    out.writeUTF(t.query)
    out.writeInt(t.stage)
    out.writeInt(t.task)

  def readTask(in: DataInputStream): ProducerTask = ProducerTask(
    in.readUTF(),
    in.readInt(),
    in.readInt()
  )

  def writeWorker(out: DataOutputStream, w: WorkerInfo): Unit =
    out.writeUTF(w.id)
    out.writeUTF(w.address)

  def readWorker(in: DataInputStream): WorkerInfo = WorkerInfo(in.readUTF(), in.readUTF())

  def writeLoad(out: DataOutputStream, l: WorkerLoad): Unit =
    out.writeLong(l.heapUsedBytes)
    out.writeLong(l.heapMaxBytes)
    out.writeLong(l.exchangeBytes)
    out.writeLong(l.spilledBytes)
    out.writeInt(l.queryBytes.size)
    l.queryBytes
      .foreach { (query, bytes) =>
        out.writeUTF(query)
        out.writeLong(bytes)
      }

  def readLoad(in: DataInputStream): WorkerLoad = WorkerLoad(
    in.readLong(),
    in.readLong(),
    in.readLong(),
    in.readLong(),
    Seq.fill(WireInput.count(in))(in.readUTF() -> in.readLong()).toMap
  )

  def writeRegistration(out: DataOutputStream, r: WorkerRegistration): Unit =
    writeWorker(out, r.worker)
    out.writeInt(r.slots)
    out.writeInt(r.threads)
    out.writeUTF(r.build)
    writeFolder(out, r.exchange)

  def readRegistration(in: DataInputStream): WorkerRegistration = WorkerRegistration(
    readWorker(in),
    in.readInt(),
    in.readInt(),
    in.readUTF(),
    readFolder(in)
  )

  /** A folder of an object store. It never holds credentials */
  def writeFolder(out: DataOutputStream, d: Option[ObjectDatabase]): Unit =
    out.writeBoolean(d.isDefined)
    d.foreach(d => writeBytes(out, FragmentCodec.encodeFolder(d)))

  def readFolder(in: DataInputStream): Option[ObjectDatabase] =
    Option.when(in.readBoolean())(FragmentCodec.decodeFolder(readBytes(in)))

  def writeInts(out: DataOutputStream, xs: Seq[Int]): Unit =
    out.writeInt(xs.size)
    xs.foreach(out.writeInt)

  def readInts(in: DataInputStream): IndexedSeq[Int] =
    IndexedSeq.fill(WireInput.count(in))(in.readInt())

  def writePartitioning(out: DataOutputStream, p: ExchangePartitioning): Unit =
    p match
      case ExchangePartitioning.Hash(keys, buckets) =>
        out.writeByte(0)
        writeInts(out, keys)
        out.writeInt(buckets)
      case ExchangePartitioning.Broadcast =>
        out.writeByte(1)
      case ExchangePartitioning.Gather =>
        out.writeByte(2)
      case r: ExchangePartitioning.Range =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Range partitioning can't be sent to another process yet: ${r}")

  def readPartitioning(in: DataInputStream): ExchangePartitioning =
    in.readByte() match
      case 0 =>
        val keys = readInts(in)
        ExchangePartitioning.Hash(keys, in.readInt())
      case 1 =>
        ExchangePartitioning.Broadcast
      case 2 =>
        ExchangePartitioning.Gather
      case t =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown partitioning tag ${t}")

  /**
    * A planned query's stages with their fragments, to journal under `durable`: none may run only
    * in this process
    */
  def writePlan(out: DataOutputStream, p: ClusterPlan): Unit =
    out.writeInt(p.stages.stages.size)
    p.stages
      .stages
      .foreach { s =>
        out.writeInt(s.id)
        writePartitioning(out, s.output)
        out.writeInt(s.tasks)
        out.writeInt(s.inputs.size)
        s.inputs
          .foreach { i =>
            out.writeInt(i.stage)
            out.writeByte(i.mode.ordinal)
          }
        out.writeBoolean(s.replayable)
        out.writeBoolean(s.broadcastCandidate)
        out.writeBoolean(s.verifyBroadcast)
        val f = p.fragments(s.id)
        out.writeInt(f.length)
        out.write(f)
      }

  def readPlan(in: DataInputStream): ClusterPlan =
    val stages =
      IndexedSeq.fill(WireInput.count(in)) {
        val id     = in.readInt()
        val output = readPartitioning(in)
        val tasks  = in.readInt()
        val inputs =
          IndexedSeq.fill(WireInput.count(in))(
            StageInput(in.readInt(), ExchangeMode.fromOrdinal(in.readByte()))
          )
        val replay   = in.readBoolean()
        val cand     = in.readBoolean()
        val verify   = in.readBoolean()
        val fragment = readBytes(in)
        (
          QueryStage(
            id,
            FragmentCodec.decode(fragment),
            output,
            tasks,
            inputs,
            replay,
            cand,
            verify
          ),
          fragment
        )
      }
    ClusterPlan(StagePlan(stages.map(_._1)), stages.map(_._2), LocalObjects.table(), Map.empty)

  end readPlan

  /** A lease for a worker in another process: its fragment must not refer to local objects */
  def writeLease(out: DataOutputStream, l: TaskLease): Unit =
    writeAttempt(out, l.attempt)
    out.writeInt(l.fragment.length)
    out.write(l.fragment)
    out.writeInt(l.tasks)
    writePartitioning(out, l.output)
    out.writeInt(l.inputs.size)
    l.inputs
      .toSeq
      .sortBy(_._1)
      .foreach { (stage, streams) =>
        out.writeInt(stage)
        out.writeInt(streams.size)
        streams.foreach { (task, bucket) =>
          out.writeInt(task)
          out.writeInt(bucket)
        }
      }
    out.writeBoolean(l.readers.nonEmpty)
    l.readers.foreach(writeReaders(out, _))
    out.writeByte(l.durability.ordinal)
    out.writeInt(l.pageRows)
    out.writeInt(l.chunkRows.getOrElse(-1))
    out.writeInt(l.keyColumns.size)
    l.keyColumns.foreach(out.writeInt)
    out.writeInt(l.keyBloomWords)
    out.writeBoolean(l.inputsCommitted)
    out.writeBoolean(l.write.isDefined)
    l.write.foreach(writeTaskWrite(out, _))

  private def writeTaskWrite(out: DataOutputStream, w: TaskWrite): Unit =
    out.writeUTF(w.prefix)
    writeBytes(out, FragmentCodec.encodeSink(w.sink))

  private def readTaskWrite(in: DataInputStream): TaskWrite = TaskWrite(
    in.readUTF(),
    FragmentCodec.decodeSink(readBytes(in))
  )

  def writeFiles(out: DataOutputStream, files: Seq[WrittenFile]): Unit = writeBytes(
    out,
    FragmentCodec.encodeFiles(files)
  )

  def readFiles(in: DataInputStream): Seq[WrittenFile] = FragmentCodec.decodeFiles(readBytes(in))

  def writeUsage(out: DataOutputStream, u: ResourceUsage): Unit =
    def number(n: Option[Long]): Unit =
      out.writeBoolean(n.isDefined)
      n.foreach(out.writeLong)
    number(u.cpuNanos)
    number(u.inputRows)
    number(u.inputBytes)
    number(u.spilledBytes)
    number(u.peakMemoryBytes)

  def readUsage(in: DataInputStream): ResourceUsage =
    def number(): Option[Long] = Option.when(in.readBoolean())(in.readLong())
    ResourceUsage(number(), number(), number(), number(), number())

  /** The files of an attempt, as the exchange store keeps them */
  def writeTaskFiles(out: DataOutputStream, f: TaskFiles): Unit =
    out.writeUTF(f.prefix)
    writeFiles(out, f.files)

  def readTaskFiles(in: DataInputStream): TaskFiles = TaskFiles(in.readUTF(), readFiles(in))

  def readLease(in: DataInputStream): TaskLease =
    val attempt  = readAttempt(in)
    val fragment = readBytes(in)
    val tasks    = in.readInt()
    val output   = readPartitioning(in)
    val inputs   =
      Seq
        .fill(WireInput.count(in)) {
          val stage = in.readInt()
          stage -> IndexedSeq.fill(WireInput.count(in))((in.readInt(), in.readInt()))
        }
        .toMap
    val readers = Option.when(in.readBoolean())(readReaders(in))
    TaskLease(
      attempt,
      fragment,
      LocalObjects.none,
      tasks,
      output,
      inputs,
      readers,
      ExchangeDurability.fromOrdinal(in.readByte()),
      in.readInt(),
      Some(in.readInt()).filter(_ >= 0),
      IndexedSeq.fill(WireInput.count(in))(in.readInt()),
      in.readInt(),
      in.readBoolean(),
      Option.when(in.readBoolean())(readTaskWrite(in))
    )

  end readLease

  def writeStats(out: DataOutputStream, stats: IndexedSeq[BucketStats]): Unit =
    out.writeInt(stats.size)
    stats.foreach { s =>
      out.writeInt(s.bucket)
      out.writeLong(s.pages)
      out.writeLong(s.rows)
      out.writeLong(s.bytes)
    }

  def readStats(in: DataInputStream): IndexedSeq[BucketStats] =
    IndexedSeq.fill(WireInput.count(in))(
      BucketStats(in.readInt(), in.readLong(), in.readLong(), in.readLong())
    )

  def writeKeys(out: DataOutputStream, keys: Option[KeyStats], packed: Boolean = false): Unit =
    out.writeBoolean(keys.nonEmpty)
    keys.foreach { k =>
      out.writeLong(k.min)
      out.writeLong(k.max)
      out.writeInt(k.keys.fold(-1)(_.size))
      k.keys.foreach(_.foreach(out.writeLong))
      out.writeBoolean(k.bloom.nonEmpty || k.packed.nonEmpty)
      k.packed match
        case Some(p) =>
          p.write(out)
        case None =>
          k.bloom.foreach(_.write(out, packed))
    }

  /** The keys of a build task's columns, by column. `packed`: see [[KeyBloom.write]] */
  def writeKeyColumns(
      out: DataOutputStream,
      keys: Map[Int, KeyStats],
      packed: Boolean = false
  ): Unit =
    out.writeInt(keys.size)
    keys
      .toSeq
      .sortBy(_._1)
      .foreach { (c, k) =>
        out.writeInt(c)
        writeKeys(out, Some(k), packed)
      }

  def readKeyColumns(in: WireInput.Message): Map[Int, KeyStats] =
    Seq
      .fill(WireInput.count(in)) {
        val c = in.readInt()
        c -> readKeys(in).get
      }
      .toMap

  def readKeys(in: WireInput.Message): Option[KeyStats] =
    Option.when(in.readBoolean()) {
      val min  = in.readLong()
      val max  = in.readLong()
      val n    = in.readInt()
      val keys =
        Option.when(n >= 0)(
          IndexedSeq.fill(WireInput.checkCount(n, 8, in.available()))(in.readLong())
        )
      Option.when(in.readBoolean())(KeyBloom.readPacked(in)) match
        case Some(Right(p)) =>
          KeyStats(min, max, keys, packed = Some(p))
        case b =>
          KeyStats(min, max, keys, b.flatMap(_.left.toOption))
    }

  def writeLocation(out: DataOutputStream, l: ProducerLocation): Unit =
    l match
      case ProducerLocation.At(w, attempt) =>
        out.writeByte(0)
        writeWorker(out, w)
        out.writeInt(attempt)
      case ProducerLocation.Wait =>
        out.writeByte(1)
      case ProducerLocation.Stopped(message, retry) =>
        out.writeByte(2)
        writeText(out, message)
        out.writeBoolean(retry)
      case ProducerLocation.Stored(attempt) =>
        out.writeByte(3)
        out.writeInt(attempt)

  def readLocation(in: DataInputStream): ProducerLocation =
    in.readByte() match
      case 0 =>
        ProducerLocation.At(readWorker(in), in.readInt())
      case 1 =>
        ProducerLocation.Wait
      case 2 =>
        ProducerLocation.Stopped(readText(in), in.readBoolean())
      case 3 =>
        ProducerLocation.Stored(in.readInt())
      case t =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown location tag ${t}")

  // The consumers of each output bucket
  private def writeReaders(out: DataOutputStream, readers: IndexedSeq[Set[String]]): Unit =
    out.writeInt(readers.size)
    readers.foreach { r =>
      out.writeInt(r.size)
      r.toSeq.sorted.foreach(out.writeUTF)
    }

  private def readReaders(in: DataInputStream): IndexedSeq[Set[String]] =
    IndexedSeq.fill(WireInput.count(in))(Seq.fill(WireInput.count(in))(in.readUTF()).toSet)

  def writeHeartbeat(out: DataOutputStream, r: HeartbeatReply): Unit =
    out.writeInt(r.endedQueries.size)
    r.endedQueries.toSeq.sorted.foreach(out.writeUTF)
    out.writeBoolean(r.known)
    out.writeInt(r.readers.size)
    r.readers
      .toSeq
      .sortBy(_._1.toString)
      .foreach { (a, readers) =>
        writeAttempt(out, a)
        writeReaders(out, readers)
      }
    out.writeBoolean(r.released)

  def readHeartbeat(in: DataInputStream): HeartbeatReply =
    val ended   = Seq.fill(WireInput.count(in))(in.readUTF()).toSet
    val known   = in.readBoolean()
    val readers = Seq.fill(WireInput.count(in))(readAttempt(in) -> readReaders(in)).toMap
    HeartbeatReply(ended, known, readers, released = in.readBoolean())

  /** A task failure: its status code and message, re-made as a [[WvletLangException]] */
  def writeError(out: DataOutputStream, e: Throwable): Unit =
    val code =
      e match
        case w: WvletLangException =>
          w.statusCode
        case _ =>
          StatusCode.QUERY_EXECUTION_FAILURE
    out.writeUTF(code.name)
    writeText(out, s"${Option(e.getMessage).getOrElse(e.getClass.getName)}")

  def readError(in: DataInputStream): WvletLangException =
    val name = in.readUTF()
    val code = StatusCode.values.find(_.name == name).getOrElse(StatusCode.QUERY_EXECUTION_FAILURE)
    code.newException(readText(in))

  private def writeBytes(out: DataOutputStream, b: Array[Byte]): Unit =
    out.writeInt(b.length)
    out.write(b)

  private def readBytes(in: DataInputStream): Array[Byte] = WireInput.bytes(in)

  /** Text longer than writeUTF's 64 KB limit (error messages, plans) */
  def writeText(out: DataOutputStream, s: String): Unit = writeBytes(
    out,
    s.getBytes(java.nio.charset.StandardCharsets.UTF_8)
  )

  def readText(in: DataInputStream): String = String(
    readBytes(in),
    java.nio.charset.StandardCharsets.UTF_8
  )

  /** A fetch answer: pages as their checked bytes ([[ExchangePage.read]] verifies each) */
  def writeFetch(out: DataOutputStream, r: FetchResult): Unit =
    r match
      case FetchResult.Pages(pages, next, finished) =>
        out.writeByte(0)
        out.writeLong(next)
        out.writeBoolean(finished)
        out.writeInt(pages.size)
        pages.foreach { p =>
          out.writeInt(p.size)
          out.write(p.bytes)
        }
      case FetchResult.Gone =>
        out.writeByte(1)
      case FetchResult.UnknownAttempt =>
        out.writeByte(2)

  def readFetch(in: DataInputStream): FetchResult =
    in.readByte() match
      case 0 =>
        val next     = in.readLong()
        val finished = in.readBoolean()
        val pages    =
          IndexedSeq.fill(WireInput.count(in)) {
            ExchangePage.read(readBytes(in))
          }
        FetchResult.Pages(pages, next, finished)
      case 1 =>
        FetchResult.Gone
      case 2 =>
        FetchResult.UnknownAttempt
      case t =>
        throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown fetch answer tag ${t}")

end ClusterWire
