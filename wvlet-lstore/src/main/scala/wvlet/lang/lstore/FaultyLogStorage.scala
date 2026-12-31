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

import java.io.IOException
import scala.collection.mutable
import scala.util.Random
import scala.util.control.NonFatal

/** A storage call that a [[FaultPlan]] can fail */
enum StorageCall:
  case Read
  case List
  case PutIfAbsent
  case Put

/** What [[FaultyLogStorage]] does to one call */
enum StorageFault:
  /** Nothing happens; the caller gets an I/O error */
  case FailBefore

  /** The write lands, but the caller gets an I/O error, as on a lost acknowledgement */
  case DropAck

  /** The write lands only after a later write; the caller gets an I/O error now */
  case Delay

  /** The write lands now, and lands again after a later write */
  case Duplicate

  /** The process dies before the call does anything */
  case CrashBefore

  /** The write lands, then the process dies before it sees the result */
  case CrashAfter

  /**
    * The first half of the write lands, then the process dies: what a power loss leaves of a write
    * that was never synced. Durable storage never leaves this, so only scripted plans inject it, to
    * show what a commit naming such a file would read
    */
  case CrashTorn

/** Decides the fault, if any, for each call of a [[FaultyLogStorage]] */
trait FaultPlan:
  def next(call: StorageCall, path: String): Option[StorageFault]

object FaultPlan:
  /** No faults */
  val none: FaultPlan = (_, _) => None

  /** The given faults for the first calls, in order (None for a normal call), then no faults */
  def scripted(faults: Option[StorageFault]*): FaultPlan =
    val queue = mutable.Queue.from(faults)
    (_, _) =>
      queue.synchronized(
        if queue.isEmpty then
          None
        else
          queue.dequeue()
      )

  /**
    * Faults drawn from a seeded random generator, so a failing run can be replayed: each write gets
    * `writeFault` with probability `writeRate`, and each read or list fails with probability
    * `readFailureRate`. Crashes come only from `crashRate`.
    */
  def random(
      seed: Long,
      writeRate: Double = 0.2,
      readFailureRate: Double = 0.05,
      crashRate: Double = 0.0
  ): FaultPlan =
    val rand        = Random(seed)
    val writeFaults = Vector(
      StorageFault.FailBefore,
      StorageFault.DropAck,
      StorageFault.Delay,
      StorageFault.Duplicate
    )
    (call, _) =>
      rand.synchronized {
        val r = rand.nextDouble()
        call match
          case StorageCall.Read | StorageCall.List =>
            if r < crashRate then
              Some(StorageFault.CrashBefore)
            else if r < crashRate + readFailureRate then
              Some(StorageFault.FailBefore)
            else
              None
          case StorageCall.PutIfAbsent | StorageCall.Put =>
            if r < crashRate then
              Some(
                if rand.nextBoolean() then
                  StorageFault.CrashBefore
                else
                  StorageFault.CrashAfter
              )
            else if r < crashRate + writeRate then
              Some(writeFaults(rand.nextInt(writeFaults.size)))
            else
              None
      }

  end random

end FaultPlan

/** An I/O error injected by [[FaultyLogStorage]]; the call may or may not have landed */
class InjectedStorageFault(val fault: StorageFault, call: StorageCall, path: String)
    extends IOException(s"Injected ${fault} on ${call} ${path}")

/**
  * The process using a [[FaultyLogStorage]] died. Not an IOException, so code that recovers from
  * I/O errors doesn't catch it
  */
class SimulatedCrash(val call: StorageCall, val path: String)
    extends RuntimeException(s"Simulated crash at ${call} ${path}")

/**
  * Wraps another storage and injects the faults of `plan`: lost acknowledgements, delayed and
  * duplicated writes, failed calls, and crashes between steps. Delayed and duplicated writes are
  * held back and land after the next write through this storage, or at [[releaseHeld]].
  *
  * After a crash every call throws [[SimulatedCrash]], as the process is gone; held writes can
  * still land through [[releaseHeld]], as a request already sent can.
  */
class FaultyLogStorage(underlying: LogStorage, plan: FaultPlan) extends LogStorage:
  private val held     = mutable.Queue.empty[() => Unit]
  private val injected = mutable.Map.empty[StorageFault, Int].withDefaultValue(0)
  @volatile
  private var isCrashed = false

  /** True after a crash fault */
  def crashed: Boolean = isCrashed

  /** How many times each fault was injected */
  def injectedCounts: Map[StorageFault, Int] = synchronized(injected.toMap)

  /** Lands every held write, as the network eventually delivers them */
  def releaseHeld(): Unit =
    val writes = synchronized(held.dequeueAll(_ => true))
    writes.foreach(landHeld)

  override def read(path: String): Option[Array[Byte]] =
    beforeCall(StorageCall.Read, path)
    underlying.read(path)

  override def readRange(path: String, offset: Long, length: Long): Option[Array[Byte]] =
    beforeCall(StorageCall.Read, path)
    underlying.readRange(path, offset, length)

  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] =
    beforeCall(StorageCall.List, prefix)
    underlying.list(prefix, after, limit)

  /** Faults as a [[read]] does */
  override def info(path: String): Option[LogFileInfo] =
    beforeCall(StorageCall.Read, path)
    underlying.info(path)

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    val copy = bytes.clone()
    write(
      StorageCall.PutIfAbsent,
      path,
      () => underlying.putIfAbsent(path, copy),
      () => underlying.putIfAbsent(path, copy.take(copy.length / 2))
    )

  override def put(path: String, bytes: Array[Byte]): Unit =
    val copy = bytes.clone()
    write(
      StorageCall.Put,
      path,
      () => underlying.put(path, copy),
      () => underlying.put(path, copy.take(copy.length / 2))
    )

  /** Faults as a [[put]] does */
  override def delete(path: String): Unit = write(
    StorageCall.Put,
    path,
    () => underlying.delete(path),
    () => underlying.delete(path)
  )

  private def beforeCall(call: StorageCall, path: String): Option[StorageFault] =
    if isCrashed then
      throw SimulatedCrash(call, path)
    val fault = plan.next(call, path)
    fault.foreach(f => synchronized(injected(f) += 1))
    fault match
      case Some(StorageFault.CrashBefore) =>
        isCrashed = true
        throw SimulatedCrash(call, path)
      case Some(f) if call == StorageCall.Read || call == StorageCall.List =>
        throw InjectedStorageFault(f, call, path)
      case Some(StorageFault.FailBefore) =>
        throw InjectedStorageFault(StorageFault.FailBefore, call, path)
      case other =>
        other

  // `torn` writes part of the bytes, for CrashTorn
  private def write[A](call: StorageCall, path: String, run: () => A, torn: () => Any): A =
    LogStorage.checkPath(path)
    val fault  = beforeCall(call, path)
    val before = synchronized(held.dequeueAll(_ => true))
    try
      fault match
        case Some(StorageFault.Delay) =>
          synchronized(held.enqueue(() => run()))
          throw InjectedStorageFault(StorageFault.Delay, call, path)
        case Some(StorageFault.DropAck) =>
          run()
          throw InjectedStorageFault(StorageFault.DropAck, call, path)
        case Some(StorageFault.Duplicate) =>
          val result = run()
          synchronized(held.enqueue(() => run()))
          result
        case Some(StorageFault.CrashAfter) =>
          run()
          isCrashed = true
          throw SimulatedCrash(call, path)
        case Some(StorageFault.CrashTorn) =>
          torn()
          isCrashed = true
          throw SimulatedCrash(call, path)
        case _ =>
          run()
    finally before.foreach(landHeld)

  // A held write's result is never seen: its caller already got an error or a result
  private def landHeld(w: () => Unit): Unit =
    try
      w()
    catch
      case NonFatal(_) =>
        ()

  override def removeTemporary(cutoffMillis: Long): Seq[(String, Long)] = underlying
    .removeTemporary(cutoffMillis)

end FaultyLogStorage
