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

import scala.collection.mutable.ArrayBuffer

/**
  * A reference implementation of the exchange protocol of `design/distributed.md` for one (producer
  * task, bucket) edge: producer attempts with a memory buffer and a spool, a consumer with a
  * sequence token, and a first-commit-wins marker. It stands in for the shipping exchange until one
  * exists; `ExchangeConformanceTest` replays the Lean model's traces against it.
  */
object ExchangeReference:

  /** Durability levels: `none`, `local`, and `durable`. */
  enum Level:
    case None,
      Local,
      Durable

  object Level:
    def of(name: String): Level =
      name match
        case "none" =>
          Level.None
        case "local" =>
          Level.Local
        case "durable" =>
          Level.Durable

  /** A producer's answer to an event; `NoAnswer` for events that send none. */
  enum Response:
    case NoAnswer
    case Pages(seqs: List[Int])
    case Gone
    case Unknown
    case Commit(won: Boolean)

  /**
    * One producer attempt. Pages below `released` were dropped after an ack (level `none` only).
    */
  class Attempt(level: Level, pages: Int, cap: Int):
    var alive: Boolean          = true
    var produced: Int           = 0
    val mem: ArrayBuffer[Int]   = ArrayBuffer.empty
    val spool: ArrayBuffer[Int] = ArrayBuffer.empty
    var released: Int           = 0

    def produce(): Unit =
      if alive && produced < pages then
        val seq       = produced
        val fitsInMem = mem.size < cap
        if fitsInMem then
          mem += seq
        if level != Level.None || !fitsInMem then
          spool += seq
        produced += 1

    def spill(): Unit =
      if alive && mem.nonEmpty then
        val seq = mem.remove(0)
        if level == Level.None then
          spool += seq

    def lose(): Unit =
      alive = false
      mem.clear()
      if level != Level.Durable then
        spool.clear()

    def ack(token: Int): Unit =
      if alive then
        mem.filterInPlace(_ >= token)
        if level == Level.None then
          spool.filterInPlace(_ >= token)
          released = released.max(token)

    def readable(seq: Int): Boolean = mem.contains(seq) || spool.contains(seq)

    def serve(token: Int, batch: Int): List[Int] = (token until token + batch)
      .takeWhile(readable)
      .toList

  end Attempt

  /**
    * One (producer task, bucket) edge: the task's attempts, the consumer's token and pages, and the
    * task's commit marker. Each method applies one event of the Lean model.
    */
  class Edge(val level: Level, pages: Int, cap: Int, batch: Int):
    val attempts: ArrayBuffer[Attempt] = ArrayBuffer.empty
    var next: Int                      = 0
    val received: ArrayBuffer[Int]     = ArrayBuffer.empty
    var marker: Option[Int]            = scala.None
    var failed: Boolean                = false

    private def attempt(a: Int): Option[Attempt] = attempts.lift(a)

    def start(): Response =
      if !failed then
        attempts += Attempt(level, pages, cap)
      Response.NoAnswer

    def produce(a: Int): Response = onAttempt(a)(_.produce())
    def spill(a: Int): Response   = onAttempt(a)(_.spill())
    def lose(a: Int): Response    = onAttempt(a)(_.lose())

    private def onAttempt(a: Int)(f: Attempt => Unit): Response =
      if !failed then
        attempt(a).foreach(f)
      Response.NoAnswer

    def fetch(a: Int, token: Int): Response =
      attempt(a) match
        case Some(x) if !failed && token <= next =>
          if !x.alive && !(level == Level.Durable && marker.contains(a)) then
            Response.Unknown
          else if token < x.released then
            failed = true
            Response.Gone
          else
            x.ack(token)
            val seqs = x.serve(token, batch)
            seqs.foreach { seq =>
              if seq == next then
                received += seq
                next += 1
            }
            Response.Pages(seqs)
        case _ =>
          Response.NoAnswer

    def loseConsumer(): Response =
      if !failed then
        next = 0
        received.clear()
      Response.NoAnswer

    def commit(a: Int): Response =
      if failed then
        Response.NoAnswer
      else
        attempt(a) match
          case Some(x) if x.alive && x.produced == pages && marker.isEmpty =>
            marker = Some(a)
            Response.Commit(true)
          case _ =>
            Response.Commit(false)

  end Edge

  /**
    * A consumer stage over virtual buckets, re-planned by the coordinator. Each method returns
    * whether the operation was accepted.
    */
  class Stage(init: List[Int]):
    val assign: ArrayBuffer[Int]       = ArrayBuffer.from(init)
    val reads: ArrayBuffer[(Int, Int)] = ArrayBuffer.empty

    private def consumer(b: Int): Int    = assign.lift(b).getOrElse(0)
    private def started(b: Int): Boolean = reads.exists(_._1 == b)

    def read(b: Int): Boolean =
      val ok = b < assign.size
      if ok then
        reads += ((b, consumer(b)))
      ok

    def move(b: Int, c: Int): Boolean =
      val ok = b < assign.size && !started(b)
      if ok then
        assign(b) = c
      ok

    def replan(newAssign: List[Int]): Boolean =
      val ok = reads.isEmpty && newAssign.size == assign.size
      if ok then
        assign.clear()
        assign ++= newAssign
      ok

  end Stage

end ExchangeReference
