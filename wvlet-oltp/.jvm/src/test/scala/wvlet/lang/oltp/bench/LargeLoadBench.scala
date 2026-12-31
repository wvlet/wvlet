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
package wvlet.lang.oltp.bench

import wvlet.lang.oltp.*
import wvlet.uni.io.IOPath

import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable
import scala.util.Random

/**
  * Loads many rows in one transaction, in random key order, while clients commit one row each, and
  * reports the latency of the small commits before the load, while it writes, and while it commits.
  * Then it opens the store again and counts the rows. Arguments: the folder (empty), the number of
  * rows, the bytes per value, and the number of clients
  */
object LargeLoadBench:
  private enum Phase:
    case Warmup,
      Before,
      Writing,
      Committing,
      After

  private def key(table: String, i: Long): Bytes =
    // Spreads the keys, and stays unique since the factor is odd
    Bytes(f"${table}/${i * 0x9e3779b97f4a7c15L}%016x")

  def main(args: Array[String]): Unit =
    val dir      = IOPath.parse(args(0))
    val rows     = args(1).toLong
    val bytes    = args(2).toInt
    val clients  = args(3).toInt
    val phase    = AtomicReference(Phase.Warmup)
    val heapMB   = Runtime.getRuntime.maxMemory() >> 20
    val store    = OltpStore.open(dir)
    val times    = Array.fill(clients)(mutable.ArrayBuffer.empty[(Phase, Long)])
    val counts   = Array.fill(clients)(0L)
    val failures = java.util.concurrent.ConcurrentLinkedQueue[Throwable]()
    val threads  = (0 until clients).map { c =>
      val t = Thread(() =>
        try
          while phase.get() != Phase.After do
            val p     = phase.get()
            val start = System.nanoTime()
            val tx    = store.begin(Isolation.SI)
            tx.put(key(s"small${c}", counts(c)), Bytes("x" * 100))
            tx.commit()
            times(c) += p -> (System.nanoTime() - start)
            counts(c) += 1
        catch
          case e: Throwable =>
            failures.add(e)
            ()
      )
      t.start()
      t
    }
    Thread.sleep(5000)
    phase.set(Phase.Before)
    Thread.sleep(10000)
    phase.set(Phase.Writing)
    val start   = System.nanoTime()
    val rnd     = Random(1)
    var written = start
    val error   =
      try
        val tx = store.begin(Isolation.SI)
        try
          var i = 0L
          while i < rows do
            tx.put(key("large", i), Bytes.wrap(rnd.nextBytes(bytes)))
            i += 1
          written = System.nanoTime()
          phase.set(Phase.Committing)
          tx.commit()
          None
        finally
          tx.close()
      catch
        case e: Throwable =>
          Some(e)
    val end = System.nanoTime()
    phase.set(Phase.After)
    threads.foreach(_.join())
    println(
      f"heap ${heapMB} MB, load of ${rows} rows, ${rows * (bytes + 22) >> 20} MB: " +
        error.fold(
          f"written in ${(written - start) / 1e9}%.1f s, committed in ${(end - written) /
              1e9}%.1f s"
        )(e => s"failed after ${(end - start) / 1000000000} s: ${e}")
    )
    Seq(Phase.Before, Phase.Writing, Phase.Committing).foreach { p =>
      val s = times.iterator.flatten.filter(_._1 == p).map(_._2).toArray.sorted
      if s.nonEmpty then
        def at(q: Double) = s(((s.length - 1) * q).toInt) / 1000
        println(
          f"  small commits, ${p.toString.toLowerCase}%-10s n=${s.length}%8d p50=${at(
              0.5
            )}%8d us p99=${at(0.99)}%8d us max=${at(1)}%8d us"
        )
    }
    failures.forEach(e => println(s"  a small commit failed: ${e}"))
    store.close()

    val opened   = System.nanoTime()
    val reopened = OltpStore.open(dir)
    val millis   = (System.nanoTime() - opened) / 1000000
    val tx       = reopened.begin(Isolation.SI)
    val found    = (0L until rows by (rows / 100000).max(1)).count(i =>
      tx.get(key("large", i)).exists(_.length == bytes)
    )
    val small = counts.indices.map(c => tx.scanPrefix(Bytes(s"small${c}/")).size.toLong).sum
    tx.close()
    println(
      s"  opened again in ${millis} ms: ${found} of ${(0L until rows by (rows / 100000).max(1))
          .size} sampled rows, ${small} of ${counts.sum} small ones"
    )
    reopened.close()

  end main

end LargeLoadBench
