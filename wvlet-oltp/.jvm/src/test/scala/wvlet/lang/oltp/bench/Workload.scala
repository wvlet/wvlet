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

import wvlet.lang.oltp.Bytes

import java.util.concurrent.ThreadLocalRandom

/** A benchmark workload over a [[KvTarget]] */
trait Workload:
  def name: String

  /** Writes the initial data */
  def load(target: KvTarget): Unit

  /** Runs one transaction of client `client`; returns its kind for per-kind latencies */
  def runOne(target: KvTarget, client: Int, rnd: ThreadLocalRandom): String

object Workload:
  /** Loads `entries` in transactions of `batch` writes */
  def loadBatches(target: KvTarget, entries: Iterator[(Bytes, Bytes)], batch: Int = 1000): Unit =
    entries
      .grouped(batch)
      .foreach { group =>
        target.insertAll(group)
      }
    target.finishLoad()

/**
  * A YCSB core workload: reads (a `readFraction` of transactions) and updates of one record, keys
  * drawn from a scrambled zipfian distribution (theta 0.99) or, with `uniform`, all alike. Workload
  * A reads half the time, B 95%, and C always. With `scanRows`, a read is a scan of that many rows
  * from the key on.
  */
class Ycsb(
    val name: String,
    readFraction: Double,
    records: Int,
    valueBytes: Int = 1000,
    uniform: Boolean = false,
    scanRows: Int = 0
) extends Workload:
  private lazy val zipf = ZipfianGenerator(records)

  private def key(i: Long): Bytes = Bytes("user") ++ Bytes.ofLong(i)

  private def value(rnd: ThreadLocalRandom): Bytes =
    val a = new Array[Byte](valueBytes)
    rnd.nextBytes(a)
    Bytes(a)

  override def load(target: KvTarget): Unit =
    val rnd = ThreadLocalRandom.current()
    Workload.loadBatches(target, Iterator.range(0, records).map(i => key(i) -> value(rnd)))

  override def runOne(target: KvTarget, client: Int, rnd: ThreadLocalRandom): String =
    val i =
      if uniform then
        rnd.nextLong(records)
      else
        zipf.nextScrambled(rnd)
    val k = key(i)
    if scanRows > 0 then
      val n = target.scanOne(k, scanRows).size
      if n != scanRows.toLong.min(records - i) then
        throw IllegalStateException(s"A scan from row ${i} of ${records} returned ${n} rows")
      "scan"
    else if rnd.nextDouble() < readFraction then
      if target.getOne(k).isEmpty then
        throw IllegalStateException(s"No row ${k}: was the store loaded with ${records} records?")
      "read"
    else
      target.updateOne(k, value(rnd))
      "update"

end Ycsb

object Ycsb:
  /** The share of reads in each workload */
  val readFractions: Map[String, Double] = Map("ycsb-a" -> 0.5, "ycsb-b" -> 0.95, "ycsb-c" -> 1.0)

  def core(workload: String, records: Int, uniform: Boolean): Ycsb = Ycsb(
    workload,
    readFractions(workload),
    records,
    uniform = uniform
  )

  /** Scans of 100 rows from a random key on */
  def scans(records: Int, uniform: Boolean): Ycsb = Ycsb(
    "scan",
    1.0,
    records,
    uniform = uniform,
    scanRows = 100
  )

/**
  * The zipfian generator of YCSB (Gray et al., "Quickly generating billion-record synthetic
  * databases"), with FNV hashing to scatter the popular items
  */
class ZipfianGenerator(items: Long, theta: Double = 0.99):
  private def zeta(n: Long): Double =
    var s = 0.0
    var i = 1L
    while i <= n do
      s += 1.0 / math.pow(i.toDouble, theta)
      i += 1
    s

  private val zetan = zeta(items)
  private val zeta2 = zeta(2)
  private val alpha = 1.0 / (1.0 - theta)
  private val eta   = (1 - math.pow(2.0 / items, 1 - theta)) / (1 - zeta2 / zetan)

  /** A rank in [0, items), 0 the most popular */
  def next(rnd: ThreadLocalRandom): Long =
    val u  = rnd.nextDouble()
    val uz = u * zetan
    if uz < 1.0 then
      0L
    else if uz < 1.0 + math.pow(0.5, theta) then
      1L
    else
      (items * math.pow(eta * u - eta + 1, alpha)).toLong.min(items - 1)

  /** An item in [0, items) whose popularity follows the zipfian ranks */
  def nextScrambled(rnd: ThreadLocalRandom): Long = java
    .lang
    .Long
    .remainderUnsigned(ZipfianGenerator.fnv64(next(rnd)), items)

end ZipfianGenerator

object ZipfianGenerator:
  def fnv64(v: Long): Long =
    var h = 0xcbf29ce484222325L
    var x = v
    var i = 0
    while i < 8 do
      h = (h ^ (x & 0xff)) * 0x100000001b3L
      x = x >>> 8
      i += 1
    h
