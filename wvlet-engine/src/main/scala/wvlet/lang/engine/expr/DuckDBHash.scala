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
package wvlet.lang.engine.expr

import wvlet.lang.engine.vector.PType
import wvlet.lang.model.plan.RendezvousSampling

/**
  * DuckDB's hash functions (src/common/types/hash.cpp), as DuckDB's `hash(...)` computes them for
  * strings, integers, booleans, lists, structs, and maps. Other values hash their text
  */
object DuckDBHash:
  /** The hash of a null value */
  val NullHash: Long = 0xbf58476d1ce4e5b9L

  /** DuckDB's MurmurHash64 finalizer of a 64-bit value */
  def murmurHash64(v: Long): Long =
    var x = v
    x ^= x >>> 32
    x *= 0xd6e8feb86659fd93L
    x ^= x >>> 32
    x *= 0xd6e8feb86659fd93L
    x ^= x >>> 32
    x

  /** DuckDB's hash of a byte string */
  def hashBytes(bytes: Array[Byte]): Long =
    var h   = 0xe17a1465L ^ (bytes.length.toLong * 0xc6a4a7935bd1e995L)
    var pos = 0
    while pos < bytes.length do
      var block = 0L
      var k     = 0
      while k < 8 && pos + k < bytes.length do
        block |= (bytes(pos + k) & 0xffL) << (8 * k)
        k += 1
      h ^= block
      h *= 0xd6e8feb86659fd93L
      pos += 8
    murmurHash64(h)

  /** DuckDB's hash of one value */
  def hash(v: Any): Long =
    v match
      case null =>
        NullHash
      case s: String =>
        hashBytes(s.getBytes("UTF-8"))
      case i: Int =>
        // Integers narrower than BIGINT hash as unsigned 32 bits
        murmurHash64(i & 0xffffffffL)
      case l: Long =>
        murmurHash64(l)
      case x: Short =>
        murmurHash64(x & 0xffffffffL)
      case x: Byte =>
        murmurHash64(x & 0xffffffffL)
      case b: Boolean =>
        murmurHash64(
          if b then
            1L
          else
            0L
        )
      case xs: Seq[?] =>
        combined(xs.iterator.map(hash))
      case other =>
        hashBytes(other.toString.getBytes("UTF-8"))

  /**
    * DuckDB's hash of values of a type. A list hashes as its elements in order, a struct as its
    * fields, and a map as the list of its (key, value) structs; a NULL struct has NULL fields
    */
  def hashOf(t: PType): Any => Long =
    t match
      case PType.ListT(e) =>
        val element = hashOf(e)

        {
          case xs: Seq[?] =>
            combined(xs.iterator.map(element))
          case other =>
            hash(other)
        }
      case PType.StructT(fields) =>
        val hashes = fields.map((name, ft) => name -> hashOf(ft))

        {
          case null =>
            combined(hashes.iterator.map((_, h) => h(null)))
          case m: Map[?, ?] =>
            val values = m.asInstanceOf[Map[String, Any]]
            combined(hashes.iterator.map((name, h) => h(values.getOrElse(name, null))))
          case other =>
            hash(other)
        }
      case PType.MapT(k, v) =>
        val (key, value) = (hashOf(k), hashOf(v))

        {
          case m: Map[?, ?] =>
            combined(m.iterator.map((k, v) => combineHash(key(k), value(v))))
          case other =>
            hash(other)
        }
      case _ =>
        hash

  /** The hashes of a list's elements as one; an empty list hashes as NULL */
  private def combined(hashes: Iterator[Long]): Long = hashes
    .reduceOption(combineHash)
    .getOrElse(NullHash)

  /**
    * DuckDB's combination of the hash `a` of the preceding values with the hash `b` of the next
    * (CombineHashScalar, as of DuckDB 2.0)
    */
  def combineHash(a: Long, b: Long): Long =
    var x = a
    x ^= x >>> 32
    x *= 0xd6e8feb86659fd93L
    x ^ b

  /** DuckDB's `hash(v1, v2, ...)` of one or more values of the given types */
  def hashAll(types: Seq[PType]): Array[Any] => Long =
    val hashes = types.map(hashOf).toArray
    vs =>
      var h = hashes(0)(vs(0))
      var i = 1
      while i < vs.length do
        h = combineHash(h, hashes(i)(vs(i)))
        i += 1
      h

  /**
    * The filter condition of a rendezvous sample over `keys`: true when every key is non-null and
    * the top [[RendezvousSampling.HashBits]] bits of DuckDB's `hash(seed, keys...)` fall under the
    * threshold of `percentage`. A null key gives null, which filters the row out. The function name
    * carries the rate and seed, since passes match expressions by signature
    */
  def rendezvousSample(keys: Seq[VExpr], percentage: Double, seed: Long): VExpr =
    RowFns(s"rendezvous_sample[${percentage}%,seed=${seed}]", keys, PType.Bool)(
      "rendezvous_sample",
      percentage,
      seed
    )

  private[expr] def sampleFn(percentage: Double, seed: Long): Array[Any] => Any =
    val threshold = RendezvousSampling.threshold(percentage)
    val shift     = 64 - RendezvousSampling.HashBits
    val seedHash  = murmurHash64(seed)
    row =>
      var h = seedHash
      var i = 0
      while i < row.length do
        h = combineHash(h, hash(row(i)))
        i += 1
      (h >>> shift) < threshold

  /**
    * The order of rows within a key of a rendezvous sample of `k` rows per key: `hash(seed,
    * columns...)` of every column of the row, nulls included. The name carries the seed, since
    * passes match expressions by signature
    */
  def rendezvousRowHash(columns: Seq[VExpr], seed: Long): VExpr =
    RowFns(s"rendezvous_row_hash[seed=${seed}]", columns, PType.Int64, nullSafe = true)(
      "rendezvous_row_hash",
      seed
    )

  private[expr] def rowHashFn(seed: Long): Array[Any] => Any =
    val seedHash = murmurHash64(seed)
    row =>
      var h = seedHash
      var i = 0
      while i < row.length do
        h = combineHash(h, hash(row(i)))
        i += 1
      h

end DuckDBHash
