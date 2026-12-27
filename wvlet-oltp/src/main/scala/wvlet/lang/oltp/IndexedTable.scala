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

/**
  * A secondary index of an [[IndexedTable]]: an entry `prefix ++ escaped(value) ++ pk` with an
  * empty value for each row, where `value` is what `extract` takes from the row. Escaping keeps
  * entries in value order and lets a lookup scan exactly one value's entries.
  */
case class SecondaryIndex(prefix: Bytes, extract: Bytes => Bytes):
  def entryKey(value: Bytes, pk: Bytes): Bytes = prefix ++ SecondaryIndex.escape(value) ++ pk

  /** The primary keys of the rows whose indexed value is `value`, in key order */
  def lookup(t: Transaction, value: Bytes): IndexedSeq[Bytes] =
    val p = prefix ++ SecondaryIndex.escape(value)
    t.scanPrefix(p).map((k, _) => k.slice(p.length, k.length))

  /** Every entry as (indexed value, primary key), in index order */
  def entries(t: Transaction): IndexedSeq[(Bytes, Bytes)] = t
    .scanPrefix(prefix)
    .map { (k, _) =>
      val (value, end) = SecondaryIndex.unescape(k, prefix.length)
      value -> k.slice(end, k.length)
    }

object SecondaryIndex:
  /** `value` with each 0x00 as 0x00 0xff, then the terminator 0x00 0x00 */
  def escape(value: Bytes): Bytes =
    val out = java.io.ByteArrayOutputStream(value.length + 2)
    var i   = 0
    while i < value.length do
      out.write(value(i))
      if value(i) == 0 then
        out.write(0xff)
      i += 1
    out.write(0)
    out.write(0)
    Bytes.wrap(out.toByteArray)

  /** The value escaped at `offset` of `b`, and the offset after its terminator */
  def unescape(b: Bytes, offset: Int): (Bytes, Int) =
    val out = java.io.ByteArrayOutputStream()
    var i   = offset
    var end = -1
    while end < 0 do
      if i + 1 >= b.length then
        throw StatusCode.CORRUPTED_DATA_FILE.newException(s"Unterminated index value in ${b}")
      if b(i) == 0 then
        if b(i + 1) == 0 then
          end = i + 2
        else
          out.write(0)
          i += 2
      else
        out.write(b(i))
        i += 1
    (Bytes.wrap(out.toByteArray), end)

end SecondaryIndex

/**
  * Rows keyed by primary key under `prefix`, with secondary indexes written in the same write set
  * as each row change, as `formal/WvletFormal/Oltp/Index.lean` models: a change reads the row,
  * removes the old row's index entries, and writes the row and its new entries. A transaction thus
  * reads only row keys, and the index holds an entry exactly for each row at every version. A table
  * without indexes writes blindly: its changes read nothing.
  */
case class IndexedTable(prefix: Bytes, indexes: Seq[SecondaryIndex]):
  require(
    (prefix +: indexes.map(_.prefix))
      .combinations(2)
      .forall { case Seq(a, b) =>
        !a.startsWith(b) && !b.startsWith(a)
      },
    "table and index prefixes must not overlap"
  )

  def rowKey(pk: Bytes): Bytes = prefix ++ pk

  def get(t: Transaction, pk: Bytes): Option[Bytes] = t.get(rowKey(pk))

  /** Inserts or replaces the row at `pk` */
  def upsert(t: Transaction, pk: Bytes, row: Bytes): Unit =
    unindex(t, pk)
    t.put(rowKey(pk), row)
    indexes.foreach(ix => t.put(ix.entryKey(ix.extract(row), pk), Bytes.empty))

  /** Deletes the row at `pk`, if any */
  def delete(t: Transaction, pk: Bytes): Unit =
    unindex(t, pk)
    t.delete(rowKey(pk))

  private def unindex(t: Transaction, pk: Bytes): Unit =
    if indexes.nonEmpty then
      get(t, pk).foreach(old => indexes.foreach(ix => t.delete(ix.entryKey(ix.extract(old), pk))))

  /** Every row as (primary key, row), in key order */
  def rows(t: Transaction): IndexedSeq[(Bytes, Bytes)] = t
    .scanPrefix(prefix)
    .map((k, v) => k.slice(prefix.length, k.length) -> v)

end IndexedTable
