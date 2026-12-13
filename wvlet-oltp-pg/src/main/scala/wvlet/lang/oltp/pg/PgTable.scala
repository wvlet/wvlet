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
package wvlet.lang.oltp.pg

import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.IndexedTable
import wvlet.lang.oltp.SecondaryIndex

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.UTF_8

/** A column of a [[PgTable]] */
case class PgColumn(name: String, tpe: PgType):
  def withName(n: String): PgColumn = copy(name = n)
  def withType(t: PgType): PgColumn = copy(tpe = t)

/**
  * A table served over the wire: rows keyed by the `primaryKey` column, with a secondary index on
  * each column in `indexes`. Names match case-insensitively, as unquoted SQL names do.
  *
  * A row is stored under key `0x01 ++ escape(lower-case name) ++ key(primary key)` and an index
  * entry under `0x02 ++ escape(table) ++ escape(column)`, so tables served this way must not share
  * the store with other keys that start with 0x01 or 0x02.
  */
case class PgTable(
    name: String,
    columns: Seq[PgColumn],
    primaryKey: String,
    indexes: Seq[String] = Nil
):
  private def find(c: String): Int = columns.indexWhere(_.name.equalsIgnoreCase(c))

  require(columns.nonEmpty, s"Table ${name} has no columns")
  require(
    columns.map(_.name.toLowerCase).distinct.size == columns.size,
    s"Table ${name} has duplicate column names"
  )

  require(find(primaryKey) >= 0, s"Primary key ${primaryKey} is not a column of ${name}")
  require(
    indexes.forall(c => find(c) >= 0 && !c.equalsIgnoreCase(primaryKey)),
    s"Indexes of ${name} must name columns other than the primary key: ${indexes.mkString(", ")}"
  )

  def withName(n: String): PgTable           = copy(name = n)
  def withColumns(c: Seq[PgColumn]): PgTable = copy(columns = c)
  def withPrimaryKey(c: String): PgTable     = copy(primaryKey = c)
  def withIndexes(c: Seq[String]): PgTable   = copy(indexes = c)
  def noIndexes(): PgTable                   = copy(indexes = Nil)

  /** The position of column `c`, if it is one */
  def columnIndex(c: String): Option[Int] = Some(find(c)).filter(_ >= 0)

  private[pg] val keyIndex: Int = find(primaryKey)

  /** Column positions with a secondary index, and the index of each */
  private[pg] val indexOf: Map[Int, SecondaryIndex] =
    val tableName = SecondaryIndex.escape(Bytes(name.toLowerCase))
    indexes
      .map { c =>
        val i  = find(c)
        val ix = SecondaryIndex(
          Bytes(Array[Byte](2)) ++ tableName ++ SecondaryIndex.escape(Bytes(c.toLowerCase)),
          row => PgCodec.indexValue(columns(i).tpe, decodeColumn(row, i))
        )
        i -> ix
      }
      .toMap

  private[pg] val table: IndexedTable = IndexedTable(
    Bytes(Array[Byte](1)) ++ SecondaryIndex.escape(Bytes(name.toLowerCase)),
    indexOf.values.toSeq
  )

  /** The primary key of a non-null key value */
  private[pg] def encodeKey(v: Any): Bytes = PgCodec.key(columns(keyIndex).tpe, v)

  /** A row's values in column order, from its primary key and its stored value */
  private[pg] def decodeRow(pk: Bytes, row: Bytes): Array[Any] =
    val out = new Array[Any](columns.size)
    out(keyIndex) = PgCodec.decodeKey(columns(keyIndex).tpe, pk)
    PgCodec.decodeValues(row, columns, keyIndex, out)
    out

  private def decodeColumn(row: Bytes, i: Int): Any =
    val out = new Array[Any](columns.size)
    PgCodec.decodeValues(row, columns, keyIndex, out)
    out(i)

  /** The stored value of a row: every column but the primary key */
  private[pg] def encodeRow(values: Array[Any]): Bytes = PgCodec.encodeValues(
    values,
    columns,
    keyIndex
  )

end PgTable

/** The encodings of keys, index values, and rows */
private[pg] object PgCodec:
  private val RowFormat: Byte = 1

  /** An order-preserving encoding of a non-null value */
  def key(tpe: PgType, v: Any): Bytes =
    tpe match
      case PgType.Int8 =>
        Bytes.ofLong(v.asInstanceOf[Long] ^ Long.MinValue)
      case PgType.Int4 =>
        Bytes.ofLong(v.asInstanceOf[Int].toLong ^ Long.MinValue)
      case PgType.Float8 =>
        // -0.0 equals 0.0 in SQL, so both encode as 0.0
        val bits = java.lang.Double.doubleToLongBits(v.asInstanceOf[Double] + 0.0)
        Bytes.ofLong(
          if bits < 0 then
            ~bits
          else
            bits ^ Long.MinValue
        )
      case PgType.Bool =>
        Bytes(
          Array[Byte](
            if v.asInstanceOf[Boolean] then
              1
            else
              0
          )
        )
      case PgType.Text =>
        Bytes(v.asInstanceOf[String])

  def decodeKey(tpe: PgType, b: Bytes): Any =
    tpe match
      case PgType.Int8 =>
        Bytes.readLong(b, 0) ^ Long.MinValue
      case PgType.Int4 =>
        (Bytes.readLong(b, 0) ^ Long.MinValue).toInt
      case PgType.Float8 =>
        val n = Bytes.readLong(b, 0)
        java
          .lang
          .Double
          .longBitsToDouble(
            if n < 0 then
              n ^ Long.MinValue
            else
              ~n
          )
      case PgType.Bool =>
        b(0) != 0
      case PgType.Text =>
        b.utf8

  /** An indexed value: 0x00 for NULL, else 0x01 and the key encoding, so NULLs sort first */
  def indexValue(tpe: PgType, v: Any): Bytes =
    if v == null then
      Bytes(Array[Byte](0))
    else
      Bytes(Array[Byte](1)) ++ key(tpe, v)

  def encodeValues(values: Array[Any], columns: Seq[PgColumn], keyIndex: Int): Bytes =
    val out = ByteArrayOutputStream(32)
    out.write(RowFormat)
    def long(n: Long): Unit =
      var i = 56
      while i >= 0 do
        out.write((n >>> i).toInt & 0xff)
        i -= 8
    var i = 0
    while i < columns.size do
      if i != keyIndex then
        val v = values(i)
        if v == null then
          out.write(0)
        else
          out.write(1)
          columns(i).tpe match
            case PgType.Int8 =>
              long(v.asInstanceOf[Long])
            case PgType.Int4 =>
              long(v.asInstanceOf[Int].toLong)
            case PgType.Float8 =>
              long(java.lang.Double.doubleToLongBits(v.asInstanceOf[Double]))
            case PgType.Bool =>
              out.write(
                if v.asInstanceOf[Boolean] then
                  1
                else
                  0
              )
            case PgType.Text =>
              val s = v.asInstanceOf[String].getBytes(UTF_8)
              val n = s.length
              out.write(n >>> 24)
              out.write((n >>> 16) & 0xff)
              out.write((n >>> 8) & 0xff)
              out.write(n & 0xff)
              out.write(s)
      i += 1
    end while
    Bytes(out.toByteArray)

  end encodeValues

  def decodeValues(row: Bytes, columns: Seq[PgColumn], keyIndex: Int, out: Array[Any]): Unit =
    val a = row.unsafeArray
    if a.isEmpty || a(0) != RowFormat then
      throw PgError(SqlState.InternalError, s"Unknown row format in ${row}")
    var pos          = 1
    def long(): Long =
      var n = 0L
      var k = 0
      while k < 8 do
        n = (n << 8) | (a(pos + k) & 0xffL)
        k += 1
      pos += 8
      n
    var i = 0
    while i < columns.size do
      if i != keyIndex then
        val present = a(pos) != 0
        pos += 1
        out(i) =
          if !present then
            null
          else
            columns(i).tpe match
              case PgType.Int8 =>
                long()
              case PgType.Int4 =>
                long().toInt
              case PgType.Float8 =>
                java.lang.Double.longBitsToDouble(long())
              case PgType.Bool =>
                pos += 1
                a(pos - 1) != 0
              case PgType.Text =>
                val n =
                  ((a(pos) & 0xff) << 24) |
                    ((a(pos + 1) & 0xff) << 16) |
                    ((a(pos + 2) & 0xff) << 8) |
                    (a(pos + 3) & 0xff)
                pos += 4
                val s = String(a, pos, n, UTF_8)
                pos += n
                s
      i += 1

  end decodeValues

end PgCodec
