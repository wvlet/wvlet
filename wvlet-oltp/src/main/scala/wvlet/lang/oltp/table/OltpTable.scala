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
package wvlet.lang.oltp.table

import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.IndexedTable
import wvlet.lang.oltp.SecondaryIndex

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.UTF_8

/** A column of a [[OltpTable]] */
case class OltpColumn(name: String, tpe: ColumnType):
  def withName(n: String): OltpColumn     = copy(name = n)
  def withType(t: ColumnType): OltpColumn = copy(tpe = t)

/**
  * An OLTP table: rows keyed by the `primaryKey` columns, in that order, with a secondary index on
  * each column in `indexes`. Names match case-insensitively, as unquoted SQL names do.
  *
  * A row is stored under key `0x01 ++ escape(lower-case name) ++ key(primary key)` and an index
  * entry under `0x02 ++ escape(table) ++ escape(column)`, so tables served this way must not share
  * the store with other keys that start with 0x01 or 0x02. A key of several columns escapes every
  * column but the last ([[TableCodec.compositeKey]]), so keys sort by column and a leading part of
  * the key is a prefix of every key it starts.
  */
case class OltpTable(
    name: String,
    columns: Seq[OltpColumn],
    primaryKey: Seq[String],
    indexes: Seq[String] = Nil
):
  private def find(c: String): Int = columns.indexWhere(_.name.equalsIgnoreCase(c))

  require(columns.nonEmpty, s"Table ${name} has no columns")
  require(
    columns.map(_.name.toLowerCase).distinct.size == columns.size,
    s"Table ${name} has duplicate column names"
  )

  require(primaryKey.nonEmpty, s"Table ${name} has no primary key")
  require(
    primaryKey.forall(find(_) >= 0),
    s"Primary key (${primaryKey.mkString(", ")}) names a column that ${name} doesn't have"
  )

  require(
    primaryKey.map(_.toLowerCase).distinct.size == primaryKey.size,
    s"Primary key (${primaryKey.mkString(", ")}) of ${name} repeats a column"
  )

  require(
    indexes.forall(c => find(c) >= 0 && !primaryKey.exists(_.equalsIgnoreCase(c))),
    s"Indexes of ${name} must name columns outside the primary key: ${indexes.mkString(", ")}"
  )

  def withName(n: String): OltpTable             = copy(name = n)
  def withColumns(c: Seq[OltpColumn]): OltpTable = copy(columns = c)
  def withPrimaryKey(c: Seq[String]): OltpTable  = copy(primaryKey = c)
  def withIndexes(c: Seq[String]): OltpTable     = copy(indexes = c)
  def noIndexes(): OltpTable                     = copy(indexes = Nil)

  /** The position of column `c`, if it is one */
  def columnIndex(c: String): Option[Int] = Some(find(c)).filter(_ >= 0)

  /** The positions of the primary key columns, in key order */
  private[oltp] val keyIndexes: IndexedSeq[Int] = primaryKey.map(find).toIndexedSeq

  private val isKey: Array[Boolean] = Array.tabulate(columns.size)(keyIndexes.contains)

  /** Whether column `i` is part of the primary key */
  private[oltp] def isKeyColumn(i: Int): Boolean = isKey(i)

  /** The types of the primary key columns, in key order */
  private[oltp] val keyTypes: IndexedSeq[ColumnType] = keyIndexes.map(columns(_).tpe)

  /** Column positions with a secondary index, and the index of each */
  private[oltp] val indexOf: Map[Int, SecondaryIndex] =
    val prefix = OltpTable.indexPrefix(name)
    indexes
      .map { c =>
        val i  = find(c)
        val ix = SecondaryIndex(
          prefix ++ SecondaryIndex.escape(Bytes(c.toLowerCase)),
          row => TableCodec.indexValue(columns(i).tpe, decodeColumn(row, i))
        )
        i -> ix
      }
      .toMap

  private[oltp] val table: IndexedTable = IndexedTable(
    Bytes(Array[Byte](1)) ++ SecondaryIndex.escape(Bytes(name.toLowerCase)),
    indexOf.values.toSeq
  )

  /** The primary key of non-null key values, given in key order */
  private[oltp] def encodeKey(values: Seq[Any]): Bytes = TableCodec.compositeKey(keyTypes, values)

  /** The primary key of a row given in column order, whose key columns are not null */
  private[oltp] def keyOfRow(row: Array[Any]): Bytes =
    if keyIndexes.size == 1 then
      TableCodec.key(keyTypes(0), row(keyIndexes(0)))
    else
      encodeKey(keyIndexes.map(row(_)))

  /** A row's values in column order, from its primary key and its stored value */
  private[oltp] def decodeRow(pk: Bytes, row: Bytes): Array[Any] = decoding {
    val out = new Array[Any](columns.size)
    if keyIndexes.size == 1 then
      out(keyIndexes(0)) = TableCodec.decodeKey(keyTypes(0), pk)
    else
      val values = TableCodec.decodeCompositeKey(keyTypes, pk)
      var k      = 0
      while k < keyIndexes.size do
        out(keyIndexes(k)) = values(k)
        k += 1
    TableCodec.decodeValues(row, columns, isKey, out)
    out
  }

  private def decodeColumn(row: Bytes, i: Int): Any = decoding {
    val out = new Array[Any](columns.size)
    TableCodec.decodeValues(row, columns, isKey, out)
    out(i)
  }

  private def decoding[A](body: => A): A =
    try
      body
    catch
      case _: IndexOutOfBoundsException =>
        throw TableError(
          SqlState.InternalError,
          s"A stored row of ${name} is damaged, or was written with other columns"
        )

  /**
    * The store keys [from, until) of the rows whose first key columns equal `prefix` and whose next
    * key column is within `lower` and `upper` (value, inclusive). Values are coerced to the column
    * types. A prefix of every key column is one row's key.
    */
  private[oltp] def keyRange(
      prefix: Seq[Any],
      lower: Option[(Any, Boolean)],
      upper: Option[(Any, Boolean)]
  ): (Bytes, Option[Bytes]) =
    val n = keyIndexes.size
    require(prefix.size <= n, s"${prefix.size} key values for the ${n} key columns of ${name}")
    require(
      prefix.size < n || (lower.isEmpty && upper.isEmpty),
      s"A range after every key column of ${name}"
    )
    def encoded(i: Int, v: Any): Bytes =
      val k = TableCodec.key(keyTypes(i), keyTypes(i).coerce(v))
      if i < n - 1 then
        SecondaryIndex.escape(k)
      else
        k
    val base = prefix.zipWithIndex.foldLeft(table.prefix)((b, iv) => b ++ encoded(iv._2, iv._1))
    if prefix.size == n then
      (base, Some(base ++ Bytes(Array[Byte](0))))
    else
      val c = prefix.size
      // The first key after every key whose column c is v
      def after(v: Any): Bytes =
        val k = encoded(c, v)
        if c < n - 1 then
          // The escaped value ends with the terminator 0x00 0x00; 0x00 0x01 sorts after it and
          // before any longer value's escaped 0x00 (0x00 0xff)
          base ++ k.slice(0, k.length - 1) ++ Bytes(Array[Byte](1))
        else
          base ++ k ++ Bytes(Array[Byte](0))
      val from =
        lower.fold(base)((v, inclusive) =>
          if inclusive then
            base ++ encoded(c, v)
          else
            after(v)
        )
      val until =
        upper.fold(Bytes.prefixEnd(base))((v, inclusive) =>
          Some(
            if inclusive then
              after(v)
            else
              base ++ encoded(c, v)
          )
        )
      (from, until)
    end if

  end keyRange

  /** The stored value of a row: every column outside the primary key */
  private[oltp] def encodeRow(values: Array[Any]): Bytes = TableCodec.encodeValues(
    values,
    columns,
    isKey
  )

end OltpTable

object OltpTable:
  /** The start of the keys of every index entry of the table `name` */
  private[oltp] def indexPrefix(name: String): Bytes =
    Bytes(Array[Byte](2)) ++ SecondaryIndex.escape(Bytes(name.toLowerCase))

/** The encodings of keys, index values, and rows */
private[oltp] object TableCodec:
  private val RowFormat: Byte = 1

  /** An order-preserving encoding of a non-null value */
  def key(tpe: ColumnType, v: Any): Bytes =
    tpe match
      case ColumnType.Int8 =>
        Bytes.ofLong(v.asInstanceOf[Long] ^ Long.MinValue)
      case ColumnType.Int4 =>
        Bytes.ofLong(v.asInstanceOf[Int].toLong ^ Long.MinValue)
      case ColumnType.Float8 =>
        // -0.0 equals 0.0 in SQL, so both encode as 0.0
        val bits = java.lang.Double.doubleToLongBits(v.asInstanceOf[Double] + 0.0)
        Bytes.ofLong(
          if bits < 0 then
            ~bits
          else
            bits ^ Long.MinValue
        )
      case ColumnType.Bool =>
        Bytes(
          Array[Byte](
            if v.asInstanceOf[Boolean] then
              1
            else
              0
          )
        )
      case ColumnType.Text =>
        Bytes(v.asInstanceOf[String])

  /**
    * The key of several non-null values: every value but the last escaped as
    * [[SecondaryIndex.escape]] does, so the encodings of variable-length values can't run into each
    * other, keys sort by their first value, then the next, and the key of leading values is a
    * prefix of every key they start. A key of one value is its [[key]] encoding.
    */
  def compositeKey(types: IndexedSeq[ColumnType], values: Seq[Any]): Bytes =
    val n = types.size
    if n == 1 then
      key(types(0), values.head)
    else
      val out = ByteArrayOutputStream(16 * n)
      var i   = 0
      values
        .iterator
        .foreach { v =>
          val k       = key(types(i), v)
          val escaped = i < n - 1
          var j       = 0
          while j < k.length do
            out.write(k(j))
            if escaped && k(j) == 0 then
              out.write(0xff)
            j += 1
          if escaped then
            out.write(0)
            out.write(0)
          i += 1
        }
      Bytes.wrap(out.toByteArray)

  /** The values of a key that [[compositeKey]] encoded, in key order */
  def decodeCompositeKey(types: IndexedSeq[ColumnType], b: Bytes): IndexedSeq[Any] =
    if types.size == 1 then
      IndexedSeq(decodeKey(types(0), b))
    else
      var pos = 0
      types
        .indices
        .map { i =>
          if i < types.size - 1 then
            val (k, end) = SecondaryIndex.unescape(b, pos)
            pos = end
            decodeKey(types(i), k)
          else
            decodeKey(types(i), b.slice(pos, b.length))
        }

  def decodeKey(tpe: ColumnType, b: Bytes): Any =
    tpe match
      case ColumnType.Int8 =>
        Bytes.readLong(b, 0) ^ Long.MinValue
      case ColumnType.Int4 =>
        (Bytes.readLong(b, 0) ^ Long.MinValue).toInt
      case ColumnType.Float8 =>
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
      case ColumnType.Bool =>
        b(0) != 0
      case ColumnType.Text =>
        b.utf8

  /** An indexed value: 0x00 for NULL, else 0x01 and the key encoding, so NULLs sort first */
  def indexValue(tpe: ColumnType, v: Any): Bytes =
    if v == null then
      Bytes(Array[Byte](0))
    else
      Bytes(Array[Byte](1)) ++ key(tpe, v)

  def encodeValues(values: Array[Any], columns: Seq[OltpColumn], isKey: Array[Boolean]): Bytes =
    val out = ByteArrayOutputStream(32)
    out.write(RowFormat)
    def long(n: Long): Unit =
      var i = 56
      while i >= 0 do
        out.write((n >>> i).toInt & 0xff)
        i -= 8
    var i = 0
    while i < columns.size do
      if !isKey(i) then
        val v = values(i)
        if v == null then
          out.write(0)
        else
          out.write(1)
          columns(i).tpe match
            case ColumnType.Int8 =>
              long(v.asInstanceOf[Long])
            case ColumnType.Int4 =>
              long(v.asInstanceOf[Int].toLong)
            case ColumnType.Float8 =>
              long(java.lang.Double.doubleToLongBits(v.asInstanceOf[Double]))
            case ColumnType.Bool =>
              out.write(
                if v.asInstanceOf[Boolean] then
                  1
                else
                  0
              )
            case ColumnType.Text =>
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

  def decodeValues(
      row: Bytes,
      columns: Seq[OltpColumn],
      isKey: Array[Boolean],
      out: Array[Any]
  ): Unit =
    val a = row.unsafeArray
    if a.isEmpty || a(0) != RowFormat then
      throw TableError(SqlState.InternalError, s"Unknown row format in ${row}")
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
      if !isKey(i) then
        val present = a(pos) != 0
        pos += 1
        out(i) =
          if !present then
            null
          else
            columns(i).tpe match
              case ColumnType.Int8 =>
                long()
              case ColumnType.Int4 =>
                long().toInt
              case ColumnType.Float8 =>
                java.lang.Double.longBitsToDouble(long())
              case ColumnType.Bool =>
                pos += 1
                a(pos - 1) != 0
              case ColumnType.Text =>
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

  /** Whether `row` from `start` on can be read as whole values of some types */
  def isValues(row: Bytes, start: Int): Boolean =
    val a = row.unsafeArray
    // Whether the bytes from each position on can be, found from the end
    val ok                     = new Array[Boolean](a.length + 1)
    def at(pos: Long): Boolean = pos <= a.length && ok(pos.toInt)
    def isText(pos: Int)       =
      pos + 4 <= a.length && {
        val n = (0 until 4).foldLeft(0L)((n, k) => (n << 8) | (a(pos + k) & 0xffL))
        at(pos + 4 + n)
      }
    ok(a.length) = true
    var i = a.length - 1
    while i >= start do
      ok(i) = a(i) == 0 && ok(i + 1) || a(i) == 1 && (at(i + 2L) || at(i + 9L) || isText(i + 1))
      i -= 1
    ok(start)

end TableCodec
