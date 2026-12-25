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
package wvlet.lang.engine.catalog.lstore

import wvlet.uni.json.JSON.JSONString

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets

/**
  * The Avro types an Iceberg manifest or manifest list uses. A value of each type, as
  * [[AvroWriter.write]] takes it: `Optional` an `Option`, `Record` a `Seq` of its field values in
  * order, `ArrayOf` a `Seq`, `IntMap` (Iceberg's map with int keys, an array of key-value records)
  * a `Seq[(Int, Any)]`, `Bytes` an `Array[Byte]`
  */
enum AvroType:
  case IntT
  case LongT
  case BooleanT
  case StringT
  case BytesT
  case Optional(t: AvroType)
  case Record(name: String, fields: Seq[AvroField])
  case ArrayOf(items: AvroType, elementId: Int)
  case IntMap(keyId: Int, valueId: Int, value: AvroType)

/** A record field with its Iceberg `field-id` */
case class AvroField(name: String, tpe: AvroType, fieldId: Int)

/**
  * Writes Avro object container files with the `null` codec, which every Avro reader supports, for
  * the Iceberg metadata an L-Store export writes ([[IcebergExport]]). uni's Avro writer is private
  * to uni.
  */
object AvroWriter:
  private val Magic = Array[Byte]('O', 'b', 'j', 1)

  /** The schema of `t` as Avro JSON, with Iceberg's `field-id` and `element-id` attributes */
  def schemaJson(t: AvroType): String =
    t match
      case AvroType.IntT =>
        "\"int\""
      case AvroType.LongT =>
        "\"long\""
      case AvroType.BooleanT =>
        "\"boolean\""
      case AvroType.StringT =>
        "\"string\""
      case AvroType.BytesT =>
        "\"bytes\""
      case AvroType.Optional(inner) =>
        s"""["null",${schemaJson(inner)}]"""
      case AvroType.Record(name, fields) =>
        val fs = fields.map { f =>
          val default =
            f.tpe match
              case _: AvroType.Optional =>
                ""","default":null"""
              case _ =>
                ""
          s"""{"name":${JSONString(f.name).toJSON},"type":${schemaJson(
              f.tpe
            )}${default},"field-id":${f.fieldId}}"""
        }
        s"""{"type":"record","name":${JSONString(name).toJSON},"fields":[${fs.mkString(",")}]}"""
      case AvroType.ArrayOf(items, elementId) =>
        s"""{"type":"array","items":${schemaJson(items)},"element-id":${elementId}}"""
      case AvroType.IntMap(k, v, value) =>
        s"""{"type":"array","items":{"type":"record","name":"k${k}_v${v}","fields":[{"name":"key","type":"int","field-id":${k}},{"name":"value","type":${schemaJson(
            value
          )},"field-id":${v}}]},"logicalType":"map"}"""

  /**
    * An Avro object container file of `records` of the record type `schema`, with the key-value
    * `metadata` after the schema and codec
    */
  def write(schema: AvroType, metadata: Seq[(String, String)], records: Seq[Any]): Array[Byte] =
    val out  = ByteArrayOutputStream()
    val json = schemaJson(schema)
    out.write(Magic)
    val meta = Seq("avro.schema" -> json, "avro.codec" -> "null") ++ metadata
    long(out, meta.size.toLong)
    meta.foreach { (k, v) =>
      string(out, k)
      bytes(out, v.getBytes(StandardCharsets.UTF_8))
    }
    long(out, 0)
    val body = ByteArrayOutputStream()
    records.foreach(value(body, schema, _))
    val content = body.toByteArray
    // A sync marker of the content rather than a random one, so racing exports of one version
    // write equal files and a writer can tell its own manifest from another export's
    val sync = syncOf(out.toByteArray, content)
    out.write(sync)
    if records.nonEmpty then
      long(out, records.size.toLong)
      long(out, content.length.toLong)
      out.write(content)
      out.write(sync)
    out.toByteArray

  end write

  // 16 bytes of two 64-bit FNV-1a hashes, with different offset bases, of the header and records
  private def syncOf(header: Array[Byte], content: Array[Byte]): Array[Byte] =
    def fnv(basis: Long): Long =
      var h = basis
      for b <- header.iterator ++ content.iterator do
        h = (h ^ (b & 0xff)) * 0x100000001b3L
      h
    val sync = new Array[Byte](16)
    for
      (h, k) <- Seq(fnv(0xcbf29ce484222325L), fnv(0x84222325cbf29ce4L)).zipWithIndex;
      i      <- 0 until 8
    do
      sync(k * 8 + i) = (h >>> (8 * i)).toByte
    sync

  // Zig-zag variable-length long
  private def long(out: ByteArrayOutputStream, v: Long): Unit =
    var n = (v << 1) ^ (v >> 63)
    while (n & ~0x7fL) != 0 do
      out.write(((n & 0x7f) | 0x80).toInt)
      n >>>= 7
    out.write(n.toInt)

  private def bytes(out: ByteArrayOutputStream, b: Array[Byte]): Unit =
    long(out, b.length.toLong)
    out.write(b)

  private def string(out: ByteArrayOutputStream, s: String): Unit = bytes(
    out,
    s.getBytes(StandardCharsets.UTF_8)
  )

  private def value(out: ByteArrayOutputStream, t: AvroType, v: Any): Unit =
    t match
      case AvroType.IntT =>
        long(out, v.asInstanceOf[Int].toLong)
      case AvroType.LongT =>
        long(out, v.asInstanceOf[Long])
      case AvroType.BooleanT =>
        out.write(
          if v.asInstanceOf[Boolean] then
            1
          else
            0
        )
      case AvroType.StringT =>
        string(out, v.asInstanceOf[String])
      case AvroType.BytesT =>
        bytes(out, v.asInstanceOf[Array[Byte]])
      case AvroType.Optional(inner) =>
        v.asInstanceOf[Option[Any]] match
          case None =>
            long(out, 0)
          case Some(x) =>
            long(out, 1)
            value(out, inner, x)
      case AvroType.Record(_, fields) =>
        val xs = v.asInstanceOf[Seq[Any]]
        require(xs.size == fields.size, s"Avro record of ${fields.size} fields got ${xs.size}")
        fields.zip(xs).foreach((f, x) => value(out, f.tpe, x))
      case AvroType.ArrayOf(items, _) =>
        val xs = v.asInstanceOf[Seq[Any]]
        if xs.nonEmpty then
          long(out, xs.size.toLong)
          xs.foreach(value(out, items, _))
        long(out, 0)
      case AvroType.IntMap(_, _, valueType) =>
        val xs = v.asInstanceOf[Seq[(Int, Any)]]
        if xs.nonEmpty then
          long(out, xs.size.toLong)
          xs.foreach { (k, x) =>
            long(out, k.toLong)
            value(out, valueType, x)
          }
        long(out, 0)

end AvroWriter
