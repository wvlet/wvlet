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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.expr.ArgCount.exactly
import wvlet.lang.engine.vector.Blob
import wvlet.lang.engine.vector.PType

import java.nio.charset.StandardCharsets

/** Scalar functions over binary values ([[Blob]]) */
object BinaryFunctions:

  private def fn(name: String, args: Seq[VExpr], out: PType)(f: Array[Any] => Any): VExpr = RowFn(
    name,
    args,
    out,
    f
  )

  /** Names, argument counts, and builders of the encoding functions over text and binary values */
  val registrations: Seq[(Seq[String], ArgCount, Seq[VExpr] => VExpr)] = Seq(
    (
      Seq("substring", "substr"),
      exactly(2, 3),
      { args =>
        if args(0).ptype == PType.BinaryT then
          substring(args.head, args.tail.map(ScalarFunctions.toLong))
        else
          ScalarFunctions.textSubstring(args)
      }
    ),
    (
      Seq("md5"),
      exactly(1),
      { args =>
        if args.head.ptype == PType.BinaryT then
          fn("md5", args, PType.Str)(a => Encoding.md5(a(0).asInstanceOf[Blob].array))
        else
          fn("md5", Seq(ScalarFunctions.stringArg("md5", args.head)), PType.Str)(a =>
            Encoding.md5(a(0).asInstanceOf[String])
          )
      }
    ),
    // DuckDB's digests and encoders take text or a BLOB: text is read as its UTF-8 bytes
    (
      Seq("sha1"),
      exactly(1),
      { args =>
        if args.head.ptype == PType.BinaryT then
          fn("sha1", args, PType.Str)(a => Encoding.sha1(a(0).asInstanceOf[Blob].array))
        else
          fn("sha1", Seq(ScalarFunctions.stringArg("sha1", args.head)), PType.Str)(a =>
            Encoding.sha1(a(0).asInstanceOf[String])
          )
      }
    ),
    (
      Seq("sha256"),
      exactly(1),
      { args =>
        if args.head.ptype == PType.BinaryT then
          fn("sha256", args, PType.Str)(a => Encoding.sha256(a(0).asInstanceOf[Blob].array))
        else
          fn("sha256", Seq(ScalarFunctions.stringArg("sha256", args.head)), PType.Str)(a =>
            Encoding.sha256(a(0).asInstanceOf[String])
          )
      }
    ),
    // The digests as bytes, for the stdlib's binary.sha256 and binary.md5: no hex text per row
    (
      Seq("sha256_binary"),
      exactly(1),
      { args =>
        fn("sha256_binary", Seq(binaryArg("sha256_binary", args.head)), PType.BinaryT)(a =>
          Blob.wrap(Encoding.sha256Bytes(a(0).asInstanceOf[Blob].array))
        )
      }
    ),
    (
      Seq("md5_binary"),
      exactly(1),
      { args =>
        fn("md5_binary", Seq(binaryArg("md5_binary", args.head)), PType.BinaryT)(a =>
          Blob.wrap(Encoding.md5Bytes(a(0).asInstanceOf[Blob].array))
        )
      }
    ),
    // DuckDB's encode (VARCHAR -> BLOB) and decode (BLOB -> VARCHAR, failing on invalid UTF-8).
    // decode passes text through
    (
      Seq("encode"),
      exactly(1),
      { args =>
        utf8Bytes("encode", ScalarFunctions.stringArg("encode", args.head))
      }
    ),
    (
      Seq("decode"),
      exactly(1),
      { args =>
        if args.head.ptype == PType.BinaryT then
          fn("decode", args, PType.Str)(a => Encoding.utf8(a(0).asInstanceOf[Blob].array))
        else
          ScalarFunctions.stringArg("decode", args.head)
      }
    ),
    (
      Seq("to_base64", "base64"),
      exactly(1),
      { args =>
        if args.head.ptype == PType.BinaryT then
          fn("to_base64", args, PType.Str)(a => Encoding.toBase64(a(0).asInstanceOf[Blob].array))
        else
          fn("to_base64", Seq(ScalarFunctions.stringArg("to_base64", args.head)), PType.Str)(a =>
            Encoding.toBase64(a(0).asInstanceOf[String])
          )
      }
    ),
    (
      Seq("from_base64"),
      exactly(1),
      { args =>
        fn("from_base64", Seq(ScalarFunctions.stringArg("from_base64", args.head)), PType.BinaryT)(
          a => Blob.wrap(Encoding.fromBase64(a(0).asInstanceOf[String]))
        )
      }
    ),
    (
      Seq("hex", "to_hex"),
      exactly(1),
      { args =>
        // Uppercase, as DuckDB's hex of a string's bytes
        if args.head.ptype == PType.BinaryT then
          fn("hex", args, PType.Str)(a => Blob.hex(a(0).asInstanceOf[Blob], upper = true))
        else
          fn("hex", Seq(ScalarFunctions.stringArg("hex", args.head)), PType.Str)(a =>
            Encoding.hex(a(0).asInstanceOf[String].getBytes("UTF-8")).toUpperCase
          )
      }
    ),
    (
      Seq("unhex", "from_hex"),
      exactly(1),
      { args =>
        fn("unhex", Seq(ScalarFunctions.stringArg("unhex", args.head)), PType.BinaryT)(a =>
          Blob.wrap(Encoding.unhex(a(0).asInstanceOf[String]))
        )
      }
    ),
    (
      Seq("octet_length"),
      exactly(1),
      { args =>
        if args.head.ptype == PType.BinaryT then
          fn("octet_length", args, PType.Int64)(a => a(0).asInstanceOf[Blob].length.toLong)
        else
          fn(
            "octet_length",
            Seq(ScalarFunctions.stringArg("octet_length", args.head)),
            PType.Int64
          )(a => TextFunctions.octetLength(a(0).asInstanceOf[String]))
      }
    ),
    (
      Seq("xor", "bitwise_xor"),
      exactly(2),
      { args =>
        fn("xor", args.map(ScalarFunctions.toLong), PType.Int64)(a =>
          a(0).asInstanceOf[Long] ^ a(1).asInstanceOf[Long]
        )
      }
    ),
    // Trino's varbinary functions, which DuckDB doesn't have
    (
      Seq("to_utf8"),
      exactly(1),
      { args =>
        utf8Bytes("to_utf8", ScalarFunctions.stringArg("to_utf8", args.head))
      }
    ),
    (
      Seq("from_utf8"),
      exactly(1),
      { args =>
        fn("from_utf8", Seq(binaryArg("from_utf8", args.head)), PType.Str)(a =>
          fromUtf8(a(0).asInstanceOf[Blob])
        )
      }
    ),
    (
      Seq("to_base64url"),
      exactly(1),
      { args =>
        fn("to_base64url", Seq(binaryArg("to_base64url", args.head)), PType.Str)(a =>
          Encoding.toBase64Url(a(0).asInstanceOf[Blob].array)
        )
      }
    ),
    (
      Seq("from_big_endian_64"),
      exactly(1),
      { args =>
        fn("from_big_endian_64", Seq(binaryArg("from_big_endian_64", args.head)), PType.Int64)(a =>
          Blob.toLongBigEndian(a(0).asInstanceOf[Blob])
        )
      }
    ),
    (
      Seq("to_big_endian_64"),
      exactly(1),
      { args =>
        fn("to_big_endian_64", Seq(ScalarFunctions.toLong(args.head)), PType.BinaryT)(a =>
          Blob.bigEndian64(a(0).asInstanceOf[Long])
        )
      }
    )
  )

  /** A binary argument of `name`: binary values, or NULL. Text must be encoded first (to_utf8) */
  def binaryArg(name: String, e: VExpr): VExpr =
    e.ptype match
      case PType.BinaryT =>
        e
      case PType.Null =>
        CastExpr(e, PType.BinaryT)
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${name} expects a binary value, but got ${other}; encode text with to_utf8"
          )

  /** The UTF-8 bytes of a text argument */
  def utf8Bytes(name: String, text: VExpr): VExpr = RowFn(
    name,
    Seq(text),
    PType.BinaryT,
    a => Blob.utf8(a(0).asInstanceOf[String])
  )

  /** Trino's from_utf8: invalid sequences become U+FFFD */
  def fromUtf8(b: Blob): String = String(b.array, StandardCharsets.UTF_8)

  /**
    * Trino's substr over varbinary: `start` is 1-based, or counts from the end when negative, and
    * the result is empty when it is 0 or past either end
    */
  def substring(value: VExpr, rest: Seq[VExpr]): VExpr = RowFn(
    "substring",
    value +: rest,
    PType.BinaryT,
    a =>
      val b = a(0).asInstanceOf[Blob]
      val n =
        if a.length > 2 then
          a(2).asInstanceOf[Long]
        else
          Long.MaxValue
      slice(b, a(1).asInstanceOf[Long], n)
  )

  def slice(b: Blob, start: Long, length: Long): Blob =
    if length < 0 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"The length of a substring must not be negative: ${length}")
    val size = b.length.toLong
    val from =
      if start < 0 then
        size + start + 1
      else
        start
    if from < 1 || from > size then
      Blob.empty
    else
      b.slice((from - 1).toInt, math.min(length, size - from + 1).toInt)

end BinaryFunctions
