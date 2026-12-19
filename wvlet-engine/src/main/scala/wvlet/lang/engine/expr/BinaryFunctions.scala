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
import wvlet.lang.engine.vector.Blob
import wvlet.lang.engine.vector.PType

import java.nio.charset.StandardCharsets

/** Scalar functions over binary values ([[Blob]]) */
object BinaryFunctions:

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
  def fromUtf8(b: Blob): String = String(b.toArray, StandardCharsets.UTF_8)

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
    if start == 0 || from < 1 || from > size then
      Blob.empty
    else
      b.slice((from - 1).toInt, math.min(length, size - from + 1).toInt)

end BinaryFunctions
