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
import wvlet.lang.engine.vector.PType
import wvlet.uni.util.Base62
import wvlet.uni.util.NanoId
import wvlet.uni.util.UUIDv7

import java.util.UUID

/** Functions that generate and encode ids */
private[expr] object IdFunctions:
  /** The longest NanoId, so that a wrong size fails instead of exhausting the memory */
  val MaxNanoIdSize: Int = 1024

  // UUID.fromString also accepts e.g. '1-1-1-1-1'
  private val UUIDText =
    "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}".r

  /** A time-ordered version-7 UUID string */
  def uuidv7(): String = UUIDv7.newUUIDv7().toString

  /** A UUID of any version from its 36-character text, in either case */
  def toUUID(s: String): UUID =
    if !UUIDText.matches(s) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid UUID: '${s}'")
    UUID.fromString(s)

  /** The 22-character Base62 text of a UUID of any version */
  def uuidToBase62(s: String): String =
    val u = toUUID(s)
    Base62.encode128bits(u.getMostSignificantBits, u.getLeastSignificantBits)

  /** The lowercase UUID string of a 22-character Base62 text */
  def uuidFromBase62(s: String): String =
    try
      val (hi, low) = Base62.decode128bits(s)
      UUID(hi, low).toString
    catch
      case e: IllegalArgumentException =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid Base62 UUID: '${s}'", e)

  /** A random id of `size` characters of the alphabet */
  def nanoid(size: Long, alphabet: String = NanoId.DefaultAlphabet): String =
    if size < 1 || size > MaxNanoIdSize then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"nanoid size must be between 1 and ${MaxNanoIdSize}: ${size}")
    if alphabet.exists(Character.isSurrogate) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"nanoid alphabet must not have surrogate pairs: '${alphabet}'")
    try
      NanoId.generate(alphabet, size.toInt)
    catch
      case e: IllegalArgumentException =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Invalid nanoid alphabet '${alphabet}': ${e.getMessage}", e)

  /** Bind `nanoid()`, `nanoid(size)`, or `nanoid(size, alphabet)` */
  def bindNanoid(args: Seq[VExpr]): VExpr =
    args
      .headOption
      .map(_.ptype)
      .foreach {
        // AnyT holds e.g. list elements, whose class is checked per value
        case PType.Int32 | PType.Int64 | PType.Null | PType.AnyT =>
        case other                                               =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"nanoid size must be an integer, but is ${other}")
      }
    RowFn(
      "nanoid",
      args,
      PType.Str,
      a =>
        val size =
          if a.isEmpty then
            NanoId.DefaultSize.toLong
          else
            sizeOf(a(0))
        if a.length < 2 then
          nanoid(size)
        else
          nanoid(size, a(1).asInstanceOf[String])
    )

  end bindNanoid

  private def sizeOf(v: Any): Long =
    v match
      case i: Int =>
        i.toLong
      case l: Long =>
        l
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"nanoid size must be an integer: ${other}")

end IdFunctions
