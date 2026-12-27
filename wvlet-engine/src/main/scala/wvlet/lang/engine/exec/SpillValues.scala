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
package wvlet.lang.engine.exec

import wvlet.lang.engine.vector.Interval

import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.ByteArrayInputStream
import java.math.BigDecimal as JBigDecimal
import scala.collection.AbstractMapView
import scala.collection.immutable.ListMap

/**
  * The values of an `AnyT` column as bytes: each value a tag, then its contents. Lists read back as
  * `List` (what `Seq(...)` makes), and maps and structs (both `Map`s in the engine) as a `ListMap`
  * in their iteration order. Strings are UTF-16 chars, so any String reads back exactly. Numbers
  * keep their class (`Int`, `Long`, `Double`, ...); on Scala.js, where numbers share one class, an
  * integral `Double` reads back as an `Int`, as it was held
  */
object SpillValues:
  private final val VNull     = 0
  private final val VBool     = 1
  private final val VInt      = 2
  private final val VLong     = 3
  private final val VDouble   = 4
  private final val VFloat    = 5
  private final val VString   = 6
  private final val VBigDec   = 7
  private final val VInterval = 8
  private final val VList     = 9
  private final val VMap      = 10
  private final val VBytes    = 11
  private final val VShort    = 12
  private final val VByte     = 13

  /** The bytes of `n` values read from `get` */
  def encode(n: Int, get: Int => Any): Array[Byte] =
    val bytes = ByteArrayOutputStream()
    val out   = DataOutputStream(bytes)
    var i     = 0
    while i < n do
      put(out, get(i))
      i += 1
    out.flush()
    bytes.toByteArray

  /** `n` values from the `length` bytes of `bytes` at `offset`, written by [[encode]] */
  def decode(bytes: Array[Byte], offset: Int, length: Int, n: Int): Array[AnyRef] =
    val in = DataInputStream(ByteArrayInputStream(bytes, offset, length))
    WireInput.checkCount(n, 1, in.available())
    val out = new Array[AnyRef](n)
    var i   = 0
    while i < n do
      out(i) = get(in).asInstanceOf[AnyRef]
      i += 1
    out

  private def put(out: DataOutputStream, v: Any): Unit =
    v match
      case null =>
        out.writeByte(VNull)
      case b: Boolean =>
        out.writeByte(VBool)
        out.writeBoolean(b)
      // Scala.js has one class of numbers: Int comes before the classes it also matches
      case i: Int =>
        out.writeByte(VInt)
        out.writeInt(i)
      case l: Long =>
        out.writeByte(VLong)
        out.writeLong(l)
      case d: Double =>
        out.writeByte(VDouble)
        out.writeDouble(d)
      case f: Float =>
        out.writeByte(VFloat)
        out.writeFloat(f)
      case s: Short =>
        out.writeByte(VShort)
        out.writeShort(s)
      case b: Byte =>
        out.writeByte(VByte)
        out.writeByte(b)
      case s: String =>
        out.writeByte(VString)
        putString(out, s)
      case d: JBigDecimal =>
        val u = d.unscaledValue().toByteArray
        out.writeByte(VBigDec)
        out.writeInt(d.scale())
        out.writeInt(u.length)
        out.write(u)
      case iv: Interval =>
        out.writeByte(VInterval)
        out.writeInt(iv.months)
        out.writeInt(iv.days)
        out.writeLong(iv.micros)
      case b: Array[Byte] =>
        out.writeByte(VBytes)
        out.writeInt(b.length)
        out.write(b)
      case m: scala.collection.Map[?, ?] =>
        out.writeByte(VMap)
        out.writeInt(m.size)
        m.foreach { (k, x) =>
          put(out, k)
          put(out, x)
        }
      case s: Seq[?] =>
        out.writeByte(VList)
        out.writeInt(s.size)
        s.foreach(put(out, _))
      case other =>
        throw IllegalArgumentException(
          s"Cannot encode a value of ${other.getClass.getName} in an any column"
        )

  private def putString(out: DataOutputStream, s: String): Unit =
    out.writeInt(s.length)
    var i = 0
    while i < s.length do
      out.writeChar(s.charAt(i))
      i += 1

  private def get(in: DataInputStream): Any =
    in.readByte().toInt match
      case VNull =>
        null
      case VBool =>
        in.readBoolean()
      case VInt =>
        in.readInt()
      case VLong =>
        in.readLong()
      case VDouble =>
        in.readDouble()
      case VFloat =>
        in.readFloat()
      case VShort =>
        in.readShort()
      case VByte =>
        in.readByte()
      case VString =>
        WireInput.string(in)
      case VBigDec =>
        val scale = in.readInt()
        WireInput.decimal(WireInput.bytes(in), scale)
      case VInterval =>
        Interval(in.readInt(), in.readInt(), in.readLong())
      case VBytes =>
        WireInput.bytes(in)
      case VMap =>
        ListMap.from(Entries(in, WireInput.count(in, 2)))
      case VList =>
        val n = WireInput.count(in)
        val b = List.newBuilder[Any]
        var i = 0
        while i < n do
          b += get(in)
          i += 1
        b.result()
      case other =>
        throw IllegalStateException(s"Unknown any-column value tag ${other}")

  /**
    * The `n` entries of a map that follow, read as they are iterated, once. `ListMap.from` takes
    * the keys of a map view as distinct, where its builder compares each key with all before it
    */
  private class Entries(in: DataInputStream, n: Int) extends AbstractMapView[Any, Any]:
    def get(key: Any): Option[Any]     = throw UnsupportedOperationException("get")
    def iterator: Iterator[(Any, Any)] =
      Iterator.fill(n)(SpillValues.get(in) -> SpillValues.get(in))

end SpillValues
