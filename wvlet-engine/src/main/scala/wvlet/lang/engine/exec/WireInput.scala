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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.PType

import java.io.ByteArrayInputStream
import java.io.DataInputStream
import java.io.EOFException
import java.io.UTFDataFormatException
import java.math.BigDecimal as JBigDecimal
import java.math.BigInteger
import scala.util.control.NonFatal

/**
  * Reads messages and files that another process wrote, so that damaged bytes end in an error which
  * says so, and a length in them can't take more memory than the bytes that follow it
  */
private[engine] object WireInput:
  /** The failure of a reader that found damaged bytes */
  def damaged(why: String): Nothing =
    throw StatusCode.CORRUPTED_EXCHANGE_PAGE.newException(s"The bytes are damaged: ${why}")

  // More than a stage has, as one takes 128 MB at most and a stage few of that size
  private val MaxExpandedBytes = 16L * 128 * 1024 * 1024

  // More than the parser accepts or a long chain of operators has. Scala Native may end the process
  // when the stack runs out first
  private val MaxDepth = 4000

  /** A message whose parts may take more memory than their bytes, within a limit for all of them */
  final class Message(bytes: Array[Byte], offset: Int, length: Int)
      extends DataInputStream(ByteArrayInputStream(bytes, offset, length)):
    def this(bytes: Array[Byte]) = this(bytes, 0, bytes.length)

    private var expanded = 0L

    /** Counts a part that takes `size` bytes of memory */
    def expand(size: Long): Unit =
      expanded += size
      if expanded > MaxExpandedBytes then
        damaged(s"its parts take more than ${MaxExpandedBytes} bytes")

    private var depth = 0

    /** Reads a part that may hold others like it, within a limit of how deep they are nested */
    inline def nested[A](inline read: A): A =
      depth += 1
      if depth > MaxDepth then
        damaged(s"its parts are nested more than ${MaxDepth} deep")
      val a = read
      depth -= 1
      a

  /** Checks that `n` elements of at least `minBytes` each fit in the `rest` bytes that follow */
  def checkCount(n: Int, minBytes: Int, rest: Int): Int =
    if n < 0 || n.toLong * minBytes > rest then
      damaged(s"a length of ${n} with ${rest} bytes left")
    n

  /**
    * The number of elements that follow, of at least `minBytes` each. `in` must be over an array,
    * as a stream may have more bytes than are available
    */
  def count(in: DataInputStream, minBytes: Int = 1): Int = checkCount(
    in.readInt(),
    minBytes,
    in.available()
  )

  /** Bytes after their length */
  def bytes(in: DataInputStream): Array[Byte] =
    val b = new Array[Byte](count(in))
    in.readFully(b)
    b

  /** The chars of a string after their number */
  def string(in: DataInputStream): String =
    val chars = new Array[Char](count(in, 2))
    var i     = 0
    while i < chars.length do
      chars(i) = in.readChar()
      i += 1
    String(chars)

  /**
    * A decimal of its unscaled bytes. A scale takes 4 bytes whatever it is, but printing or adding
    * the decimal makes as many digits
    */
  def decimal(unscaled: Array[Byte], scale: Int): JBigDecimal = JBigDecimal(
    BigInteger(unscaled),
    decimalScale(scale)
  )

  /** Checks the scale of a decimal or of its type */
  def decimalScale(scale: Int): Int =
    if scale > PType.MaxDecimalScale || scale < -PType.MaxDecimalScale then
      damaged(s"a decimal of scale ${scale}")
    scale

  /** The length of texts that each repeat a part of the one before, which takes no bytes */
  class SharedText(bytes: Int):
    // A file has a path of about 1,000 characters at most, and 4 bytes or more
    private var left = (1L << 20) + 256L * bytes

    def add(length: Int): Unit =
      left -= length
      if left < 0 then
        throw IndexOutOfBoundsException(s"the texts in ${bytes} bytes are too long")

  // Takes a failure of something that a reader calls through `reading`
  private class Outside(cause: Throwable) extends Exception(cause)

  /** Runs what a reader of [[reading]] calls, such as opening a file, whose failures stay theirs */
  def outside[A](body: => A): A =
    try
      body
    catch
      case NonFatal(e) =>
        throw Outside(e)

  /**
    * Runs a reader of `what`, giving what readers throw at damaged bytes as one error. Failures in
    * [[outside]] pass as they are
    */
  def reading[A](what: => String)(body: => A): A =
    try
      body
    catch
      case e: Outside =>
        throw e.getCause
      case e @ (
            _: EOFException | _: UTFDataFormatException | _: IndexOutOfBoundsException |
            _: IllegalArgumentException | _: IllegalStateException | _: NegativeArraySizeException |
            _: NoSuchElementException | _: ClassCastException | _: NullPointerException |
            _: ArithmeticException | _: MatchError | _: java.nio.BufferUnderflowException |
            _: java.time.DateTimeException | _: StackOverflowError
          ) =>
        throw WvletLangException(
          StatusCode.CORRUPTED_EXCHANGE_PAGE,
          s"${what} can't be read: ${e}",
          cause = e
        )

end WireInput
