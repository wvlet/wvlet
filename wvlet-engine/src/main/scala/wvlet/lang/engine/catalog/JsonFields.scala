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
package wvlet.lang.engine.catalog

import wvlet.lang.engine.vector.PType

/**
  * The fields of one JSON object, found in its bytes without building its values. Only common,
  * strict JSON is accepted. [[scan]] is false for the rest (comments, trailing commas, integers of
  * 19 digits or -0, escapes in names, malformed text), which the caller gives to the JSON parser,
  * so that what is read, and what fails, is as the parser has it.
  *
  * Field `i` has its name in bytes `nameStarts(i)` until `nameEnds(i)`, and its value of kind
  * `kinds(i)` in `starts(i)` until `ends(i)`, with the quotes of a string
  */
private[catalog] final class JsonFields:
  import JsonFields.*

  private var b: Array[Byte] = Array.emptyByteArray
  private var to: Int        = 0

  var count: Int             = 0
  var nameStarts: Array[Int] = new Array[Int](16)
  var nameEnds: Array[Int]   = new Array[Int](16)
  var starts: Array[Int]     = new Array[Int](16)
  var ends: Array[Int]       = new Array[Int](16)
  var kinds: Array[Int]      = new Array[Int](16)

  // The kind of the value that `value` went past
  private var kind: Int = Null

  /**
    * Find the fields of the object in bytes `from` until `until`, which have no space around them
    */
  def scan(bytes: Array[Byte], from: Int, until: Int): Boolean =
    b = bytes
    to = until
    count = 0
    from < until && b(from) == '{' && members(from + 1, topLevel = true, 1) == until

  private def space(from: Int): Int =
    var i = from
    while i < to && {
        val c = b(i)
        c == ' ' || c == '\t' || c == '\r' || c == '\n'
      }
    do
      i += 1
    i

  private def is(i: Int, c: Char): Boolean = i < to && b(i) == c

  // The members of an object from after its `{`. The position after its `}`, or -1
  private def members(from: Int, topLevel: Boolean, depth: Int): Int =
    var i = space(from)
    if is(i, '}') then
      i + 1
    else
      var end = 0
      while end == 0 do
        val nameEnd =
          if is(i, '"') then
            string(i)
          else
            -1
        val colon =
          if nameEnd < 0 || kind == EscapedString then
            -1
          else
            space(nameEnd)
        if colon < 0 || !is(colon, ':') then
          end = -1
        else
          val start    = space(colon + 1)
          val valueEnd = value(start, depth)
          if valueEnd < 0 then
            end = -1
          else
            if topLevel then
              add(i + 1, nameEnd - 1, start, valueEnd)
            val next = space(valueEnd)
            if is(next, ',') then
              i = space(next + 1)
            else if is(next, '}') then
              end = next + 1
            else
              end = -1
      end
    end if

  end members

  private def elements(from: Int, depth: Int): Int =
    var i = space(from)
    if is(i, ']') then
      i + 1
    else
      var end = 0
      while end == 0 do
        val valueEnd = value(i, depth)
        if valueEnd < 0 then
          end = -1
        else
          val next = space(valueEnd)
          if is(next, ',') then
            i = space(next + 1)
          else if is(next, ']') then
            end = next + 1
          else
            end = -1
      end

  // The position after the value at `i`, whose kind is then in `kind`, or -1
  private def value(i: Int, depth: Int): Int =
    if i >= to || depth > MaxDepth then
      -1
    else
      b(i) match
        case '"' =>
          string(i)
        case '{' =>
          val end = members(i + 1, topLevel = false, depth + 1)
          kind = Nested
          end
        case '[' =>
          val end = elements(i + 1, depth + 1)
          kind = Nested
          end
        case 't' =>
          word(i, "true", Bool)
        case 'f' =>
          word(i, "false", Bool)
        case 'n' =>
          word(i, "null", Null)
        case _ =>
          number(i)

  private def word(i: Int, word: String, k: Int): Int =
    var n = 0
    while n < word.length && is(i + n, word.charAt(n)) do
      n += 1
    kind = k
    if n == word.length then
      i + n
    else
      -1

  // The position after the string whose quote is at `open`, or -1
  private def string(open: Int): Int =
    var i      = open + 1
    var k: Int = PlainString
    // Control characters are left to the parser
    while i < to && b(i) != '"' && (b(i) >= ' ' || b(i) < 0) do
      if b(i) == '\\' then
        k = EscapedString
        i = escapeEnd(i + 1)
      else
        i += 1
    kind = k
    if is(i, '"') then
      i + 1
    else
      -1

  // The position after the escape whose letter is at `i`, or the end of the text for another one
  private def escapeEnd(i: Int): Int =
    if i >= to then
      to
    else
      b(i) match
        case '"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't' =>
          i + 1
        case 'u' if i + 4 < to && (1 to 4).forall(n => isHex(b(i + n))) =>
          i + 5
        case _ =>
          to

  private def isHex(c: Byte): Boolean =
    isDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')

  private def isDigit(c: Byte): Boolean = c >= '0' && c <= '9'

  private def digits(from: Int): Int =
    var i = from
    while i < to && isDigit(b(i)) do
      i += 1
    i

  private def number(from: Int): Int =
    val start =
      if b(from) == '-' then
        from + 1
      else
        from
    val intEnd = digits(start)
    if intEnd == start || (b(start) == '0' && intEnd > start + 1) then
      -1
    else
      var end = intEnd
      kind = Integer
      if is(end, '.') then
        kind = Decimal
        val fracEnd = digits(end + 1)
        end =
          if fracEnd == end + 1 then
            -1
          else
            fracEnd
      if end >= 0 && (is(end, 'e') || is(end, 'E')) then
        kind = Decimal
        val exp =
          if is(end + 1, '+') || is(end + 1, '-') then
            end + 2
          else
            end + 1
        val expEnd = digits(exp)
        end =
          if expEnd == exp then
            -1
          else
            expEnd
      // As a double, the integer -0 is 0.0
      if kind == Integer && (intEnd - start > 18 || (start > from && b(start) == '0')) then
        -1
      else
        end
    end if

  end number

  private def add(nameStart: Int, nameEnd: Int, start: Int, end: Int): Unit =
    if count == kinds.length then
      val n = count * 2
      nameStarts = java.util.Arrays.copyOf(nameStarts, n)
      nameEnds = java.util.Arrays.copyOf(nameEnds, n)
      starts = java.util.Arrays.copyOf(starts, n)
      ends = java.util.Arrays.copyOf(ends, n)
      kinds = java.util.Arrays.copyOf(kinds, n)
    nameStarts(count) = nameStart
    nameEnds(count) = nameEnd
    starts(count) = start
    ends(count) = end
    kinds(count) = kind
    count += 1

  /**
    * Whether a value that [[scan]] went past, at `from`, leaves a column of the merged type `t` as
    * it is ([[TypeInference.merge]]). False when it can't tell, for an unusual name
    */
  def fits(from: Int, t: PType): Boolean = fitsEnd(from, t) >= 0

  // The position after the value at `from` when it fits, or -1
  private def fitsEnd(from: Int, t: PType): Int =
    t match
      case PType.StructT(fields) if b(from) == '{' =>
        fitsStruct(from, fields)
      case PType.ListT(element) if b(from) == '[' =>
        var i   = space(from + 1)
        var end = 0
        if is(i, ']') then
          end = i + 1
        while end == 0 do
          val next = fitsEnd(i, element)
          if next < 0 then
            end = -1
          else
            val at = space(next)
            if is(at, ',') then
              i = space(at + 1)
            else
              end = at + 1
        end
      case _ =>
        val end = value(from, 1)
        val ok  =
          kind match
            case Null =>
              true
            case PlainString | EscapedString =>
              t == PType.Str
            case Bool =>
              t == PType.Bool || t == PType.Str || t == PType.AnyT
            case Integer =>
              t == PType.Int64 || t == PType.Float64 || t == PType.Str || t == PType.AnyT
            case Decimal =>
              t == PType.Float64 || t == PType.Str || t == PType.AnyT
            case _ =>
              t == PType.Str || t == PType.AnyT
        if ok then
          end
        else
          -1

  private def fitsStruct(from: Int, fields: List[(String, PType)]): Int =
    var i = space(from + 1)
    // Most objects have the same names in the same order
    var rest = fields
    var end  =
      if is(i, '}') then
        i + 1
      else
        0
    while end == 0 do
      val nameEnd = string(i)
      if rest.isEmpty || !isName(i + 1, nameEnd - 1, rest.head._1) then
        rest = fields.dropWhile(f => !isName(i + 1, nameEnd - 1, f._1))
      if rest.isEmpty then
        end = -1
      else
        val next = fitsEnd(space(space(nameEnd) + 1), rest.head._2)
        rest = rest.tail
        if next < 0 then
          end = -1
        else
          val at = space(next)
          if is(at, ',') then
            i = space(at + 1)
          else
            end = at + 1
    end

  end fitsStruct

  // Whether bytes `from` until `until` are the ASCII `name`
  private def isName(from: Int, until: Int, name: String): Boolean =
    var n = 0
    if until - from == name.length then
      while n < name.length && b(from + n) == name.charAt(n) do
        n += 1
    n == name.length && until - from == n

end JsonFields

private[catalog] object JsonFields:
  inline val Null             = 0
  inline val Bool             = 1
  inline val Integer          = 2
  inline val Decimal          = 3
  inline val PlainString      = 4
  inline val EscapedString    = 5
  inline val Nested           = 6
  private inline val MaxDepth = 64
end JsonFields
