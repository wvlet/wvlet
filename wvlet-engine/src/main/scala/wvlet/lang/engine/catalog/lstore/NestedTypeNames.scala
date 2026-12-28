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

import wvlet.lang.engine.vector.PType

/**
  * The names of list, struct, and map types in the catalog (`design/lstore-format.md`, Types):
  * `long[]`, `map(string, long)`, and `struct("a" long, "b" string[])`, whose field names are
  * always quoted, with a quote in them doubled
  */
private[lstore] object NestedTypeNames:
  /** Whether the catalog type `dataType` is a list, a struct, or a map */
  def isNested(dataType: String): Boolean =
    dataType.endsWith("[]") || dataType.startsWith("struct(") || dataType.startsWith("map(")

  /** The catalog name of the nested type `t`, or None if data files can't hold its values */
  def nameOf(t: PType): Option[String] = Option.when(isStorable(t))(write(t))

  private def isStorable(t: PType): Boolean =
    t match
      case PType.ListT(e) =>
        isStorable(e)
      case PType.StructT(fields) =>
        fields.nonEmpty && fields.forall(f => isStorable(f._2))
      case PType.MapT(k, v) =>
        !k.isNested && isStorable(k) && isStorable(v)
      case PType.AnyT | PType.IntervalT =>
        false
      case PType.Decimal(_, s) =>
        s <= PType.MaxDecimalScale
      case _ =>
        true

  private def write(t: PType): String =
    t match
      case PType.ListT(e) =>
        s"${write(e)}[]"
      case PType.StructT(fields) =>
        fields
          .map((n, f) => s"\"${n.replace("\"", "\"\"")}\" ${write(f)}")
          .mkString("struct(", ", ", ")")
      case PType.MapT(k, v) =>
        s"map(${write(k)}, ${write(v)})"
      case scalar =>
        scalar.name

  /** The type that [[nameOf]] names `name`, or None if it isn't such a name */
  def parse(name: String): Option[PType] =
    val p = Parser(name)
    p.parseType().filter(_ => p.atEnd)

  private class Parser(s: String):
    private var at = 0

    def atEnd: Boolean = at == s.length

    private def skip(token: String): Boolean =
      val found = s.startsWith(token, at)
      if found then
        at += token.length
      found

    def parseType(): Option[PType] =
      var t =
        if skip("struct(") then
          parseFields()
        else if skip("map(") then
          for
            k <- parseType()
            if skip(", ")
            v <- parseType()
            if skip(")")
          yield PType.MapT(k, v)
        else
          parseScalar()
      while t.isDefined && skip("[]") do
        t = t.map(PType.ListT(_))
      t

    private def parseFields(): Option[PType] =
      val fields = List.newBuilder[(String, PType)]
      var ok     = true
      var more   = true
      while ok && more do
        val field =
          for
            n <- parseQuoted()
            if skip(" ")
            t <- parseType()
          yield n -> t
        fields ++= field
        more = skip(", ")
        ok = field.isDefined
      Option.when(ok && skip(")"))(PType.StructT(fields.result()))

    private def parseQuoted(): Option[String] =
      if !skip("\"") then
        None
      else
        val name   = StringBuilder()
        var closed = false
        while !closed && !atEnd do
          if skip("\"\"") then
            name += '"'
          else if skip("\"") then
            closed = true
          else
            name += s.charAt(at)
            at += 1
        Option.when(closed)(name.result())

    private def parseScalar(): Option[PType] =
      val start = at
      while !atEnd && s.charAt(at).isLetter do
        at += 1
      if at > start && s.startsWith("(", at) then
        at =
          s.indexOf(')', at) + 1 match
            case 0 =>
              s.length
            case end =>
              end
      s.substring(start, at) match
        case PType.TimeT.name =>
          Some(PType.TimeT)
        case scalar =>
          LogWarehouse.scalarOf(scalar)

  end Parser

end NestedTypeNames
