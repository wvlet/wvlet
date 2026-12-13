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

import scala.collection.mutable

/**
  * Reads table definitions from PostgreSQL DDL:
  *
  * {{{
  * create table accounts (id bigint primary key, email text, balance integer);
  * create index on accounts (email);
  * }}}
  *
  * A table needs one primary-key column, given inline or as `primary key (col)`. `not null` and
  * `null` are accepted and ignored. An index covers one column.
  */
object PgSchema:
  def parse(ddl: String): Seq[PgTable] =
    val tables = mutable.LinkedHashMap.empty[String, PgTable]
    PgSql
      .split(ddl)
      .foreach { stmt =>
        val p = Parser(tokens(stmt))
        p.statement() match
          case t: PgTable =>
            if tables.contains(t.name.toLowerCase) then
              throw error(s"table \"${t.name}\" is defined twice")
            tables(t.name.toLowerCase) = t
          case (table: String, column: String) =>
            val t = tables.getOrElse(
              table.toLowerCase,
              throw PgError(SqlState.UndefinedTable, s"relation \"${table}\" does not exist")
            )
            tables(table.toLowerCase) = t.withIndexes(t.indexes :+ column)
      }
    tables.values.toSeq

  private def error(msg: String) = PgError(SqlState.SyntaxError, msg)

  /** Words (lower-cased unless double-quoted), numbers, and the punctuation ( ) , */
  private def tokens(s: String): IndexedSeq[String] =
    val out = IndexedSeq.newBuilder[String]
    var i   = 0
    while i < s.length do
      val c = s(i)
      if c.isWhitespace then
        i += 1
      else if c == '-' && s.startsWith("--", i) then
        while i < s.length && s(i) != '\n' do
          i += 1
      else if c == '(' || c == ')' || c == ',' then
        out += c.toString
        i += 1
      else if c == '"' then
        val end = s.indexOf('"', i + 1)
        if end < 0 then
          throw error("unterminated quoted identifier")
        out += "\"" + s.substring(i + 1, end)
        i = end + 1
      else if c.isLetterOrDigit || c == '_' || c == '.' then
        val start = i
        while i < s.length && (s(i).isLetterOrDigit || s(i) == '_' || s(i) == '.') do
          i += 1
        out += s.substring(start, i).toLowerCase
      else
        throw error(s"syntax error at or near \"${c}\"")
    out.result()

  private class Parser(ts: IndexedSeq[String]):
    private var pos = 0

    private def peek: String   = ts.lift(pos).getOrElse("")
    private def next(): String =
      if pos >= ts.size then
        throw error("syntax error at end of input")
      pos += 1
      ts(pos - 1)

    private def expect(w: String): Unit =
      val t = next()
      if t != w then
        throw error(s"syntax error at or near \"${t}\": expected ${w}")

    private def accept(w: String): Boolean =
      if peek == w then
        pos += 1
        true
      else
        false

    private def name(): String =
      val t = next()
      if t.startsWith("\"") then
        t.drop(1)
      else if t.nonEmpty && (t(0).isLetter || t(0) == '_') then
        t
      else
        throw error(s"syntax error at or near \"${t}\": expected a name")

    private def parenthesizedName(): String =
      expect("(")
      val n = name()
      if peek == "," then
        throw PgError(SqlState.FeatureNotSupported, "keys and indexes over several columns")
      expect(")")
      n

    def statement(): PgTable | (String, String) =
      expect("create")
      val r =
        next() match
          case "table" =>
            table()
          case "index" =>
            index()
          case "unique" =>
            throw PgError(SqlState.FeatureNotSupported, "unique indexes are not supported")
          case t =>
            throw PgError(SqlState.FeatureNotSupported, s"create ${t} is not supported")
      if pos < ts.size then
        throw error(s"syntax error at or near \"${peek}\"")
      r

    private def index(): (String, String) =
      if peek != "on" then
        name()
      expect("on")
      val table = name()
      (table, parenthesizedName())

    private def table(): PgTable =
      if accept("if") then
        expect("not")
        expect("exists")
      val tableName = name()
      val columns   = Seq.newBuilder[PgColumn]
      val keys      = Seq.newBuilder[String]
      expect("(")
      var more = true
      while more do
        if accept("primary") then
          expect("key")
          keys += parenthesizedName()
        else
          val col   = name()
          val words = Seq.newBuilder[String]
          while !Set(",", ")", "primary", "not", "null", "").contains(peek) do
            if accept("(") then
              // A length or precision, as in varchar(20)
              while next() != ")" do
                (
              )
            else
              words += next()
          val typeName = words.result().mkString(" ")
          val tpe      = PgType
            .of(typeName)
            .getOrElse(
              throw PgError(
                SqlState.FeatureNotSupported,
                s"type \"${typeName}\" of column ${col} is not supported; use bigint, " +
                  "integer, double precision, boolean, or text"
              )
            )
          var attrs = true
          while attrs do
            if accept("primary") then
              expect("key")
              keys += col
            else if accept("not") then
              expect("null")
            else if !accept("null") then
              attrs = false
          columns += PgColumn(col, tpe)
        end if
        more = accept(",")
      end while
      expect(")")
      keys.result() match
        case Seq(k) =>
          PgTable(tableName, columns.result(), k)
        case Nil =>
          throw PgError(SqlState.FeatureNotSupported, s"table ${tableName} needs a primary key")
        case _ =>
          throw error(s"multiple primary keys for table \"${tableName}\" are not allowed")

    end table

  end Parser

end PgSchema
