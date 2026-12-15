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

import scala.collection.mutable

/**
  * Reads table definitions from PostgreSQL DDL:
  *
  * {{{
  * create table accounts (id bigint primary key, email text, balance integer);
  * create index on accounts (email);
  * }}}
  *
  * A table needs a primary key: one column marked inline, or `primary key (col, ...)` over one or
  * more columns. `not null` and `null` are accepted and ignored. An index covers one column outside
  * the primary key.
  */
object TableDdl:
  /**
    * Splits a query string into statements at semicolons outside quotes and comments. Blank
    * statements are dropped.
    */
  private[table] def split(sql: String): Seq[String] =
    val out                       = Seq.newBuilder[String]
    var start                     = 0
    var i                         = 0
    val n                         = sql.length
    def skipQuoted(q: Char): Unit =
      i += 1
      var done = false
      while !done && i < n do
        if sql(i) == q then
          if i + 1 < n && sql(i + 1) == q then
            i += 2
          else
            i += 1
            done = true
        else
          i += 1
    while i < n do
      sql(i) match
        case 'e' | 'E'
            if i + 1 < n && sql(i + 1) == '\'' &&
              (i == 0 || !(sql(i - 1).isLetterOrDigit || sql(i - 1) == '_')) =>
          // E'...' strings escape quotes with a backslash too
          i += 2
          var done = false
          while !done && i < n do
            sql(i) match
              case '\\' =>
                i += 2
              case '\'' if i + 1 < n && sql(i + 1) == '\'' =>
                i += 2
              case '\'' =>
                i += 1
                done = true
              case _ =>
                i += 1
        case '\'' | '"' =>
          skipQuoted(sql(i))
        case '-' if i + 1 < n && sql(i + 1) == '-' =>
          while i < n && sql(i) != '\n' do
            i += 1
        case '/' if i + 1 < n && sql(i + 1) == '*' =>
          val end = sql.indexOf("*/", i + 2)
          i =
            if end < 0 then
              n
            else
              end + 2
        case ';' =>
          out += sql.substring(start, i)
          i += 1
          start = i
        case _ =>
          i += 1
    end while
    out += sql.substring(start)
    out.result().filter(s => stripComments(s).nonEmpty)

  end split

  private def stripComments(s: String): String =
    var t       = s.trim
    var changed = true
    while changed do
      changed = false
      if t.startsWith("--") then
        val nl = t.indexOf('\n')
        t =
          if nl < 0 then
            ""
          else
            t.substring(nl + 1).trim
        changed = true
      else if t.startsWith("/*") then
        val end = t.indexOf("*/")
        t =
          if end < 0 then
            ""
          else
            t.substring(end + 2).trim
        changed = true
    t

  def parse(ddl: String): Seq[OltpTable] =
    val tables = mutable.LinkedHashMap.empty[String, OltpTable]
    split(ddl).foreach { stmt =>
      val p = Parser(tokens(stmt))
      p.statement() match
        case t: OltpTable =>
          if tables.contains(t.name.toLowerCase) then
            throw error(s"table \"${t.name}\" is defined twice")
          tables(t.name.toLowerCase) = t
        case (table: String, column: String) =>
          val t = tables.getOrElse(
            table.toLowerCase,
            throw TableError(SqlState.UndefinedTable, s"relation \"${table}\" does not exist")
          )
          if !t.columns.exists(_.name.equalsIgnoreCase(column)) then
            throw TableError(
              SqlState.UndefinedColumn,
              s"column \"${column}\" does not exist in table \"${table}\""
            )
          if t.primaryKey.exists(_.equalsIgnoreCase(column)) then
            throw TableError(
              SqlState.FeatureNotSupported,
              s"column \"${column}\" is in the primary key of \"${table}\", which can't be indexed"
            )
          if !t.indexes.exists(_.equalsIgnoreCase(column)) then
            tables(table.toLowerCase) = t.withIndexes(t.indexes :+ column)
    }
    tables.values.toSeq

  end parse

  private def error(msg: String) = TableError(SqlState.SyntaxError, msg)

  private val unsupportedConstraints = Set(
    "default",
    "unique",
    "references",
    "check",
    "generated",
    "constraint",
    "collate"
  )

  /** Words (lower-cased unless double-quoted), numbers, and the punctuation ( ) , . */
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
      else if c == '/' && s.startsWith("/*", i) then
        val end = s.indexOf("*/", i + 2)
        if end < 0 then
          throw error("unterminated /* comment")
        i = end + 2
      else if c == '(' || c == ')' || c == ',' then
        out += c.toString
        i += 1
      else if c == '"' then
        val name = StringBuilder()
        var j    = i + 1
        var open = true
        while open do
          if j >= s.length then
            throw error("unterminated quoted identifier")
          if s(j) == '"' then
            if s.startsWith("\"\"", j) then
              name += '"'
              j += 2
            else
              open = false
              j += 1
          else
            name += s(j)
            j += 1
        out += "\"" + name.result()
        i = j
      else if c == '.' then
        out += "."
        i += 1
      else if c.isLetterOrDigit || c == '_' then
        val start = i
        while i < s.length && (s(i).isLetterOrDigit || s(i) == '_') do
          i += 1
        out += s.substring(start, i).toLowerCase
      else
        throw error(s"syntax error at or near \"${c}\"")
      end if
    end while
    out.result()

  end tokens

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

    /** A name, optionally qualified by the `public` schema */
    private def qualifiedName(): String =
      val n = name()
      if accept(".") then
        if n != "public" then
          throw TableError(
            SqlState.FeatureNotSupported,
            s"schema \"${n}\" is not supported; tables live in the public schema"
          )
        name()
      else
        n

    private def name(): String =
      val t = next()
      if t.startsWith("\"") then
        t.drop(1)
      else if t.nonEmpty && (t(0).isLetter || t(0) == '_') then
        t
      else
        throw error(s"syntax error at or near \"${t}\": expected a name")

    private def parenthesizedName(): String =
      parenthesizedNames() match
        case Seq(n) =>
          n
        case _ =>
          throw TableError(SqlState.FeatureNotSupported, "indexes over several columns")

    private def parenthesizedNames(): Seq[String] =
      expect("(")
      val names = Seq.newBuilder[String]
      names += name()
      while accept(",") do
        names += name()
      expect(")")
      names.result()

    def statement(): OltpTable | (String, String) =
      expect("create")
      val r =
        next() match
          case "table" =>
            table()
          case "index" =>
            index()
          case "unique" =>
            throw TableError(SqlState.FeatureNotSupported, "unique indexes are not supported")
          case t =>
            throw TableError(SqlState.FeatureNotSupported, s"create ${t} is not supported")
      if pos < ts.size then
        throw error(s"syntax error at or near \"${peek}\"")
      r

    private def index(): (String, String) =
      if accept("if") then
        expect("not")
        expect("exists")
      if peek != "on" then
        name()
      expect("on")
      val table = qualifiedName()
      (table, parenthesizedName())

    private def table(): OltpTable =
      if accept("if") then
        expect("not")
        expect("exists")
      val tableName = qualifiedName()
      val columns   = Seq.newBuilder[OltpColumn]
      val keys      = Seq.newBuilder[Seq[String]]
      expect("(")
      var more = true
      while more do
        if accept("primary") then
          expect("key")
          keys += parenthesizedNames()
        else
          val col   = name()
          val words = Seq.newBuilder[String]
          while !Set(",", ")", "primary", "not", "null", "").contains(peek) do
            if unsupportedConstraints.contains(peek) then
              throw TableError(
                SqlState.FeatureNotSupported,
                s"${peek} in column definitions is not supported"
              )
            if accept("(") then
              // A length or precision, as in varchar(20)
              while next() != ")" do
                (
              )
            else
              words += next()
          val typeName = words.result().mkString(" ")
          val tpe      = ColumnType
            .of(typeName)
            .getOrElse(
              throw TableError(
                SqlState.FeatureNotSupported,
                s"type \"${typeName}\" of column ${col} is not supported; use bigint, " +
                  "integer, double precision, boolean, or text"
              )
            )
          var attrs = true
          while attrs do
            if accept("primary") then
              expect("key")
              keys += Seq(col)
            else if accept("not") then
              expect("null")
            else if !accept("null") then
              attrs = false
          columns += OltpColumn(col, tpe)
        end if
        more = accept(",")
      end while
      expect(")")
      keys.result() match
        case Seq(k) =>
          val cols = columns.result()
          k.find(c => !cols.exists(_.name.equalsIgnoreCase(c)))
            .foreach { c =>
              throw TableError(
                SqlState.UndefinedColumn,
                s"column \"${c}\" named in key does not exist"
              )
            }
          k.groupBy(_.toLowerCase)
            .collectFirst { case (_, Seq(c, _, _*)) =>
              c
            }
            .foreach { c =>
              throw TableError(
                SqlState.DuplicateColumn,
                s"column \"${c}\" appears twice in primary key constraint"
              )
            }
          OltpTable(tableName, cols, k)
        case Nil =>
          throw TableError(SqlState.FeatureNotSupported, s"table ${tableName} needs a primary key")
        case _ =>
          throw error(s"multiple primary keys for table \"${tableName}\" are not allowed")

    end table

  end Parser

end TableDdl
