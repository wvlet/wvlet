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
package wvlet.lang.engine.logictest

import scala.collection.mutable

/** How a query's rows are ordered before they are compared */
enum SortMode:
  case NoSort,
    RowSort,
    ValueSort

enum StatementResult:
  case Ok,
    Error,
    Maybe

/** The rows a file expects */
enum Expected:
  /** The lines as they are in the file */
  case Lines(lines: Seq[String])

  /** MD5 of the values, each with a line feed */
  case Hash(values: Int, md5: String)

/** One record of a sqllogictest file. `line` is 1-based */
sealed trait SltRecord:
  def line: Int

object SltRecord:
  /** `conditions` are (skipif or onlyif, database), all of which must hold */
  case class Statement(
      line: Int,
      result: StatementResult,
      sql: String,
      conditions: Seq[(String, String)] = Nil
  ) extends SltRecord

  /** `notes` are the comment lines right above the record */
  case class Query(
      line: Int,
      types: String,
      sort: SortMode,
      label: Option[String],
      sql: String,
      expected: Expected,
      conditions: Seq[(String, String)] = Nil,
      notes: Seq[String] = Nil
  ) extends SltRecord

  /** A query that must fail */
  case class QueryError(
      line: Int,
      sql: String,
      conditions: Seq[(String, String)] = Nil,
      notes: Seq[String] = Nil
  ) extends SltRecord

  case class Halt(line: Int, conditions: Seq[(String, String)] = Nil) extends SltRecord
  case class Require(line: Int, what: String)                         extends SltRecord
  case class Control(line: Int, name: String, value: String)          extends SltRecord
  case class HashThreshold(line: Int, n: Int)                         extends SltRecord
  case class Loop(line: Int, variable: String, values: Seq[String], body: Seq[SltRecord])
      extends SltRecord

  /** A directive the runner doesn't know. It may change what the records after it mean */
  case class Unknown(line: Int, text: String, inside: Seq[SltRecord] = Nil) extends SltRecord

  /** Replace a loop's variable in a record */
  def substitute(r: SltRecord, variable: String, value: String): SltRecord =
    def sub(s: String) = s.replace(s"$${${variable}}", value)
    r match
      case s: Statement =>
        s.copy(sql = sub(s.sql))
      case q: Query =>
        val expected =
          q.expected match
            case Expected.Lines(ls) =>
              Expected.Lines(ls.map(sub))
            case h =>
              h
        q.copy(sql = sub(q.sql), expected = expected, label = q.label.map(sub))
      case q: QueryError =>
        q.copy(sql = sub(q.sql))
      case l: Loop =>
        l.copy(values = l.values.map(sub), body = l.body.map(substitute(_, variable, value)))
      case u: Unknown =>
        u.copy(text = sub(u.text))
      case other =>
        other

end SltRecord

/** Reads the sqllogictest format of SQLite, sqllogictest-rs (DataFusion), and DuckDB */
object SltParser:
  import SltRecord.*

  private val HashLine = """(\d+) values hashing to ([0-9a-f]{32})""".r
  private val Types    = "[A-Z]+".r

  def parse(text: String): Seq[SltRecord] = Parser(text.linesIterator.toArray).records(None)

  private class Parser(lines: Array[String]):
    private var i = 0

    private def blank(s: String) = s.trim.isEmpty

    /** The lines up to a blank line or the result separator */
    private def body(): String =
      val out = mutable.ArrayBuffer.empty[String]
      while i < lines.length && !blank(lines(i)) && lines(i).trim != "----" do
        out += lines(i)
        i += 1
      out.mkString("\n")

    /** The lines after the separator, up to a blank line. None without a separator */
    private def result(): Option[Seq[String]] =
      Option.when(i < lines.length && lines(i).trim == "----") {
        i += 1
        val out = mutable.ArrayBuffer.empty[String]
        while i < lines.length && !blank(lines(i)) do
          out += lines(i)
          i += 1
        out.toSeq
      }

    /** The records up to the end of the file, or of the loop that starts at line `loop` */
    def records(loop: Option[Int]): Seq[SltRecord] =
      val out        = mutable.ArrayBuffer.empty[SltRecord]
      var conditions = Vector.empty[(String, String)]
      var notes      = Vector.empty[String]
      var ended      = false
      while !ended && i < lines.length do
        val at    = i + 1
        val line  = lines(i).trim
        val words = line.split("\\s+").toList
        i += 1
        if line.isEmpty then
          notes = Vector.empty
        else if line.startsWith("#") then
          notes :+= line
        else
          words match
            case (c @ ("skipif" | "onlyif")) :: db :: _ =>
              conditions :+= (c, db)
            case _ =>
              words match
                case "endloop" :: Nil if loop.isDefined =>
                  ended = true
                case ("loop" | "foreach") :: _ if conditions.nonEmpty =>
                  // Its body must not run, but its queries are counted
                  out += Unknown(at, s"a loop under ${conditions.head._1}", records(Some(at)))
                case "loop" :: v :: from :: to :: Nil
                    if from.toIntOption.isDefined && to.toIntOption.isDefined =>
                  val values = (from.toInt until to.toInt).map(_.toString)
                  out += Loop(at, v, values, records(Some(at)))
                case "foreach" :: v :: values =>
                  out += Loop(at, v, values, records(Some(at)))
                case _ =>
                  out += record(at, line, words, conditions, notes)
              conditions = Vector.empty
              notes = Vector.empty
      end while
      if loop.isDefined && !ended then
        out += Unknown(loop.get, "a loop without endloop")
      out.toSeq

    end records

    private def record(
        at: Int,
        line: String,
        words: List[String],
        conditions: Seq[(String, String)],
        notes: Seq[String]
    ): SltRecord =
      // An unknown record is read to its end, so that its lines aren't read as directives
      def unknown(): SltRecord =
        val sql = body()
        result()
        val inside =
          if words.head == "query" then
            Seq(QueryError(at, sql))
          else
            Nil
        Unknown(at, line.take(60), inside)
      val parsed =
        words match
          case "statement" :: "ok" :: Nil =>
            val sql = body()
            result()
            Statement(at, StatementResult.Ok, sql, conditions)
          case "statement" :: "error" :: _ =>
            val sql = body()
            result()
            Statement(at, StatementResult.Error, sql, conditions)
          case "statement" :: "maybe" :: Nil =>
            val sql = body()
            result()
            Statement(at, StatementResult.Maybe, sql, conditions)
          case "query" :: "error" :: _ =>
            val sql = body()
            result()
            QueryError(at, sql, conditions, notes)
          case "query" :: Types() :: rest if rest.size <= 2 =>
            val sql  = body()
            val rows = result()
            val sort =
              rest.headOption match
                case None | Some("nosort") =>
                  Some(SortMode.NoSort)
                case Some("rowsort") =>
                  Some(SortMode.RowSort)
                case Some("valuesort") =>
                  Some(SortMode.ValueSort)
                case _ =>
                  None
            (sort, rows) match
              case (Some(s), Some(ls)) =>
                val expected =
                  ls match
                    case Seq(HashLine(n, md5)) =>
                      Expected.Hash(n.toInt, md5)
                    case _ =>
                      Expected.Lines(ls)
                Query(at, words(1), s, rest.drop(1).headOption, sql, expected, conditions, notes)
              case (Some(_), None) =>
                Unknown(at, "a query without expected rows", Seq(QueryError(at, sql)))
              case (None, _) =>
                Unknown(at, line.take(60), Seq(QueryError(at, sql)))
          case "halt" :: Nil =>
            Halt(at, conditions)
          case "hash-threshold" :: n :: Nil if n.toIntOption.isDefined =>
            HashThreshold(at, n.toInt)
          case "control" :: name :: value :: Nil =>
            Control(at, name, value)
          case "require" :: what if what.nonEmpty =>
            Require(at, what.mkString(" "))
          case _ =>
            unknown()
      if conditions.isEmpty then
        parsed
      else
        parsed match
          case _: (Statement | Query | QueryError | Halt | Unknown) =>
            parsed
          case _ =>
            Unknown(at, s"${line.take(60)} under a condition")

    end record

  end Parser

end SltParser
