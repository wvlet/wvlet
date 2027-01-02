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

import wvlet.lang.engine.generated.Rows
import wvlet.lang.engine.vector.Blob
import wvlet.lang.engine.vector.Interval

import java.util.regex.Pattern
import scala.util.matching.Regex

/** The sqllogictest files of DuckDB, of the version the tests run */
object DuckDBDialect extends SltDialect:
  def name: String          = "duckdb"
  def suffixes: Seq[String] = Seq(".test")
  def format: SltFormat     = SltFormat.DuckDB

  override def fileIsDuckDBs: Boolean = true
  override def timeoutMillis: Long    = 60000

  // "true" is a condition on a loop's variable that holds
  def databases: Set[String]       = Set("duckdb", "true")
  def rewrite(sql: String): String = sql

  def skip(q: SltRecord.Query): Option[String] =
    q.expected match
      case Expected.Lines(Seq(one)) if one.startsWith("<FILE>:") =>
        Some("the rows are in another file")
      case Expected.Lines(Nil) if q.label.isDefined =>
        Some("the rows are those of the label's other queries")
      case _ =>
        None

  def skipErrors: Option[String] = None

  def provides(requirement: String): Boolean =
    requirement.split("\\s+").toList match
      case "vector_size" :: n :: _ =>
        n.toIntOption.exists(_ <= 2048)
      case "exact_vector_size" :: n :: _ =>
        n == "2048"
      case "block_size" :: n :: _ =>
        n == "262144"
      case r :: _ =>
        provided(r)
      case Nil =>
        false

  private val provided = Set(
    "parquet",
    "json",
    "icu",
    "core_functions",
    "skip_reload",
    "noforcestorage",
    "no_force_storage",
    "no_alternative_verify",
    "no_vector_verification",
    "no_latest_storage",
    "notwindows",
    "notmingw",
    "64bit",
    "strinline"
  )

  def rules: List[(String, String, String)]                                      = Nil
  def typeRule(sql: String): Option[(String, (Char, Option[String]) => Boolean)] = None

  /** DuckDB's letters give the number of columns only: the types are asked of DuckDB */
  def classes(letter: Char): Set[String] = Set.empty

  def render(value: Any): String = SqliteDialect.render(value)

  // Settings that change how DuckDB runs a query, not what it means
  private val harmless: Regex = (
    "threads|memory_limit|max_memory|variable|disabled_optimizers|(enable|disable)_optimizer|" +
      "(enable|disable)_verification|verify_.*|debug_.*|(enable|disable)_profiling|profiling_.*|" +
      "profile_output|tracked_metrics|explain_output|.*checkpoint.*|force_compression|force_bitpacking_mode|" +
      "preserve_insertion_order|temp_directory|max_temp_directory_size|immediate_transaction_mode|" +
      "index_scan_.*|.*_threshold|max_vacuum_tasks|max_execution_time|" +
      "read_ahead_depth|.*variant_.*shredding.*|lambda_syntax|late_materialization_max_rows|" +
      "prefer_range_joins|async_threads|(enable|disable)_progress_bar|storage_compatibility_version|" +
      "operator_memory_limit|delim_join_as_cte|experimental_metadata_reuse|" +
      "table_info|show_tables|database_list|storage_info|parquet_.*|enable_external_access|" +
      "enable_object_cache|enable_external_file_cache|autoload_known_extensions|version|database_size|" +
      "autoinstall_known_extensions|allowed_.*|secret_directory|perfect_ht_.*|enable_checkpoint.*"
  ).r

  private val Setting =
    "(?i)^(?:\\s|--[^\\n]*\\n)*(set|reset|pragma|use)\\s+(?:(?:global|session|local)\\s+)?\"?(\\w+)"
      .r

  /** The setting a statement changes, and whether it is reset, unless a query means the same */
  def settings(sql: String): List[(String, Boolean)] = statements(sql)
    .map(s =>
      Tokens.replaceAllIn(
        s,
        m =>
          if m.group(1) != null then
            " "
          else
            java.util.regex.Matcher.quoteReplacement(m.matched)
      )
    )
    .flatMap(setting)

  private def setting(sql: String): Option[(String, Boolean)] = Setting
    .findFirstMatchIn(sql)
    .map(m => (m.group(1).toLowerCase, m.group(2).toLowerCase))
    .flatMap {
      case (_, name) if Default.findFirstIn(sql).isDefined =>
        Some((name, true))
      case ("use", _) =>
        Some(("use", false))
      case (_, name) if harmless.matches(name) =>
        None
      case (verb, name) =>
        Some((name, verb == "reset"))
    }

  private val Logs = "(?i)(enable|disable|truncate)_logging|enable_profil|profiling_(mode|output)".r

  def logs(sql: String): Boolean = Logs.findFirstIn(sql).isDefined

  // What the settings are anyway
  private val Default = (
    "(?i)(calendar\\W+gregorian|timezone\\W+UTC|default_null_order\\W+nulls_last|" +
      "max_expression_depth(\\W+|\\s+to\\s+)1000)[\'\"\\s;]*$"
  ).r

  // Possessive, since Java's regexes recurse. A doubled quote is two strings side by side
  // In one pass: a comment's start in a string isn't one, nor a quote in a comment
  private val Tokens = (
    "(?s)(--[^\\n]*|/\\*.*?\\*/)|(?<!\\w)[eE]'[^'\\\\]*+(?:\\\\.[^'\\\\]*+)*+'|'[^']*+'|" +
      "\"[^\"]*+\"|\\$(\\w*)\\$.*?\\$\\2\\$"
  ).r

  /** The text without comments, and with nothing in its strings and quoted names */
  def bare(sql: String): String = Tokens.replaceAllIn(
    sql,
    m =>
      if m.group(1) != null then
        " "
      else
        " x "
  )

  private def statements(sql: String): List[String] =
    val quoted = Tokens.findAllMatchIn(sql).map(m => (m.start, m.end)).toList
    val cuts   =
      sql
        .indices
        .filter(i => sql(i) == ';' && !quoted.exists((from, to) => from <= i && i < to))
        .toList
    (-1 :: cuts).zip(cuts :+ sql.length).map((from, to) => sql.substring(from + 1, to))

  private val Read   = "(?i)^[\\s(]*(select|with|from|values|table|pivot|unpivot)\\b".r
  private val Change =
    "(?i)\\b(insert\\s+into|update\\s+\\S+\\s+set|delete\\s+from|merge\\s+into)\\b".r

  /** Whether a text only reads. DuckDB's files also give statements as queries, e.g. EXPLAIN */
  def isRead(sql: String): Boolean =
    val b = bare(sql)
    Read.findFirstIn(b).isDefined && Change.findFirstIn(b).isEmpty &&
    !b.replaceAll("[;\\s]+$", "").contains(';')

  /** The text with strings and what is in parentheses left out */
  private def outside(sql: String): String =
    val sb    = StringBuilder()
    var depth = 0
    sql.foreach { c =>
      if c == '(' then
        depth += 1
      else if c == ')' then
        depth -= 1
        sb += ' '
      else if depth == 0 then
        sb += c
    }
    sb.result()

  /** Whether the rows of the whole query have an order */
  def ordered(sql: String): Boolean =
    @scala.annotation.tailrec
    def whole(s: String): Boolean =
      val out = outside(s).trim
      if out.isEmpty && s.startsWith("(") && s.endsWith(")") then
        // All of it is in parentheses
        whole(s.drop(1).dropRight(1).trim)
      else
        "(?i)\\border\\s+by\\b".r.findFirstIn(out).isDefined
    whole(bare(sql).trim.stripSuffix(";").trim)

  /** What the files' values stand for: how DuckDB's own runner reads them (result_helper.cpp) */
  def compare(q: SltRecord.Query, types: Seq[String], rows: Seq[Seq[String]]): Option[String] =
    val width  = types.size
    val actual = rows.map(_.zip(types).map((v, t) => shown(v, t)))
    val sorted =
      q.sort match
        case SortMode.NoSort =>
          actual
        case SortMode.RowSort =>
          actual.sorted(using SltRunner.rowOrder)
        case SortMode.ValueSort =>
          actual.flatten.sorted.map(Seq(_))
    val values = sorted.flatten
    q.expected match
      case Expected.Hash(n, _) if n != values.size =>
        Some(s"${n} values expected, but DuckDB has ${values.size}")
      case Expected.Hash(_, md5) =>
        Option.when(SltRunner.md5(values) != md5)("the hash of the values differs")
      case Expected.Lines(_) if q.types.length != width =>
        Some(s"${q.types.length} columns expected, but DuckDB has ${width}")
      case Expected.Lines(lines) =>
        val rowwise  = (width > 1 && lines.size == rows.size) || lines.forall(_.contains('\t'))
        val split    = lines.map(valuesOf(_, width))
        val expected =
          if rowwise then
            split.flatten
          else
            lines
        if rowwise && split.exists(_.size != width) then
          Some(s"a line that isn't of ${width} values")
        else if expected.size != values.size then
          Some(s"${expected.size} values expected, but DuckDB has ${values.size}")
        else
          values
            .indices
            .find(i => !same(values(i), expected(i), types(i % width)))
            .map(i => s"${expected(i)} expected, but DuckDB has ${values(i)}".take(300))
    end match

  end compare

  /**
    * The values of a line. An empty one at the end doesn't count, nor does any in a line of too
    * many values: the files write an empty text as (empty), and some have two tabs between values
    */
  private def valuesOf(line: String, width: Int): Seq[String] =
    val values = line.stripSuffix("\t").split("\t", -1).toSeq
    if values.size > width then
      values.filter(_.nonEmpty)
    else
      values

  private def shown(v: String, t: String): String =
    (v, t) match
      case (null, _) =>
        "NULL"
      case ("true", "BOOLEAN") =>
        "1"
      case ("false", "BOOLEAN") =>
        "0"
      case ("", _) =>
        "(empty)"
      case _ =>
        v.replace("\u0000", "\\0")

  private def double(s: String): Option[Double] =
    s.trim.toLowerCase.stripPrefix("+") match
      case "nan" | "-nan" =>
        Some(Double.NaN)
      case "inf" | "infinity" =>
        Some(Double.PositiveInfinity)
      case "-inf" | "-infinity" =>
        Some(Double.NegativeInfinity)
      case x =>
        x.toDoubleOption

  /** The engine has lists and structs, but doesn't type their columns */
  def isNested(cls: Option[String]): Boolean = cls.exists(c =>
    c.endsWith("]") || c == "struct" || c == "map" || c == "tuple" || c == "interval"
  )

  // JDBC has no text for a blob, and the engine has fewer names of types
  def typed(rows: Rows, types: Seq[String], text: Seq[Seq[String]]): Rows =
    def scalar(c: String): String =
      c match
        case "utinyint" | "usmallint" | "uinteger" =>
          "integer"
        case "ubigint" | "uhugeint" =>
          "hugeint"
        case "timestamp with time zone" | "timestamptz_ns" =>
          "timestamptz"
        // The engine holds these as microseconds, rounded to the unit
        case "timestamp_s" | "timestamp_ms" | "timestamp_ns" =>
          "timestamp"
        case c =>
          c
    // The elements of a list by the same names
    def named(c: String): String =
      val i = c.indexOf('[')
      if i < 0 then
        scalar(c)
      else
        scalar(c.substring(0, i)) + c.substring(i)
    val classes = rows.types.map(_.map(named))
    val values  = rows
      .rows
      .zip(text)
      .map((r, t) =>
        r.indices
          .map(i =>
            if types(i) == "BLOB" && r(i) != null then
              ("blob", t(i))
            else if types(i) == "INTERVAL" && r(i) != null then
              interval(t(i))
            else
              r(i)
          )
      )
    widened(Rows(classes, values))

  end typed

  private val IntervalPart = "(-?\\d+) (year|month|day)s?".r
  private val IntervalTime = "(-?)(\\d+):(\\d\\d):(\\d\\d)(?:\\.(\\d+))?".r.unanchored

  /** Days and the time as one count of microseconds, as equal intervals compare */
  def interval(text: String): Any =
    val parts = IntervalPart.findAllMatchIn(text).map(m => m.group(2) -> m.group(1).toLong).toMap
    val time  =
      text match
        case IntervalTime(sign, h, m, s, f) =>
          val micros =
            (h.toLong * 3600 + m.toLong * 60 + s.toLong) * 1000000 +
              Option(f).map(_.padTo(6, '0').take(6).toLong).getOrElse(0L)
          if sign == "-" then
            -micros
          else
            micros
        case _ =>
          0L
    interval(
      parts.getOrElse("year", 0L) * 12 + parts.getOrElse("month", 0L),
      parts.getOrElse("day", 0L) * 86400000000L + time
    )

  private def interval(months: Long, micros: Long): Any =
    ("interval", s"${months} months ${micros} microseconds")

  /** The engine's intervals and binary values as [[typed]] gives DuckDB's */
  def withEngineValues(rows: Rows, values: Seq[Seq[Any]]): Rows = Rows(
    rows.types.map(_.map(_.replaceFirst("^binary\\b", "blob"))),
    rows
      .rows
      .zip(values)
      .map((r, vs) =>
        r.zip(vs)
          .map {
            case (_, Interval(months, days, micros)) =>
              interval(months, days * 86400000000L + micros)
            case (_, b: Blob) =>
              ("blob", b.toString)
            case (v, _) =>
              v
          }
      )
  )

  private val NoText =
    "\\b(INTERVAL|BLOB|UUID|TIME\\w*|DATE|BIT|ENUM|VARIANT|JSON|GEOMETRY|UNION|BIGNUM)\\b".r

  /** A list or struct of values that JDBC gives as objects without a comparable text */
  def unreadableInside(t: String): Boolean =
    (t.endsWith("]") || t.startsWith("STRUCT") || t.startsWith("MAP") || t.startsWith("TUPLE")) &&
      NoText.findFirstIn(t.replaceAll("\"[^\"]*\"|'[^']*'", "x")).isDefined

  private val ownTimeLimit = "expects DuckDB's max_execution_time to stop it"

  /** Queries whose result is of the machine, so that no entry of the list can hold it */
  private val unstable: Map[String, (String, String)] = Map(
    "aggregate/aggregates/test_skewness.test:131" -> (
      "skewness",
      "rounding decides whether it is NaN, other on x64 than on aarch64 (a bug, filed)"
    ),
    "settings/max_execution_time.test:48" -> ("range(100000000) t1", ownTimeLimit),
    "settings/max_execution_time.test:98" -> ("range(100000000) t(i) GROUP BY 1", ownTimeLimit)
  )

  /** Only the query that was meant: lines move when the files are updated */
  def unstableReason(place: String, sql: String): Option[String] = unstable
    .get(place)
    .collect {
      case (text, reason) if sql.contains(text) =>
        reason
    }

  /**
    * Skipped queries that end their file: the next ones also expect DuckDB's time limit, and fill
    * the heap of a worker without it
    */
  val endsFile: Set[String] = Set("settings/max_execution_time.test:98")

  /** Files that aren't run, with the reason: their queries are skipped */
  val excluded: Map[String, String] = Map(
    "function/string/test_levenshtein_interrupt.test" -> "takes too long",
    "join/inner/null_safe_runtime_filter_plan.test"   -> "takes too long",
    "optimizer/plan/test_filter_pushdown_large.test"  -> "fills a heap of 2 GB or not",
    "types/bignum/test_bignum_sum.test"               -> "takes too long"
  )

  private val Width = "(?<=[0-9])(L|:hugeint|:BigInt)(?=[,\\]}=]|$)".r

  /** Integers of every width are one class, also in lists and structs */
  def widened(rows: Rows): Rows = rows.copy(rows =
    rows
      .rows
      .map(
        _.map {
          case ("nested", s: String) =>
            ("nested", Width.replaceAllIn(s, ""))
          case v =>
            v
        }
      )
  )

  private val Exact  = "(?:U?(?:TINY|SMALL|BIG|HUGE)?INT(?:EGER)?|DECIMAL.*)".r
  private val Regexp = "(?s)<(!?)REGEX>:(.*)".r

  private val DigitSeparator = "(?<=[0-9])_(?=[0-9])".r

  private def same(actual: String, expected: String, t: String): Boolean =
    def number(s: String) = scala.util.Try(java.math.BigDecimal(s.trim)).toOption
    (expected, t) match
      case _ if actual == expected =>
        true
      case (Regexp(not, re), _) =>
        Pattern.compile(re, Pattern.DOTALL).matcher(actual).matches() == not.isEmpty
      case (_, "BOOLEAN") =>
        Set("true", "false")(expected.toLowerCase) &&
        (expected.toLowerCase == "true") ==
          (actual == "1") && actual != "NULL"
      case (_, "DOUBLE" | "FLOAT") =>
        (double(actual), double(expected)) match
          case (Some(a), Some(e)) =>
            // DuckDB takes 1% of the value, but a file has the digits it has
            a == e || (a.isNaN && e.isNaN) || math.abs(a - e) <= math.abs(a) * 0.01 + 1e-8
          case _ =>
            false
      case (_, Exact()) =>
        // The files may write 1_000, as DuckDB casts their values to the type of the column
        (number(actual), number(DigitSeparator.replaceAllIn(expected, ""))) match
          case (Some(a), Some(e)) =>
            a.compareTo(e) == 0
          case _ =>
            false
      case _ =>
        false

  end same

end DuckDBDialect
