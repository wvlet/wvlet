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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.Ran
import wvlet.uni.test.UniTest

/** The suite itself: what it reads, what it skips, and that it can fail */
class SltRunnerTest extends UniTest:
  import SltRecord.*

  SltDialect.silence()

  private def run(text: String, fault: String => String = identity): List[SltOutcome] =
    val out = List.newBuilder[SltOutcome]
    SltRunner(SqliteDialect, fault = fault).run("test", text)(r => out += r.outcome)
    out.result()

  private def labels(text: String): List[String] = run(text).map(o => s"${o.label}: ${o.detail}")

  private val table =
    """statement ok
      |CREATE TABLE t1(a INTEGER, b FLOAT)
      |
      |statement ok
      |INSERT INTO t1 VALUES (1, 1.5), (2, 13.14), (3, NULL)
      |
      |""".stripMargin

  test("read records, conditions, and hashes", Integration) {
    val records = SltParser.parse("""hash-threshold 8
        |control resultmode valuewise
        |
        |# a note
        |skipif postgres
        |query IR rowsort label-1
        |SELECT a,
        |  b FROM t1
        |----
        |1
        |1.5
        |
        |query I valuesort
        |SELECT a FROM t1
        |----
        |3 values hashing to 00000000000000000000000000000000
        |
        |onlyif mysql
        |query error some message
        |SELECT x
        |
        |halt
        |""".stripMargin)
    records shouldBe
      List(
        HashThreshold(1, 8),
        Control(2, "resultmode", "valuewise"),
        Query(
          6,
          "IR",
          SortMode.RowSort,
          Some("label-1"),
          "SELECT a,\n  b FROM t1",
          Expected.Lines(List("1", "1.5")),
          List("skipif" -> "postgres"),
          List("# a note")
        ),
        Query(13, "I", SortMode.ValueSort, None, "SELECT a FROM t1", Expected.Hash(3, "0" * 32)),
        QueryError(19, "SELECT x", List("onlyif" -> "mysql")),
        Halt(22)
      )
  }

  test("run loops, also nested ones", Integration) {
    labels("""loop i 0 2
        |
        |foreach j 5 6
        |
        |query I
        |SELECT ${i} + ${j}
        |----
        |5
        |
        |endloop
        |
        |endloop
        |""".stripMargin).map(_.takeWhile(_ != ':')) shouldBe
      List("compared") ++ List.fill(3)("only the file differs")
  }

  test("compare rows, hashes, orders, and type classes", Integration) {
    def query(header: String, sql: String, rows: String) =
      labels(s"${table}query ${header}\n${sql}\n----\n${rows}\n")
        .map(l => l.takeWhile(_ != ':'))
        .mkString
    query("IR rowsort", "SELECT a, b FROM t1", "1\n1.5\n2\n13.14\n3\nNULL") shouldBe "compared"
    // Values sorted as text
    query("IR valuesort", "SELECT a, b FROM t1", "1\n1.5\n13.14\n2\n3\nNULL") shouldBe "compared"
    query("I rowsort", "SELECT a FROM t1", "1\n2\n4") shouldBe "only the file differs"
    query("I rowsort", "SELECT a FROM t1", "1\n2") shouldBe "only the file differs"
    query("I nosort", "SELECT a FROM t1 ORDER BY a DESC", "3\n2\n1") shouldBe "compared"
    query("I nosort", "SELECT a FROM t1 ORDER BY a DESC", "1\n2\n3") shouldBe
      "only the file differs"
    query("I nosort", "SELECT a FROM t1", "3\n1\n2") shouldBe "compared"
    query("II rowsort", "SELECT a FROM t1 WHERE a = 1", "1\n1") shouldBe "only the file differs"
    // The MD5 of "1\n2\n3\n"
    val md5 = "c0710d6b4f15dfa88f600b0e6b624077"
    query("I rowsort", "SELECT a FROM t1", s"3 values hashing to ${md5}") shouldBe "compared"
    query("I rowsort", "SELECT a + 1 FROM t1", s"3 values hashing to ${md5}") shouldBe
      "only the file differs"
    query("I rowsort", "SELECT a FROM t1 WHERE a > 5", "") shouldBe "compared, empty"
    query("R rowsort", "SELECT b FROM t1 WHERE a = 3", "NULL") shouldBe "compared, only NULLs"
    // DuckDB has an integer too, so it is the file's letter that differs
    query("R rowsort", "SELECT a FROM t1 WHERE a = 1", "1") shouldBe "only the file differs"
  }

  test("skip what isn't what the file says, and say why", Integration) {
    val q                     = "\nquery I\nSELECT a FROM t1 WHERE a = 1\n----\n1\n"
    def skipped(text: String) = labels(text).last
    skipped(s"${table}${q}") shouldBe "compared: "
    skipped(s"${table}statement ok\nINSERT INTO t1 VALUES (1)\n${q}") shouldBe
      "skipped: a statement that DuckDB rejects"
    skipped(
      s"${table}statement ok\nCREATE VIEW v AS SELECT 1 AS a\n${q.replace("t1", "v")}"
    ) shouldBe "skipped: reads a view"
    skipped(
      s"statement ok\nCREATE TABLE t1(a HUGEINT)\n\nstatement ok\nINSERT INTO t1 VALUES (1)\n${q}"
    ) shouldBe "skipped: a table with types that Parquet lacks"
    // What is written from a table that can't be trusted can't be either
    skipped(
      s"${table}statement ok\nINSERT INTO t1 VALUES (1)\n\n" +
        s"statement ok\nCREATE TABLE t2 AS SELECT * FROM t1\n${q.replace("t1", "t2")}"
    ) shouldBe "skipped: a statement that DuckDB rejects"
    skipped(s"${table}statement error nope\nDELETE FROM t1\n${q}") shouldBe
      "skipped: a statement with an error of the file's database"
    skipped(s"${table}statement error nope\nCREATE INDEX i ON t1(a)\n${q}") shouldBe "compared: "
    val rejected = "statement ok\nINSERT INTO t1 VALUES (1)\n\n"
    val anything = "a statement that DuckDB rejects, which may have changed anything"
    skipped(s"${table}statement ok\nCOMMIT\n${q}") shouldBe s"skipped: ${anything}"
    skipped(s"${table}statement ok\nBEGIN\n\n${rejected}${q}") shouldBe s"skipped: ${anything}"
    // Also through a view of before
    skipped(
      s"${table}statement ok\nCREATE VIEW v AS SELECT * FROM t1\n\n${rejected}" +
        s"statement ok\nCREATE TABLE t2 AS SELECT * FROM v\n${q.replace("t1", "t2")}"
    ) shouldBe "skipped: a statement that DuckDB rejects"
    skipped(
      "statement ok\nCREATE TABLE \"my é\"(a INTEGER)\n\n" +
        "statement ok\nINSERT INTO \"my é\" VALUES (1, 2)\n\n" +
        "query I\nSELECT a FROM \"my é\"\n----\n1\n"
    ) shouldBe "skipped: a statement that DuckDB rejects"
    skipped(
      s"${table}statement ok\nCREATE SCHEMA s\n\nstatement ok\nCREATE TABLE s.t1(a INTEGER)\n${q}"
    ) shouldBe "skipped: a table outside the main schema"
    // Queries that don't run are counted, also in a loop
    labels(s"skipif postgres\nloop i 0 2\n${q}\nendloop\n\nquery I oddsort\nSELECT 1\n----\n1\n")
      .size shouldBe 2
    // A failed statement isn't held against relations it doesn't name
    skipped(s"${table}statement ok\nCREATE VIEW v AS SELECT x FROM none\n${q}") shouldBe
      "compared: "
    skipped(s"${table}frobnicate\n${q}") shouldBe "skipped: unknown directive: frobnicate"
    skipped(s"${table}require icu\n${q}") shouldBe "skipped: require icu"
    skipped(s"${table}halt\n${q}") shouldBe "skipped: after halt"
    skipped(s"${table}control sortmode rowsort\n${q}") shouldBe
      "skipped: unknown control sortmode rowsort"
    skipped(s"${table}onlyif mysql${q}") shouldBe "skipped: onlyif mysql"
    skipped(s"${table}skipif mysql${q}") shouldBe "compared: "
    // Tables change between queries
    labels(s"${table}${q}\nstatement ok\nDELETE FROM t1\n${q}").map(_.takeWhile(_ != ':')) shouldBe
      List("compared", "only the file differs")
  }

  test("tell the engine's wrong rows from the file's", Integration) {
    def query(sql: String, rows: String, fault: String => String, types: String = "I") =
      run(s"${table}query ${types} rowsort\n${sql}\n----\n${rows}\n", fault)
        .map(o => o.label)
        .mkString
    val sql = "SELECT a FROM t1 WHERE a >= 2"
    query(sql, "2\n3", identity) shouldBe "compared"
    query(sql, "2\n3", _.replace(">=", ">")) shouldBe "rows differ"
    query(sql, "2\n3", _.replace("SELECT a", "SELECT a + 0.5")) shouldBe "rows differ"
    query(sql, "2\n3", _.replace("SELECT a", "SELECT cast(a as double)")) shouldBe
      "same values, other class"
    query(sql, "2\n3", _ => "SELECT no_such_column FROM t1") shouldBe "exception"
    query(sql, "2\n3", _ => "SELECT a FROM") shouldBe "rejected"
    query(sql, "2\n3", _.replace("SELECT a", "SELECT cast(a as decimal(9, 0))")) shouldBe
      "same values, other class"
    // A rule of the file's database doesn't excuse what DuckDB gets right without it
    val ordered = "SELECT a FROM t1 ORDER BY a"
    run(
      s"${table}query I nosort\n${ordered}\n----\n1\n2\n3\n",
      _.replace("ORDER BY a", "ORDER BY a DESC")
    ).map(_.label) shouldBe List("rows differ")
    query(
      "SELECT b FROM t1 WHERE a = 1",
      "1.5",
      _.replace("SELECT b", "SELECT cast('Infinity' as double)"),
      "R"
    ) shouldBe "rows differ"
    // The file's value by chance, where the file divides as integers: DuckDB has 0.5
    val half = "SELECT a / 2 FROM t1 WHERE a = 1"
    query(half, "0", _.replace("a / 2", "cast(0 as double)")) shouldBe "rows differ"
    // Exact values aren't compared with a tolerance
    run("query R nosort\nSELECT 12345678901.00\n----\n12345678901\n", _.replace("901.00", "902.00"))
      .map(_.label) shouldBe List("rows differ")
    run(
      s"${table}query II nosort\nSELECT 10000000000, a / 2 FROM t1 ORDER BY a\n----\n" +
        "10000000000\n0\n10000000000\n1\n10000000000\n1\n",
      _.replace("10000000000", "10000000001")
    ).map(_.label) shouldBe List("rows differ")
    // All three differ
    query(sql, "7\n8", _.replace(">=", ">")) shouldBe "rows differ"
  }

  test("name the rule of the file's database that explains a difference", Integration) {
    def query(sql: String, rows: String) =
      run(s"${table}query I rowsort\n${sql}\n----\n${rows}\n")
        .map {
          case SltOutcome.OnlyFileDiffers(_, rule) =>
            rule.getOrElse("none")
          case o =>
            o.label
        }
        .mkString
    query("SELECT a / 2 FROM t1", "0\n1\n1") shouldBe
      "integers divide as integers, and by zero give NULL"
    // The values are the same, but not the type
    query("SELECT a / 1 FROM t1 WHERE a = 1", "1") shouldBe
      "integers divide as integers, and by zero give NULL"
    run(s"${table}query R rowsort\nSELECT NULLIF(a, 2.5) FROM t1 WHERE a = 1\n----\n1\n") shouldBe
      List(
        SltOutcome.OnlyFileDiffers(
          "class: R, but got integer",
          Some("NULLIF has the common type of its arguments")
        )
      )
    // Not what integer division gives
    query("SELECT a / 2 FROM t1", "0\n1\n5") shouldBe "none"
  }

  test("run the queries as Wvlet, against the file's rows", Integration) {
    SqliteFlowDialect.toFlow("SELECT a FROM t WHERE a > 1").linesIterator.toList shouldBe
      List("from t", "where a > 1", "select a")
    val unit = SqliteFlowDialect.engineUnit("SELECT a FROM t")
    (unit.isSQL, SqliteDialect.engineUnit("SELECT a FROM t").isSQL) shouldBe (false, true)

    def flow(query: String, rows: String, fault: String => String = identity): SltOutcome =
      val out  = scala.collection.mutable.ListBuffer.empty[SltOutcome]
      val file =
        s"""statement ok
           |CREATE TABLE t(a INTEGER, b INTEGER)
           |
           |statement ok
           |INSERT INTO t VALUES (1, 10), (2, 20)
           |
           |query I rowsort
           |${query}
           |----
           |${rows}
           |""".stripMargin
      SltRunner(SqliteFlowDialect, fault = fault).run("test", file)(r => out += r.outcome)
      out.toList match
        case List(o) =>
          o
        case other =>
          fail(s"Not one query: ${other}")
    flow("SELECT - - a FROM t", "1\n2") shouldBe SltOutcome.Compared
    flow("SELECT CAST(a + b AS INTEGER) FROM t", "11\n22") shouldBe SltOutcome.Compared
    flow(
      "SELECT CASE WHEN a = 1 THEN CASE WHEN b = 0 THEN 5 END ELSE 6 END FROM t",
      "6\nNULL"
    ) shouldBe SltOutcome.Compared
    flow("SELECT CASE CASE a WHEN 1 THEN 2 END WHEN 2 THEN 3 ELSE 4 END FROM t", "3\n4") shouldBe
      SltOutcome.Compared
    flow("SELECT CASE WHEN a = b THEN 1 ELSE 2 END FROM t GROUP BY a = b, a, b", "2\n2") shouldBe
      SltOutcome.Compared
    flow("SELECT COUNT(*) FROM t GROUP BY a = b", "2") shouldBe SltOutcome.Compared
    flow("SELECT a FROM t", "1\n3").label shouldBe "only the file differs"
    // What is lost on the way to the engine
    flow("SELECT a FROM t WHERE a > 1", "2", _.replace(" WHERE a > 1", "")).label shouldBe
      "rows differ"
  }

  test("notice every wrong value in the sample", Integration) {
    // Any value of a file replaced: not one query may count as evidence
    val files    = SltFiles(SltCorpus.sqliteSample, SqliteDialect.suffixes)
    val name     = files.names.find(_.startsWith("select1")).get
    val outcomes = run(
      files
        .text(name)
        .replaceAll("values hashing to ....", "values hashing to 0000")
        .replaceAll("(?m)^----\n-?[0-9]+$", "----\n987654321")
    )
    outcomes.size >= 200 shouldBe true
    outcomes.count(_ == SltOutcome.Compared) shouldBe 0
  }

  test("accept a pinned difference only as it was seen", Integration) {
    def accepted(line: String, o: SltOutcome) =
      SltAccepted
        .reasonOf(SltResult(line.takeWhile(_ != ':'), line.split(":").last.toInt, "", o))
        .isDefined
    val cast = "random/expr/slt_good_14.slt:50056"
    val m    = "expected [1141], but got [1167]"
    accepted(cast, SltOutcome.OnlyFileDiffers(m)) shouldBe true
    accepted(cast, SltOutcome.OnlyFileDiffers("expected [1141], but got [1168]")) shouldBe false
    accepted(cast, SltOutcome.Differs(s"${m}; DuckDB agrees with the file")) shouldBe false
    accepted(cast, SltOutcome.OtherClass(s"${m}. Unlike DuckDB: integer is decimal")) shouldBe false
    accepted(cast, SltOutcome.TimedOut) shouldBe false
  }

  test("report an internal error as a failure, and other errors as rejected queries") {
    def outcome(e: Throwable): SltOutcome = SltRunner.failure(Ran.Failed(e.getMessage, e))
    val bug                               = outcome(
      StatusCode
        .INTERNAL_ERROR
        .newException("failed unexpectedly", java.util.NoSuchElementException("None"))
    )
    bug.label shouldBe "internal error"
    SltReport.fails(bug) shouldBe true
    outcome(MatchError("x")).label shouldBe "internal error"
    val rejected = outcome(StatusCode.SYNTAX_ERROR.newException("no 'x' here"))
    rejected shouldBe SltOutcome.Rejected(rejected.detail)
    SltReport.fails(rejected) shouldBe false
  }

  test("hand reports between JVMs without loss", Integration) {
    val report = SltReport()
    val o      = SltOutcome.Rejected("a\tb\\n\n")
    report.add(SltResult("random/expr/f.slt", 3, "select 1\n  + '\\t'", o))
    report.add(SltResult("f.slt", 4, "select 2", SltOutcome.Differs("x")))
    report.add(SltResult("f.slt", 5, "select 3", SltOutcome.InternalError("y")))
    val path = java.nio.file.Files.createTempFile("slt", ".tsv")
    try
      report.write(path)
      val read = SltReport.read(path)
      read.counts shouldBe report.counts
      read.failures shouldBe report.failures
      read.summary(_ => "") shouldBe report.summary(_ => "")
    finally
      java.nio.file.Files.delete(path)
  }

  test("keep the results of other shares when one fails", Integration) {
    val dir = java.nio.file.Files.createTempDirectory("slt-shares")
    val q   = "query I\nSELECT 1\n----\n1\n"
    // 17 files are two shares. The first one, with a file that isn't gzipped, fails
    (0 until 16).foreach(i => java.nio.file.Files.writeString(dir.resolve(f"f${i}%02d.slt"), q))
    java.nio.file.Files.writeString(dir.resolve("a.slt.gz"), q)
    try
      val report = SltWorker.run(dir, SqliteDialect, 2, dir.resolve("out"))
      report.unfinished.size shouldBe 1
      report.count("compared") shouldBe 8
      report.summary(_ => "") shouldContain "INCOMPLETE"
      // No worker takes a share
      SltWorker.run(dir, SqliteDialect, 0, dir.resolve("none")).unfinished.size shouldBe 2
      // Not a place for logs and results
      val file = java.nio.file.Files.writeString(dir.resolve("file"), "")
      intercept[java.io.IOException](SltWorker.run(dir, SqliteDialect, 1, file))
      // Can't be deleted before the share starts
      val taken = java.nio.file.Files.createDirectories(dir.resolve("taken/share-1.tsv/x"))
      SltWorker.run(dir, SqliteDialect, 2, dir.resolve("taken")).unfinished.size shouldBe 2
    finally
      java
        .nio
        .file
        .Files
        .walk(dir)
        .sorted(java.util.Comparator.reverseOrder())
        .forEach(p => java.nio.file.Files.delete(p))
  }

  private def duckdb(text: String, fault: String => String = identity): List[String] =
    val out = List.newBuilder[String]
    SltRunner(DuckDBDialect, fault = fault).run("test", text)(r =>
      out += s"${r.outcome.label}: ${r.outcome.detail}"
    )
    out.result()

  private val two =
    """statement ok
      |CREATE TABLE t1(a INTEGER, b VARCHAR)
      |
      |statement ok
      |INSERT INTO t1 VALUES (1, 'x'), (2, ''), (3, NULL)
      |
      |statement ok
      |CREATE TABLE t2(a INTEGER, d DOUBLE, f BOOLEAN)
      |
      |statement ok
      |INSERT INTO t2 VALUES (1, 0.5, true), (4, 1e20, false)
      |
      |""".stripMargin

  test("read DuckDB's files as its own runner does", Integration) {
    def query(header: String, sql: String, rows: String) =
      duckdb(s"${two}query ${header}\n${sql}\n----\n${rows}\n").map(_.takeWhile(_ != ':')).mkString
    val b = "SELECT a, b FROM t1 ORDER BY a"
    query("IT", b, "1\tx\n2\t(empty)\n3\tNULL") shouldBe "compared"
    query("IT", b, "1\nx\n2\n(empty)\n3\nNULL") shouldBe "compared"
    query("IT", b, "1\tx\n2\t(empty)\n3\ty") shouldBe "only the file differs"
    query("IT", b, "1\tx\n2\t(empty)") shouldBe "only the file differs"
    // Two tabs between values are one, but only in a line of too many values
    query("IT", b, "1\t\tx\n2\t(empty)\n3\tNULL") shouldBe "compared"
    query("IT", b, "1\t\ty\n2\t(empty)\n3\tNULL") shouldBe "only the file differs"
    query("IT", b, "1\tx\tx\n2\t(empty)\n3\tNULL") shouldBe "only the file differs"
    query("IT", b, "1\tx\n2\t\n3\tNULL") shouldBe "only the file differs"
    query("I", "SELECT d FROM t2 WHERE a = 4", "100000000000000000000.0") shouldBe "compared"
    query("I", "SELECT d FROM t2 WHERE a = 4", "200000000000000000000.0") shouldBe
      "only the file differs"
    // One _ between digits, in a number only
    query("I", "SELECT 1000000", "1_000_000") shouldBe "compared"
    query("I", "SELECT 1000", "1_001") shouldBe "only the file differs"
    Seq("_1000", "1000_", "1__000").foreach { s =>
      query("I", "SELECT 1000", s) shouldBe "only the file differs"
    }
    query("T", "SELECT '1000'", "1_000") shouldBe "only the file differs"
    query("I", "SELECT f FROM t2 ORDER BY a", "1\n0") shouldBe "compared"
    query("I", "SELECT f FROM t2 ORDER BY a", "true\nfalse") shouldBe "compared"
    query("I", "SELECT f FROM t2 ORDER BY a", "0\n1") shouldBe "only the file differs"
    query("T", "SELECT b FROM t1 WHERE a = 1", "<REGEX>:[w-y]") shouldBe "compared"
    query("T", "SELECT b FROM t1 WHERE a = 1", "<!REGEX>:[w-y]") shouldBe "only the file differs"
    query("I", "SELECT a FROM t1 WHERE a > 5", "") shouldBe "compared, empty"
    query("T", "SELECT b FROM t1 WHERE a = 3", "NULL") shouldBe "compared, only NULLs"
    // The MD5 of "1\n2\n3\n"
    val md5 = "c0710d6b4f15dfa88f600b0e6b624077"
    query("I rowsort", "SELECT a FROM t1", s"3 values hashing to ${md5}") shouldBe "compared"
    query("I rowsort", "SELECT a + 1 FROM t1", s"3 values hashing to ${md5}") shouldBe
      "only the file differs"
    // Two tables of one query
    query(
      "III",
      "SELECT t1.a, t2.a, d FROM t1, t2 WHERE t1.a <> t2.a AND t1.a = 2 ORDER BY 2",
      "2\t1\t0.5\n2\t4\t1e20"
    ) shouldBe "compared"
    // A line with a # ends the SQL, and a condition compares the loop's variable
    duckdb(s"${two}loop i 0 3\n\nonlyif i>=1\nquery I\nSELECT {i}\n----\n{i}\n\nendloop\n").map(
      _.takeWhile(_ != ':')
    ) shouldBe List("skipped", "compared", "compared")
    duckdb("foreach t <signed> !hugeint\n\nquery I\nSELECT 1::{t}\n----\n1\n\nendloop\n")
      .size shouldBe 4
    duckdb("foreach a,b 1,2 3,4\n\nquery I\nSELECT {a} + {b}\n----\n3\n\nendloop\n").map(
      _.takeWhile(_ != ':')
    ) shouldBe List("compared", "only the file differs")
  }

  test("notice wrong rows, types, and orders of DuckDB's files", Integration) {
    def query(sql: String, rows: String, fault: String => String) =
      duckdb(s"${two}query I\n${sql}\n----\n${rows}\n", fault).map(_.takeWhile(_ != ':')).mkString
    val sql = "SELECT a FROM t1 ORDER BY a"
    query(sql, "1\n2\n3", identity) shouldBe "compared"
    query(sql, "1\n2\n3", _ + " DESC") shouldBe "rows differ"
    query(sql, "1\n2\n3", _.replace("SELECT a", "SELECT a + 1")) shouldBe "rows differ"
    query(sql, "1\n2\n3", _.replace("SELECT a", "SELECT cast(a as decimal(9, 0))")) shouldBe
      "same values, other class"
    query(sql, "1\n2\n3", _ => "SELECT a FROM") shouldBe "rejected"
    // All three differ
    query(sql, "7\n8\n9", _ + " DESC") shouldBe "rows differ"
    // An order that isn't the whole query's doesn't count
    query("SELECT a FROM t1 WHERE a IN (SELECT a FROM t2 ORDER BY a)", "1", identity) shouldBe
      "compared"
    val interval = "SELECT INTERVAL '1' DAY"
    query(interval, "1 day", identity) shouldBe "compared"
    query(interval, "1 day", _.replace("'1'", "'2'")) shouldBe "rows differ"
    val blob = "SELECT encode('aü')"
    query(blob, "a\\xC3\\xBC", identity) shouldBe "compared"
    query(blob, "a\\xC3\\xBC", _.replace("a", "61")) shouldBe "rows differ"
    query("SELECT [1, 2]", "[1, 2]", _.replace("2", "3")) shouldBe "rows differ"
    query("SELECT [1, 2]", "[1, 2]", _.replace("2", "2.5")) shouldBe "rows differ"
    query("SELECT [1, 2]", "[1, 2]", identity) shouldBe "compared"
  }

  test("tell what must fail on DuckDB, and what isn't comparable", Integration) {
    def last(text: String, fault: String => String = identity) =
      duckdb(s"${two}${text}", fault).last
    val q     = "\nquery I\nSELECT a FROM t1 WHERE a = 1\n----\n1\n"
    val error = "statement error\nSELECT x FROM t1\n----\nnot found\n"
    last(error) shouldBe "both fail: "
    last(error, _ => "SELECT a FROM t1").takeWhile(_ != ':') shouldBe
      "the engine accepts what must fail"
    last("statement error\nSELECT a FROM t1\n----\n") shouldBe
      "skipped: DuckDB accepts what its file says fails"
    // A debug check's failure isn't about the query, even when the engine has its rows
    last(
      "statement ok\nSET threads=1\n\nstatement ok\nSET debug_verify_progress='error'\n\n" +
        "statement error\nSELECT sum(i) FROM unnest(range(500000)) t(i)\n----\n"
    ) shouldBe "skipped: DuckDB's progress check fails it, which isn't about the query"
    last(q) shouldBe "compared: "
    last(s"statement ok\nSET default_null_order = 'nulls_first'\n${q}") shouldBe
      "skipped: after setting default_null_order"
    last(
      s"statement ok\nSET default_null_order = 'nulls_first'\n\n" +
        s"statement ok\nRESET default_null_order\n${q}"
    ) shouldBe "compared: "
    last(s"statement ok\nSET threads = 1\n${q}") shouldBe "compared: "
    last(s"statement ok\nCREATE SCHEMA s\n\nstatement ok\nUSE s\n${q}") shouldBe
      "skipped: after USE"
    last(s"statement ok\nCREATE MACRO a(x) AS x\n${q}") shouldBe "skipped: calls a macro"
    last(
      s"statement ok\nCREATE TABLE c(a VARCHAR COLLATE NOCASE)\n${q.replace("t1", "c")}"
    ) shouldBe "skipped: a table with a collation"
    // The list of tables is kept between queries, but not when DuckDB has another or none
    val both = s"${q}\nstatement ok\nCREATE TABLE t3 AS SELECT * FROM t1\n${q.replace("t1", "t3")}"
    duckdb(s"${two}${both}") shouldBe List("compared: ", "compared: ")
    last(
      s"${both}\nstatement ok\nCREATE OR REPLACE TABLE t3 AS SELECT 9 AS a\n" +
        "\nquery I\nSELECT a FROM t3\n----\n9\n"
    ) shouldBe "compared: "
    last(
      s"${q}\nstatement ok\nDROP TABLE t1\n\n" +
        s"statement ok\nCREATE VIEW t1 AS SELECT 1 AS a\n${q}"
    ) shouldBe "skipped: reads a view"
    val aborted = "statement error\nSELECT cast(a || 'x' AS INTEGER) FROM t1\n----\n\n"
    last(s"statement ok\nBEGIN\n${q}\n${aborted}${q}") shouldBe
      "skipped: DuckDB doesn't list its tables"
    // Nor when a query creates one
    val csv     = "statement ok\nCOPY (SELECT 'x' AS a) TO '{TEST_DIR}/r.csv' (HEADER false)\n"
    val rejects =
      "\nquery I\nSELECT a FROM read_csv('{TEST_DIR}/r.csv', columns={'a': 'INTEGER'}, " +
        "header=false, store_rejects=true, rejects_table='kept_errors')\n----\n"
    last(s"${csv}${q}${rejects}\nquery I\nSELECT column_name FROM kept_errors\n----\na\n") shouldBe
      "skipped: a table with types that Parquet lacks"
    // A pivot's type has a name that no query can have, so this macro lists `a` when there is one
    val types =
      "statement ok\nCREATE MACRO duckdb_types() AS TABLE SELECT 'a' AS type_name, count(*) = 0 " +
        "AS internal FROM system.main.duckdb_types() WHERE type_name LIKE '__pivot_enum%'\n"
    val pivot  = "\nquery II\nPIVOT t1 ON b USING count(*)\n----\n"
    val insert = "\nstatement ok\nINSERT INTO t1 VALUES (4, 'y')\n"
    last(s"${types}${q}${insert}${q}") shouldBe "compared: "
    last(s"${types}${q}${pivot}${insert}${q}") shouldBe "skipped: names a type of the file"
    last(s"mode skip\n${q}") shouldBe "skipped: mode skip"
    last(s"mode skip\n${q}\nmode unskip\n${q}") shouldBe "compared: "
    last(s"statement ok con1\nBEGIN\n${q}") shouldBe "skipped: unknown directive: connection"
    last(s"concurrentloop i 0 2\n${q}\nendloop\n") shouldBe
      "skipped: unknown directive: concurrentloop"
    last(s"restart\n${q}") shouldBe "skipped: unknown directive: restart"
    last(s"require httpfs\n${q}") shouldBe "skipped: require httpfs"
    last(s"require vector_size 2048\n${q}") shouldBe "compared: "
    // A query that writes is run, and what it wrote is read
    duckdb(
      s"${two}query I\nINSERT INTO t1 VALUES (9, 'z')\n----\n1\n\nquery I\nSELECT count(*) FROM t1\n----\n4\n"
    ) shouldBe List("skipped: not a query: INSERT", "compared: ")
    last("query I\nSELECT random()\n----\n1\n") shouldBe
      "skipped: calls random, which isn't repeatable"
    // Files of others must not write elsewhere
    last("query I\nCOPY t1 TO '/tmp/wvlet_slt_must_not_exist.csv'\n----\n3\n") shouldBe
      "skipped: not a query: COPY"
    java.nio.file.Files.exists(java.nio.file.Path.of("/tmp/wvlet_slt_must_not_exist.csv")) shouldBe
      false
  }

  test("apply a file's time limit to the file's statements only", Integration) {
    // The runner asks for the types, and gets this macro: far slower than the limit
    val slow =
      """statement ok
        |CREATE MACRO duckdb_types() AS TABLE
        |SELECT 'x' AS type_name, sum(hash(i)) < 0 AS internal FROM range(50000000) t(i)
        |
        |""".stripMargin
    val missing                = "statement error\nSELECT * FROM missing\n----\nCatalog Error\n\n"
    def statement(sql: String) = s"statement ok\n${sql}\n\n"
    def is(value: Int)         =
      statement(
        "CREATE OR REPLACE TABLE s AS SELECT current_setting('max_execution_time')::INT AS v"
      ) + s"query I\nSELECT v FROM s\n----\n${value}\n\n"
    val limit = statement("SET max_execution_time=50")
    duckdb(slow + limit + missing) shouldBe List("both fail: ")
    duckdb(slow + statement("SET GLOBAL max_execution_time=50") + missing) shouldBe
      List("both fail: ")
    // The file's own statements are still under it
    duckdb(
      limit + "statement error\nSELECT sum(hash(i)) FROM range(20000000000) t(i)\n----\nlimit"
    ) shouldBe List("both fail: ")
    // The file sees the values it set. They are long: these statements must not reach them
    val long = statement("SET max_execution_time=7000")
    duckdb(
      is(0) + long + missing + is(7000) + statement("RESET max_execution_time") + is(0) +
        statement("SET GLOBAL max_execution_time=5000") + missing + is(5000) +
        statement("SET max_execution_time=9000") + missing + is(9000) +
        statement("RESET max_execution_time") + missing + is(5000) +
        statement("SET GLOBAL max_execution_time=0") + is(0)
    ).distinct shouldBe List("compared: ", "both fail: ")
    // Nothing can be set in a transaction that failed
    duckdb(
      long + statement("BEGIN") + "statement error\nSELECT error('x')\n----\nx\n\n" +
        statement("ROLLBACK") + missing + is(7000)
    ).takeRight(2) shouldBe List("both fail: ", "compared: ")
  }

  test("not be fooled by strings, parentheses, or columns that can't be compared", Integration) {
    DuckDBDialect.ordered("SELECT a FROM t WHERE b <> '--' ORDER BY a") shouldBe true
    DuckDBDialect.ordered("SELECT a FROM t -- ORDER BY a") shouldBe false
    DuckDBDialect.ordered("SELECT a FROM t WHERE b = 'ORDER BY'") shouldBe false
    DuckDBDialect.ordered("(SELECT a FROM t ORDER BY a DESC LIMIT 3);") shouldBe true
    DuckDBDialect.ordered("SELECT * FROM (SELECT a FROM t ORDER BY a)") shouldBe false
    DuckDBDialect.ordered("SELECT ')' FROM t ORDER BY a") shouldBe true
    DuckDBDialect.ordered("SELECT a FROM t ORDER BY\"a\"") shouldBe true
    DuckDBDialect.ordered("SELECT f(x)ORDER BY 1") shouldBe true
    DuckDBDialect.ordered("SELECT a FROM t WHERE a LIKE'\\' ORDER BY 'x'") shouldBe true
    DuckDBDialect.isRead("SELECT'a';;") shouldBe true
    DuckDBDialect.settings(
      "/* c */ SET default_null_order = 'nulls_last_on_asc_first_on_desc'"
    ) shouldBe List("default_null_order" -> false)
    DuckDBDialect.settings("SET TimeZone = 'UTC+8'") shouldBe List("timezone" -> false)
    DuckDBDialect.settings("SET TimeZone = 'UTC'") shouldBe List("timezone" -> true)
    // The engine rejects expressions past DuckDB's default depth only
    DuckDBDialect.settings("SET max_expression_depth=100") shouldBe
      List("max_expression_depth" -> false)
    DuckDBDialect.settings("SET max_expression_depth TO 1000;") shouldBe
      List("max_expression_depth" -> true)
    // The file differs, and the engine's type too
    val three = "query I\nSELECT 1\n----\n7\n"
    duckdb(three).map(_.takeWhile(_ != ':')) shouldBe List("only the file differs")
    duckdb(three, _.replace("1", "'1'")).map(_.takeWhile(_ != ':')) shouldBe
      List("same values, other class")
    duckdb(s"restart\nquery I\nSELECT 1\n----\n1\n").size shouldBe 1
    duckdb("foreach op = !=\n\nquery I\nSELECT 1 {op} 1\n----\n1\n\nendloop\n").size shouldBe 2
    duckdb(
      "loop i 0 3\n\nmode skip\n\nendloop\n\nmode unskip\n\nquery I\nSELECT 1\n----\n1\n"
    ) shouldBe List("compared: ")
    // SQLite's files have no modes
    labels(s"control mode skip\n\nquery I\nSELECT 1\n----\n1\n") shouldBe
      List("skipped: unknown control mode skip")
    DuckDBDialect.isRead("SELECT 'a; delete from t'") shouldBe true
    DuckDBDialect.isRead("SELECT 1; DELETE FROM t") shouldBe false
    DuckDBDialect.settings("SET threads = 1; SET default_null_order = 'nulls_first'") shouldBe
      List("default_null_order" -> false)
    // A column of dates in a list, whose values JDBC gives no text for, beside one compared
    val q    = s"${two}query IT\nSELECT count(*), list(DATE '2020-01-01') FROM t1\n----\n3\t"
    val rows = "[2020-01-01, 2020-01-01, 2020-01-01]\n"
    def label(fault: String => String) = duckdb(q + rows, fault).map(_.takeWhile(_ != ':'))
    label(identity) shouldBe List("compared")
    label(_.replace("2020-01-01", "2020-01-02")) shouldBe List("skipped")
    label(_.replace("count(*)", "count(*) + 1")) shouldBe List("rows differ")
    label(_.replace("count(*)", "cast(count(*) as varchar)")) shouldBe
      List("same values, other class")
    label(_.replace("list(DATE '2020-01-01')", "max(42)")) shouldBe List("rows differ")
    // A typed list's element class is compared, a fixed-size ARRAY's as a list's
    def element(sql: String, fault: String => String) = duckdb(
      s"query I\n${sql}\n----\n[1]\n",
      fault
    ).map(_.takeWhile(_ != ':'))
    element("SELECT [1::DECIMAL(2,0)]", identity) shouldBe List("compared")
    def differ(duckdb: String, engine: String) =
      DifferentialRunner
        .typesDiffer(
          wvlet.lang.engine.generated.Rows(Seq(Some(duckdb)), Nil),
          wvlet.lang.engine.generated.Rows(Seq(Some(engine)), Nil)
        )
        .isDefined
    differ("decimal[]", "integer[]") shouldBe true
    differ("hugeint[][]", "decimal[][]") shouldBe false
    element("SELECT [1]::INTEGER[1]", _.replace("::INTEGER[1]", "")) shouldBe List("compared")
    duckdb(s"${two}query T\nSELECT b AS current_price FROM t1 WHERE a = 1\n----\nx\n") shouldBe
      List("compared: ")
    // Beyond the rows that the message shows
    def long(n: Int) = duckdb(
      s"query I\nSELECT a FROM (VALUES (1), (2), (3), (4), (5)) t(a) ORDER BY a\n----\n1\n2\n3\n4\n5\n",
      _.replace("(5)", s"(${n})")
    )
    long(5) shouldBe List("compared: ")
    long(6) == long(7) shouldBe false
    duckdb(s"${two}query T\nSELECT b AS uuid FROM t1 WHERE a = 1\n----\nx\n") shouldBe
      List("compared: ")
    duckdb(s"mode skip\n\nrequire httpfs\n\nmode unskip\n\nquery I\nSELECT 1\n----\n1\n") shouldBe
      List("compared: ")
    duckdb(s"${two}halt\n\nstatement error\nSELECT x FROM t1\n----\n") shouldBe
      List("skipped: after halt")
    duckdb("foreach op < >=\n\nquery I\nSELECT 1 {op} 2\n----\n1\n\nendloop\n").size shouldBe 2
    duckdb("loop i 0 3\n\nskipif i>=1&&i<=1\nquery I\nSELECT 1\n----\n1\n\nendloop\n").count(
      _ == "compared: "
    ) shouldBe 0
  }

  test("see every entry of the list that a run doesn't", Integration) {
    val a = SltKnown.Entry("c", "f.test", 1, "rows differ", "k1", 4)
    val b = SltKnown.Entry("c", "f.test", 2, "rows differ", "k2", 1)
    SltKnown.unlike(List(a, b), Map(a.place -> 4, b.place -> 1)) shouldBe Nil
    // The cause's total is the same
    SltKnown.unlike(List(a, b), Map(a.place -> 5)).size shouldBe 2
    SltKnown.unlike(List(a, a), Map(a.place -> 4)).size shouldBe 1
    SltKnown.unlike(Nil, Map(a.place -> 1)).size shouldBe 1
  }

  test("find in a run what the test fails on", Integration) {
    val differs = SltResult("a/f.test", 1, "select 1", SltOutcome.Differs("x"))
    val gone    = SltKnown.Entry("c", "a/f.test", 2, "rows differ", "k", 1)
    val more    = SltKnown.Entry("c", "a/f.test", 1, "rows differ", SltKnown.key(differs), 1)
    def verdict(
        results: Seq[SltResult],
        floors: Map[String, Int] = Map.empty,
        known: List[SltKnown.Entry] = Nil,
        unfinished: Seq[String] = Nil,
        ceilings: Map[String, Int] = Map.empty,
        full: Boolean = false,
        maxRejected: Option[Int] = None
    ) =
      val report = SltReport()
      results.foreach(report.add)
      report.unfinished ++= unfinished
      SltVerdict(report, floors, Some(ceilings), known, full, maxRejected)
        .findings
        .map(f => f.kind -> f.count)
    verdict(Nil) shouldBe Nil
    verdict(Seq(differs, differs)) shouldBe List("new: rows differ" -> 2)
    verdict(Seq(differs.copy(outcome = SltOutcome.TimedOut))) shouldBe List("new: timed out" -> 1)
    // DuckDB didn't answer
    Seq("not known: x", "expected [1], but got [2]; DuckDB: TimedOut").foreach { m =>
      verdict(Seq(differs.copy(outcome = SltOutcome.Differs(m)))) shouldBe
        List("unknown: rows differ" -> 1)
    }
    // Seen twice, listed once. The report asks the list on disk, so it also calls them new
    verdict(Seq(differs, differs), known = List(more)) shouldBe
      List("new: rows differ" -> 2, "more: rows differ" -> 1)
    verdict(Nil, known = List(gone)) shouldBe List("gone: rows differ" -> 1)
    // A query that is rejected now is fewer compared, not a wrong result
    val rejected = differs.copy(outcome = SltOutcome.Rejected("no such function"))
    verdict(Seq(rejected, differs.copy(outcome = SltOutcome.Compared)), Map("a" -> 2)) shouldBe
      List("below the floor" -> 1)
    verdict(Seq(rejected), Map("a" -> 1)) shouldBe
      List("below the floor" -> 1, "nothing compared" -> 1)
    val ruled = SltOutcome.OnlyFileDiffers("x", Some("integer division"))
    verdict(Seq(differs.copy(file = "a/f.slt", outcome = ruled))) shouldBe
      List("above the ceiling" -> 1)
    // Only the whole corpus has all accepted differences and folders
    verdict(Nil, ceilings = Map("INT overflow" -> 2)) shouldBe Nil
    verdict(Nil, ceilings = Map("INT overflow" -> 2), full = true) shouldBe
      List("below the ceiling" -> 1)
    val compared = differs.copy(outcome = SltOutcome.Compared)
    verdict(Seq(compared)) shouldBe Nil
    verdict(Seq(compared), full = true) shouldBe List("without a floor" -> 1)
    verdict(Seq(compared), Map("a" -> 1), full = true) shouldBe Nil
    // A folder whose queries are all rejected has nothing to lose
    verdict(Seq(rejected), full = true) shouldBe Nil
    val crashed = differs.copy(outcome = SltOutcome.Crashed("column not found"))
    verdict(Seq(rejected, crashed), maxRejected = Some(2)) shouldBe Nil
    verdict(Seq(rejected, crashed), maxRejected = Some(1)) shouldBe List("more rejected" -> 1)
    verdict(Nil, unfinished = Seq("share 1")) shouldBe List("unfinished" -> 1)
    // One line per finding, also for a reader that splits at every kind of line end, and no half of a
    // character at the end
    val report = SltReport()
    val odd    = "a\tb\n\u2028\u0085\u001cc" + "\ud83d\ude00" * 2000
    report.add(differs.copy(outcome = SltOutcome.Differs(odd)))
    val file = java.nio.file.Files.createTempFile("verdict", ".tsv")
    try
      SltVerdict(report, Map.empty, None, Nil).write(file)
      val text = java.nio.file.Files.readString(file)
      text.split("[\n\u2028\u0085\u001c]").toList.size shouldBe 2
      text.split("\t").size shouldBe 3
      text shouldContain "a b c"
    finally
      java.nio.file.Files.delete(file)
  }

  test("know a difference of DuckDB's files only as it was seen", Integration) {
    val r    = SltResult("f.test", 3, "select 1", SltOutcome.Differs("x"))
    val path = java.nio.file.Files.createTempFile("known", ".tsv")
    try
      java
        .nio
        .file
        .Files
        .writeString(path, s"# cause\na cause\tf.test\t3\trows differ\t${SltKnown.key(r)}\t2\n")
      SltKnown.read(path) shouldBe
        List(SltKnown.Entry("a cause", "f.test", 3, "rows differ", SltKnown.key(r), 2))
    finally
      java.nio.file.Files.delete(path)
    SltKnown.key(r.copy(sql = "select 2")) == SltKnown.key(r) shouldBe false
    SltKnown.key(r.copy(outcome = SltOutcome.Differs("y"))) == SltKnown.key(r) shouldBe false
    SltKnown.causeOf(r) shouldBe None
  }

  test("tell an error the same way however long its paths are") {
    def told(folder: String) = SltRunner.normalized(
      DifferentialRunner.messageOf(
        Exception(
          s"Failed to read file \"/${folder}/a.parquet\": schema mismatch in glob: a column"
        )
      )
    )
    told("tmp") shouldContain "schema mismatch in glob: a column"
    told("x" * 190) shouldBe told("tmp")
  }

end SltRunnerTest
