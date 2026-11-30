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

  test("read records, conditions, and hashes") {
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

  test("run loops, also nested ones") {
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

  test("compare rows, hashes, orders, and type classes") {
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

  test("skip what isn't what the file says, and say why") {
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

  test("tell the engine's wrong rows from the file's") {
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
    // Nor is an untyped column excused before its rows are compared
    query(half, "0", _.replace("a / 2", "cast(0 as float8)")) shouldBe "rows differ"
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

  test("name the rule of the file's database that explains a difference") {
    def query(sql: String, rows: String) =
      run(s"${table}query I rowsort\n${sql}\n----\n${rows}\n")
        .map {
          case SltOutcome.OnlyFileDiffers(_, rule) =>
            rule.getOrElse("none")
          case o =>
            o.label
        }
        .mkString
    query("SELECT a / 2 FROM t1", "0\n1\n1") shouldBe "integers divide as integers"
    // The values are the same, but not the type
    query("SELECT a / 1 FROM t1 WHERE a = 1", "1") shouldBe "integers divide as integers"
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

  test("notice every wrong value in the sample") {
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

  test("accept a pinned difference only as it was seen") {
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
    val zero = "random/expr/slt_good_89.slt:41011"
    val z    = "expected [NULL], but got [29]"
    accepted(zero, SltOutcome.Differs(s"${z}; DuckDB agrees with the file")) shouldBe true
    accepted(zero, SltOutcome.Differs(s"${z}; DuckDB has other rows: x")) shouldBe false
    accepted(zero, SltOutcome.OnlyFileDiffers(z)) shouldBe false
  }

  test("hand reports between JVMs without loss") {
    val report = SltReport()
    val o      = SltOutcome.Rejected("a\tb\\n\n")
    report.add(SltResult("random/expr/f.slt", 3, "select 1\n  + '\\t'", o))
    report.add(SltResult("f.slt", 4, "select 2", SltOutcome.Differs("x")))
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

  test("keep the results of other shares when one fails") {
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

end SltRunnerTest
