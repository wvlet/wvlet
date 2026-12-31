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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.Gzip
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.text.csv.CSV
import wvlet.uni.text.csv.TSV

import scala.util.Random

/** CSV files read in parts, against uni's parser and types by regular expressions */
class CsvSourceTest extends UniTest:

  private type Table = (List[(String, PType)], List[List[Any]])

  private def typeOf(s: String): PType =
    if s.isEmpty then
      PType.Null
    else if s.matches("-?\\d{1,18}") then
      PType.Int64
    else if s.matches("-?(\\d+\\.\\d*|\\.\\d+)([eE][-+]?\\d+)?") then
      PType.Float64
    else if s.equalsIgnoreCase("true") || s.equalsIgnoreCase("false") then
      PType.Bool
    else
      PType.Str

  private def valueOf(s: String, t: PType): Any =
    if s.isEmpty then
      null
    else
      t match
        case PType.Str =>
          s
        case PType.Float64 =>
          s.toDouble
        case _ =>
          typeOf(s) match
            case PType.Int64 =>
              s.toLong
            case PType.Float64 =>
              s.toDouble
            case _ =>
              s.equalsIgnoreCase("true")

  // The type that holds every value of a column
  private def common(types: Set[PType]): PType =
    val ts = types - PType.Null
    if ts.isEmpty || ts.contains(PType.Str) then
      PType.Str
    else if ts.size == 1 then
      ts.head
    else if ts == Set(PType.Int64, PType.Float64) then
      PType.Float64
    else
      PType.AnyT

  private def expected(text: String, tsv: Boolean): Table =
    val format =
      if tsv then
        TSV.quoted
      else
        CSV
    def isBlank(r: Seq[String]) = r.size == 1 && r.head.isEmpty
    val all     = format.withLenient().withRaggedRows().parse(text).toList.dropWhile(isBlank)
    val records =
      if all.headOption.exists(_.size == 1) then
        all
      else
        all.filterNot(isBlank)
    if records.isEmpty then
      (Nil, Nil)
    else
      val header = records.head
      val cells  = header.map { c =>
        val i = header.lastIndexOf(c)
        records.tail.map(_.lift(i).getOrElse(""))
      }
      val types   = cells.map(c => common(c.map(typeOf).toSet))
      val columns = cells.zip(types).map((c, t) => c.map(valueOf(_, t)))
      (header.zip(types).toList, records.tail.indices.map(i => columns.map(_(i)).toList).toList)

  private def rowsOf(batches: Iterator[Batch]): List[List[Any]] = batches
    .toList
    .flatMap(b =>
      (0 until b.size).map(i => (0 until b.numColumns).map(c => b.column(c).get(i)).toList)
    )

  // NaN-free values, compared by class too
  private def shown(t: Table): String =
    (
      t._1,
      t._2
        .map(
          _.map(v =>
            s"${v}:${
                if v == null then
                  ""
                else
                  v.getClass.getSimpleName
              }"
          )
        )
    ).toString

  private def table(s: CsvSource, spec: ScanSpec = ScanSpec()): Table =
    (s.schema.fields.map(f => f.name -> f.ptype).toList, rowsOf(s.scan(spec)))

  private def splitTable(s: CsvSource, spec: ScanSpec): Table = (
    s.schema.fields.map(f => f.name -> f.ptype).toList,
    s.scanSplits(spec) match
      case Some(p) =>
        p.rows.size shouldBe p.parts.size
        rowsOf(p.parts.iterator.flatMap(_()))
      case None =>
        rowsOf(s.scan(spec))
  )

  private def withFile[A](bytes: Array[Byte], name: String = "x.csv")(body: String => A): A =
    val dir = FileSystem.createTempDirectory("csv-source")
    try
      val p = dir.resolve(name)
      FileSystem.writeBytes(p, bytes)
      body(p.path)
    finally
      FileSystem.deleteRecursively(dir)

  private val pieces = IndexedSeq(
    "\"",
    "\"",
    "\"\"",
    ",",
    ",",
    "\t",
    "\n",
    "\n",
    "\r\n",
    "\r",
    "1",
    "23",
    "-4",
    "1.5",
    ".5e3",
    "true",
    "FALSE",
    "x",
    "é",
    "日本",
    "😀",
    " ",
    "\"a\nb\"",
    "\"q\"\"r\"",
    ",\"x,1\"\n"
  )

  private def randomText(r: Random): String =
    val tidy = r.nextBoolean()
    if tidy then
      val columns = 1 + r.nextInt(4)
      val kinds   = IndexedSeq.fill(columns)(r.nextInt(6))
      val rows    = (0 until r.nextInt(60)).map { _ =>
        kinds
          .map {
            case 0 =>
              r.nextInt(100000).toString
            case 1 =>
              s"${r.nextInt(1000)}.${r.nextInt(1000)}"
            case 2 =>
              s"\"line ${r.nextInt(9)}\n${r.nextInt(9)},x\"\"y\""
            case 3 =>
              r.nextBoolean().toString
            case 4 =>
              ""
            case _ =>
              s"é${r.nextInt(50)}"
          }
          .mkString(",")
      }
      ((0 until columns).map(i => s"c${i}").mkString(",") +: rows).mkString("\n")
    else
      Seq.fill(r.nextInt(80))(pieces(r.nextInt(pieces.size))).mkString

  test("give the text of a column's values next to the values") {
    val rows  = (0 until 200).map(i => s"${i},00${i},${i}.50,\"TRUE\",\n")
    val bytes = ("k,zip,amt,b,e\n" + rows.mkString).getBytes("UTF-8")
    val texts = Seq("zip", "amt", "b", "e", "zip").zipWithIndex.map((c, i) => CsvText(c, s"t${i}"))
    withFile(bytes) { path =>
      for partBytes <- Seq(64, 1000000) do
        val s     = CsvSource("x", path, partBytes = partBytes)
        val added = s.withTexts(texts).get
        added.schema.names shouldBe s.schema.names ++ texts.map(_.name)
        added.schema.fields.drop(5).map(_.ptype).toSet shouldBe Set(PType.Str)
        // The values stay as they are
        rowsOf(added.scan(ScanSpec(Some(s.schema.names)))) shouldBe rowsOf(s.scan(ScanSpec()))
        val want = (0 until 200).map(i =>
          List(s"${i}.50", i.toLong, s"00${i}", "TRUE", null, s"00${i}")
        )
        val spec = ScanSpec(Some(IndexedSeq("t1", "zip", "t0", "t2", "t3", "t4")))
        rowsOf(added.scan(spec)) shouldBe want.toList
        splitTable(added, spec)._2 shouldBe want.toList
    }
  }

  test("read the rows of uni's parser from files cut into parts of any size") {
    (0 until 40).foreach { seed =>
      val r = Random(seed)
      (0 until 6).foreach { _ =>
        val text = randomText(r)
        val tsv  = r.nextInt(4) == 0
        val want = shown(expected(text, tsv))
        val clue = s"seed ${seed}: ${text}"
        withFile(
          text.getBytes("UTF-8"),
          if tsv then
            "x.tsv"
          else
            "x.csv"
        ) { path =>
          (clue, shown(table(CsvSource("x", path)))) shouldBe (clue, want)
          // Every part opens the file, so that a long text has at most about 30 of them
          val least = 1 + text.length / 30
          Seq(least, least + 1 + r.nextInt(10), 40 + r.nextInt(100)).foreach { partBytes =>
            val s = CsvSource("x", path, parallel = r.nextBoolean(), partBytes = partBytes)
            (clue, shown(table(s))) shouldBe (clue, want)
            (clue, shown(splitTable(s, ScanSpec(plainStringBytes = true)))) shouldBe (clue, want)
          }
        }
      }
    }
  }

  test("read the requested columns of each part") {
    val text = "a,b,c\n" + (0 until 100).map(i => s"${i},n${i},${i}.5").mkString("\n")
    withFile(text.getBytes("UTF-8")) { path =>
      val s = CsvSource("x", path, partBytes = 64)
      s.estimatedRows shouldBe Some(100L)
      val spec = ScanSpec(columns = Some(Seq("c", "a")))
      splitTable(s, spec)._2 shouldBe (0 until 100).map(i => List(i + 0.5, i.toLong)).toList
      rowsOf(s.scan(ScanSpec(columns = Some(Nil)))).size shouldBe 100
      s.scanSplits(spec).exists(_.parts.size > 5) shouldBe true
      CsvSource("x", path, parallel = false, partBytes = 64).scanSplits(spec) shouldBe None
    }
  }

  test("read a gzipped file as a plain one") {
    val text = "a,b\n" + (0 until 3000).map(i => s"${i},\"n\n${i}\"\n").mkString
    withFile(Gzip.compress(text.getBytes("UTF-8")), "x.csv.gz") { path =>
      val s = CsvSource("x", path, partBytes = 1000)
      shown(splitTable(s, ScanSpec())) shouldBe shown(expected(text, false))
      shown(table(s)) shouldBe shown(expected(text, false))
    }
  }

  test("type a column by the last value of a large file") {
    val text = "a\n" + "1\n" * 1000 + "x\n"
    withFile(text.getBytes("UTF-8")) { path =>
      CsvSource("x", path, partBytes = 100).schema.types shouldBe Vector(PType.Str)
    }
  }

  test("read malformed UTF-8 as replacement characters") {
    val bytes = "a\n".getBytes ++ Array[Byte](0xe9.toByte, 'x', '\n') ++ "ok\n".getBytes
    withFile(bytes) { path =>
      def s = CsvSource("x", path, partBytes = 2)
      splitTable(s, ScanSpec(plainStringBytes = true))._2 shouldBe List(List("\ufffdx"), List("ok"))
      splitTable(s, ScanSpec())._2 shouldBe List(List("\ufffdx"), List("ok"))
    }
  }

  test("read doubles as String.toDouble does") {
    val r = Random(7)
    (0 until 20000).foreach { _ =>
      val digits = 1 + r.nextInt(18)
      val text   = Seq.fill(digits)(r.nextInt(10)).mkString
      val point  = r.nextInt(digits + 1)
      val sign   =
        if r.nextBoolean() then
          "-"
        else
          ""
      val exp =
        if r.nextInt(5) == 0 then
          s"e${r.nextInt(40) - 20}"
        else
          ""
      val s = s"${sign}${text.take(point)}.${text.drop(point)}${exp}"
      val b = s.getBytes("UTF-8")
      (s, CsvCell.doubleOf(b, 0, b.length)) shouldBe (s, s.toDouble)
    }
  }

  test("read little of the next part to finish a record") {
    val text  = ("a,b\n" + "12345,abcdefgh\n" * 40000).getBytes("UTF-8")
    var bytes = 0L
    val input = TextInput.ofBytes(text)
    val part  = 100000
    input.reading { r =>
      val counted =
        new TextInput.Reader:
          def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int =
            bytes += length
            r.read(position, buffer, offset, length)
          def changed: Exception = r.changed
      val records = CsvRecords(counted, text.length, ',', 0, part + 1)
      while records.next(part) do
        (
      )
      records.position >= part shouldBe true
    }
    bytes < part * 2 shouldBe true
  }

  test("say that a query reads a file in parts only for a large plain file") {
    withFile("a\n1\n2\n".getBytes("UTF-8")) { path =>
      CsvSource("x", path, partBytes = 2).isReadInParts shouldBe true
      CsvSource("x", path).isReadInParts shouldBe false
      JsonSource("x", path).isReadInParts shouldBe false
    }
  }

  test("describe whether a file is read in parallel") {
    withFile("a\n1\n".getBytes("UTF-8")) { path =>
      Seq(true, false).foreach { parallel =>
        val d = CsvSource("x", path, parallel = parallel).descriptor.get
        SourceDescriptor.open(d).asInstanceOf[CsvSource].parallel shouldBe parallel
      }
    }
  }

  test("fail when a large file changes between its two reads") {
    val text = "a,b\n" + "1,2\n" * 100
    withFile(text.getBytes("UTF-8")) { path =>
      val s = CsvSource("x", path, partBytes = 50)
      s.schema.names shouldBe Vector("a", "b")
      FileSystem.writeBytes(IOPath.parse(path), (text + "3,4\n").getBytes("UTF-8"))
      val e = intercept[WvletLangException](rowsOf(s.scan(ScanSpec())))
      e.getMessage shouldContain "isn't the version that the query planned with"
    }
  }

end CsvSourceTest
