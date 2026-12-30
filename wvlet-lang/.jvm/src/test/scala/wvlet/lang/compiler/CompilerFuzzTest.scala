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
package wvlet.lang.compiler

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompiledText.Reached
import wvlet.uni.test.UniTest
import wvlet.uni.test.check.Gen
import wvlet.uni.test.check.Shrink

import scala.collection.mutable

/**
  * Any text must compile to SQL or end in an error for its author, in every phase, for each
  * dialect, and soon. See design/testing.md
  */
class CompilerFuzzTest extends UniTest:

  override protected def fuzzConfig = super
    .fuzzConfig
    .withSeed(1)
    .withSlowInputMillis(2000)
    .withCorpusDir("wvlet-lang/src/test/resources/fuzz")

  private class Counts:
    val texts  = mutable.Set.empty[String]
    var inputs = 0
    var parsed = 0
    var typed  = 0
    var sql    = 0

    override def toString =
      s"${inputs} inputs, ${texts
          .size} different, ${parsed} parsed, ${typed} typed, ${sql} with SQL"

  private def compile(text: String, isSql: Boolean, dbType: DBType, counts: Counts): Unit =
    counts.inputs += 1
    counts.texts += text
    if CompiledText.parses(text, isSql) then
      counts.parsed += 1
      var reached = Set.empty[Reached]
      try
        CompiledText.compile(text, isSql, dbType, r => reached += r)
      catch
        case e: WvletLangException if !CompiledText.isCrash(e) =>
          // Another error is a new place to explore from
          fuzzFeature(s"${e.statusCode}:${e.getMessage.replaceAll("[^A-Za-z ]", "").take(40)}")
      if reached.contains(Reached.Typer) then
        counts.typed += 1
      if reached.contains(Reached.Sql) then
        counts.sql += 1

  /** Shorter texts, without a line or a token */
  private def shrink(isSql: Boolean): Shrink[(DBType, String)] = Shrink { (db, text) =>
    val lines   = text.linesIterator.toIndexedSeq
    val tokens  = TextMutator.tokensOf(text, isSql)
    val shorter =
      lines.indices.to(LazyList).map(i => lines.patch(i, Nil, 1).mkString("\n")) ++
        tokens.to(LazyList).map(t => text.substring(0, t.start) + text.substring(t.end))
    shorter.map(db -> _)
  }

  private def compilesChanged(target: String, isSql: Boolean, atLeast: Int): Unit =
    val extension =
      if isSql then
        ".sql"
      else
        ".wv"
    val mutator = TextMutator(TextMutator.specs(extension, List("spec")), isSql)
    val counts  = Counts()
    // Most changes break the syntax, so some are thrown away
    val texts = Gen { p =>
      val random = TextMutator.randomOf(p)
      val tried  = LazyList.fill(5)(mutator.next(random))
      val db     = CompiledText.dialects(random.nextInt(CompiledText.dialects.size))
      db -> tried.find(CompiledText.parses(_, isSql)).getOrElse(tried.last)
    }
    fuzzGen(target, texts).withShrink(shrink(isSql)) { (db, text) =>
      compile(text, isSql, db, counts)
    }
    info(s"${target}: ${counts}")
    // Fewer would mean that the changes only test the parser
    counts.sql >= atLeast shouldBe true

  test("should compile .wv specs with changed tokens and expressions") {
    compilesChanged("wv-compile-changed", isSql = false, atLeast = 250)
  }

  test("should compile SQL specs with changed tokens and expressions") {
    compilesChanged("sql-compile-changed", isSql = true, atLeast = 500)
  }

  private def compileForAll(text: String, isSql: Boolean): Unit = CompiledText
    .dialects
    .foreach(compile(text, isSql, _, Counts()))

  // Replay the saved texts, which don't depend on the generator above
  test("should compile any .wv text") {
    fuzzString("wv-compile").withSeeds("from t select id, a + 1 as b where b > 1 order by id") {
      compileForAll(_, isSql = false)
    }
  }

  test("should compile any SQL text") {
    fuzzString("sql-compile").withSeeds("select id, sum(a) as s from t where x > 1 group by id") {
      compileForAll(_, isSql = true)
    }
  }

  /** Compiles on a stack as small as that of a server's thread. The result is an error, or null */
  private def errorOf(text: String, isSql: Boolean, dbType: DBType): Throwable =
    var error: Throwable = null
    val thread           = Thread(
      null,
      () =>
        try
          CompiledText.compile(text, isSql, dbType, _ => ())
        catch
          case e: Throwable =>
            error = e,
      "deep-text",
      1024 * 1024
    )
    thread.setDaemon(true)
    thread.start()
    thread.join(20000)
    if thread.isAlive then
      fail(s"No result within 20 seconds for ${text.take(100)}...")
    error

  // Hive has a rewrite of WITH that the others don't
  private def endsWell(text: String, isSql: Boolean): Unit = List(DBType.DuckDB, DBType.Hive)
    .foreach { db =>
      val e = errorOf(text, isSql, db)
      if e != null && CompiledText.isCrash(e, isDeepText = true) then
        fail(s"${text.take(100)}... for ${db}: ${e}")
    }

  private def nested(open: String, inner: String, close: String): Int => String =
    n => s"${open * n}${inner}${close * n}"

  test("should end a deep or long .wv text in SQL or an error") {
    for
      n    <- List(200, 900)
      text <- List[Int => String](
        n => s"from t select ${nested("(", "1", ")")(n)}",
        n => s"from t select ${nested("[", "a", "]")(n)}",
        n => s"from t select ${nested("{a:", "a", "}")(n)}",
        n => s"from t select ${nested("abs(", "a", ")")(n)}",
        n => s"from t select ${"case when ok then " * n}1",
        n => s"from t select ${"- " * n}a",
        n => s"from t select a${".abs" * n}",
        n => s"from t select a${" + 1" * n}",
        n => s"from t where ok${" and ok" * n}",
        n => s"from t where ${"exists {from u where " * n}a=1${"}" * n}",
        nested("from {", "from t", "}"),
        n => s"from t${"\nwhere ok" * n}",
        n => s"from t${"\nadd a as b" * n}",
        n => s"from t${"\nselect a, b" * n}",
        n => s"from t${"\nconcat { from t }" * n}",
        n =>
          s"from t as t0${(1 to n / 3).map(i => s"\njoin u as u${i} on t0.id = u${i}.id").mkString}"
      )
    do
      endsWell(text(n), isSql = false)
  }

  test("should end a deep or long SQL text in SQL or an error") {
    for
      n    <- List(200, 900)
      text <- List[Int => String](
        n => s"select ${nested("(", "1", ")")(n)}",
        n => s"select ${nested("abs(", "a", ")")(n)} from t",
        n => s"select ${nested("case when ok then ", "1", " end")(n)} from t",
        n => s"select * from t where ${"not " * n}ok",
        nested("select * from (", "select 1", ") x"),
        nested("with a as (", "select 1 b", ") select * from a"),
        nested("select * from t where id in (", "select id from t", ")"),
        n => s"select 1${" union all select 1" * n}",
        n => s"select * from t${", t" * (n / 3)}"
      )
    do
      endsWell(text(n), isSql = true)
  }

  /** `step` with `query` in place of `@`, 24 times. Work that doubles per level never ends */
  private def nestedQuery(query: String, step: String): String = (1 to 24).foldLeft(query) {
    (inner, _) =>
      step.replace("@", inner)
  }

  test("should compile queries nested in any place") {
    val flows = List(
      "from { @ } select x.abs as x",
      "from { @ } concat { from t select a.abs as x }",
      "with q as { @ } from q select x.abs as x",
      "from [[(@)]] as v(x)",
      "from t join { @ } as u on t.a = u.x select u.x.abs as x",
      "from t join t as u on t.a = (@) select 1 as x",
      "from t where exists { @ }",
      "from t where a in (@)",
      "from t where a = (@) select a",
      "from t select (@).to_string.length as x",
      "from t select abs((@)) as x",
      "from t select [(@)] as x",
      "from t select {a: (@)} as x",
      "from t select if (@) > 1 then 1 else 2 as x",
      "from t select case when (@) > 1 then 1 else 2 as x",
      "from t select list_transform([1], z -> (@)) as x",
      "from t select sum(a) over (partition by (@)) as x",
      "from t group by a agg (@) as x",
      "from t group by a agg _.count as c, (@) as x",
      "from t group by a agg b.max as x where x = (@)",
      "from t group by a select a, (@) as x",
      "from t order by (@)",
      "from t add (@) as x",
      "from t dedup | add (@) as x",
      "from t pivot on a agg (@) as x"
    )
    val queries = List(
      "select x from (@) q",
      "with q as (@) select abs(x) as x from q",
      "select (@) as x from t",
      "select a as x from t where a in (@)",
      "select a as x from t where exists (@)",
      "select sum((@)) as x from t group by a",
      "select sum(a) over (order by (@)) as x from t",
      "select t.a as x from t join (@) u on t.a = u.x",
      "select x from (values ((@))) v(x)"
    )
    def compiles(text: String, isSql: Boolean): Unit =
      endsWell(text, isSql)
      val e = errorOf(text, isSql, DBType.DuckDB)
      if e != null then
        fail(s"${text.take(100)}...: ${e}")
    // A method call at the innermost level makes the typer resolve calls at each level
    flows.foreach(s => compiles(nestedQuery("from t select b.length.max as x", s), isSql = false))
    queries.foreach(s => compiles(nestedQuery("select max(abs(a)) as x from t", s), isSql = true))
  }

  test("should reject keys of a group by whose queries repeat too many times") {
    List("from t group by (@)", "from t group by (@) as g agg a.sum as x").foreach { step =>
      errorOf(
        nestedQuery("from t select b.length.max as x", step),
        isSql = false,
        DBType.DuckDB
      ) match
        case e: WvletLangException =>
          e.statusCode shouldBe StatusCode.INLINE_EXPANSION_LIMIT_EXCEEDED
          e.getMessage shouldContain "The key of a group by"
        case other =>
          fail(s"Expected an error for ${step}, but got ${other}")
    }
  }

  /** 40 definitions c1 ... c40, each made from the name of the one before it */
  private def chain(first: String)(define: (Int, String) => String): String = (1 to 40)
    .map { i =>
      define(
        i,
        if i == 1 then
          first
        else
          s"c${i - 1}"
      )
    }
    .mkString("", "\n", "\n")

  test("should reject definitions that repeat each other too many times") {
    val functions =
      "def c1(x: int): int = x\n" +
        (2 to 40).map(i => s"def c${i}(x: int): int = c${i - 1}(x) + c${i - 1}(x)\n").mkString
    val models = chain("t")((i, p) => s"model c${i} = { from ${p} | concat { from ${p} } }")
    val vals   = chain("1")((i, p) => s"val c${i} = [${p}, ${p}]")
    List(
      s"${functions}from t select c40(a)",
      s"${functions}from t select ${"c14(a), " * 100}1",
      s"${functions}def g(x: int): int = ${"c14(x) + " * 100}1\nfrom t select g(a)",
      s"def f(x: int): int = x + x\nfrom t select ${nested("f(", "a", ")")(40)}",
      s"type int = {\n  def twice: int = this + this\n}\nfrom t select a${".twice" * 40}",
      s"${models}from c40",
      s"${models}from t${" | concat { from c14 }" * 100}",
      // Each model is used once by the next one and once by the one after it
      s"model c0 = { from t }\n${chain("c0")((i, p) =>
          s"model c${i} = { from ${p} | concat { from c${math.max(0, i - 2)} } }"
        )}from c40",
      s"${vals}select c40 as z",
      s"val c0(a, b) = [[1, 2]]\n${chain("c0")((i, p) =>
          s"val c${i}(a, b) = [[(from ${p} select a), (from ${p} select b)]]"
        )}from c40",
      s"${vals}select ${"c16 as z, " * 100}1",
      s"def c1 = where a = 1\n${(2 to 40)
          .map(i => s"def c${i} = where a = 1 | c${i - 1} | c${i - 1}\n")
          .mkString}from t | c40"
    ).foreach { text =>
      errorOf(text, isSql = false, DBType.DuckDB) match
        case w: WvletLangException =>
          w.statusCode.name shouldContain "EXPANSION_LIMIT_EXCEEDED"
          w.getMessage shouldContain "too large"
        case e =>
          fail(s"${text.take(100)}... should be too large, not ${e}")
    }
  }

  test("should compile definitions that repeat each other a few times") {
    val functions =
      "def c1(x: int): int = x\n" +
        (2 to 40).map(i => s"def c${i}(x: int): int = c${i - 1}(x) + c${i - 1}(x)\n").mkString
    errorOf(s"${functions}from t select c10(a)", isSql = false, DBType.DuckDB) shouldBe null
  }

  test("should compile a long definition or argument that is used once") {
    val rows  = (1 to 30000).map(i => s"[${i}, 'a', 'b']").mkString(", ")
    val model = s"model m = { from [${rows}] as v(id, a, b) }\nmodel n = { from m }\nfrom n"
    val ids   = (1 to 100000).mkString(", ")
    val call  = s"def f(xs: array[int]) = xs\nselect f([${ids}]) as ids"
    List(model, call).foreach(errorOf(_, isSql = false, DBType.DuckDB) shouldBe null)
  }

end CompilerFuzzTest
