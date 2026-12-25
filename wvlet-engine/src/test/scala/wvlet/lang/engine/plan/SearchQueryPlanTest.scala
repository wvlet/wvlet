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
package wvlet.lang.engine.plan

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.search.*
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.TpchGen
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/** `apply search(query, columns)` compiled and run on the engine (JVM, Scala.js, and Native) */
class SearchQueryPlanTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private val options = OptimizerOptions().withValidatePlans(true)
  private val toggles = Seq(Optimization.ParallelSearch, Optimization.SearchTopK)

  private def compile(query: String): (Relation, Context) =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    r.reportAllErrors
    def find(e: ExecutionPlan): Option[Relation] =
      e match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.flatMap(find).headOption
        case _ =>
          None
    val q = find(unit.executionPlan).getOrElse(fail(s"No query: ${unit.executionPlan}"))
    (GenSQL.expand(q, r.context), r.context)

  private def run(query: String, options: OptimizerOptions): (Seq[String], Seq[Seq[Any]]) =
    val (q, ctx)  = compile(query)
    given Context = ctx
    val res       = WvletEngine(optimizer = options).execute(q)
    val rows      =
      res.batches.flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).toSeq)).toSeq
    (res.schema.names, rows)

  /** The rows, checked to equal those with the toggles of search off */
  private def rows(query: String): Seq[Seq[Any]] =
    val (_, on) = run(query, options)
    for off <- Seq(toggles.take(1), toggles.drop(1), toggles) do
      run(query, off.foldLeft(options)(_.withDisabled(_)))._2 shouldBe on
    on

  private def failure(query: String): WvletLangException = intercept[WvletLangException] {
    run(query, options)
  }

  private val articles =
    """from [
      |  [1, 'Columnar engines', 'A columnar engine reads only the columns of a query'],
      |  [2, 'Row stores', 'An engine for many small writes'],
      |  [3, null, null],
      |  [4, '東京タワー', '東京都港区にある'],
      |  [5, null, 'engine columnar engine']
      |] as articles(id, title, body)
      |""".stripMargin

  test("should return the matching rows with a score") {
    val (names, found) = run(s"${articles}apply search('columnar engine', title, body)", options)
    names shouldBe Seq("id", "title", "body", "score")
    found.map(_.head) shouldBe Seq(1, 5)
    found.forall(_.last.asInstanceOf[Double] > 0) shouldBe true
  }

  test("should find phrases, prefixes, columns, and Japanese words") {
    def ids(q: String) = rows(s"${articles}apply search('${q}', title, body)\nselect id").map(
      _.head
    )
    ids("\"columnar engine\"") shouldBe Seq(1, 5)
    ids("eng*") shouldBe Seq(1, 2, 5)
    ids("title: engines OR writes") shouldBe Seq(1, 2)
    ids("engine NOT columnar") shouldBe Seq(2)
    ids("港区") shouldBe Seq(4)
    ids("港") shouldBe Seq(4)
    ids("") shouldBe Nil
    ids("missing") shouldBe Nil
  }

  test("should take a tokenizer") {
    rows(
      s"${articles}apply search('engines reading', title, body, tokenizer = 'words+porter')\nselect id"
    ) shouldBe Seq(Seq(1))
    rows(
      s"${articles}apply search('olum', title, body, tokenizer = 'trigrams')\nselect id"
    ) shouldBe Seq(Seq(1), Seq(5))
  }

  test("should compute scores from all rows of the input, and filter after that") {
    val all  = rows(s"${articles}apply search('engine', body)\nselect id, score")
    val some = rows(s"${articles}apply search('engine', body)\nwhere id > 1\nselect id, score")
    some shouldBe all.filter(_.head != 1)
    // A filter below gives the search fewer rows
    val below = rows(s"${articles}where id > 1\napply search('engine', body)\nselect id, score")
    below.map(_.head) shouldBe some.map(_.head)
    (below != some) shouldBe true
  }

  test("should use a constant query, and find nothing for NULL") {
    rows(
      s"model found(q: string) = {\n${articles}apply search(q, body)\n}\nfrom found('engine')\nselect id"
    ).map(_.head) shouldBe Seq(1, 2, 5)
    rows(s"${articles}apply search(null, body)\nselect id") shouldBe Nil
    rows(s"${articles}apply search('a', null::string)\nselect id") shouldBe Nil
  }

  test("should search expressions over the columns, and select none of them") {
    rows(s"${articles}apply search('engine', body.lower)\nagg _.count as n") shouldBe Seq(Seq(3L))
  }

  test("should name a searched column after the column it reads") {
    def ids(q: String, columns: String) = rows(
      s"${articles}apply search('${q}', ${columns})\nselect id"
    ).map(_.head)
    ids("body: columnar", "title.lower, body.lower") shouldBe Seq(1, 5)
    ids("title: columnar", "articles.title, body.trim.lower") shouldBe Seq(1)
    ids("column2: columnar", "title, body.substring(3)") shouldBe Seq(1, 5)
  }

  test("should reject wrong calls when compiling") {
    def message(call: String, status: StatusCode, from: String = articles): String =
      val e = failure(s"${from}apply ${call}")
      e.statusCode shouldBe status
      e.getMessage
    message("search('a')", StatusCode.INVALID_ARGUMENT) shouldContain "text columns"
    message("search('a', body, body)", StatusCode.INVALID_ARGUMENT) shouldContain "twice"
    message("search('\"a', body)", StatusCode.SYNTAX_ERROR) shouldContain "quote is not closed"
    message("search('id: a', body)", StatusCode.COLUMN_NOT_FOUND) shouldContain "searched columns"
    message("search('a', id)", StatusCode.TYPE_ERROR) shouldContain "id::string"
    message("search(1, body)", StatusCode.TYPE_ERROR) shouldContain "must be a string"
    message("search('a', body, k = 1)", StatusCode.INVALID_ARGUMENT) shouldContain "no argument k"
    message("search('a', body, tokenizer = 'x')", StatusCode.INVALID_ARGUMENT) shouldContain
      "words+porter"
    message(
      "search('a', t)",
      StatusCode.INVALID_ARGUMENT,
      "from [['a', 1.0]] as t(t, score)\n"
    ) shouldContain "score"
    failure(s"${articles}apply search(title, body)").getMessage shouldContain "constant"
  }

  // The comments of the orders, read in parts, and what searching all of them at once gives
  private lazy val comments: Seq[(Long, String)] = run(
    "from tpch.tiny.orders\nselect o_orderkey, o_comment",
    options
  )._2.map(r => r(0).toString.toLong -> r(1).asInstanceOf[String])

  private def expected(text: String): Seq[(Long, Double)] =
    val query  = SearchQuery.parse(text, Seq("o_comment"))
    val source = ScannedPostings(query)
    comments.foreach((_, c) => source.add(_ => c))
    val m     = SearchMatcher(query, source)
    val bm25  = Bm25(m.statistics)
    val found = Seq.newBuilder[(Long, Double)]
    while m.next() do
      found += comments(m.row)._1 -> m.score(bm25)
    found.result()

  private val queries = Seq(
    "furiously",
    "furiously packages",
    "\"special requests\" OR furi*",
    "the NOT (quickly OR deposits)"
  )

  test("should give the rows and scores of one scan when it reads the parts of a table") {
    for q <- queries do
      val found = rows(
        s"from tpch.tiny.orders\napply search('${q}', o_comment)\nselect o_orderkey, score"
      )
      found.map(r => r(0).toString.toLong -> r(1)) shouldBe expected(q)
      (found.size > 10) shouldBe true
  }

  test("should return the best rows of a sort by score with a limit") {
    for
      q     <- queries
      limit <- Seq(1, 10, 100000)
    do
      val found = rows(s"""from tpch.tiny.orders
          |apply search('${q}', o_comment)
          |select o_orderkey, score
          |order by score desc, o_orderkey
          |limit ${limit}""".stripMargin)
      found.map(r => r(0).toString.toLong -> r(1)) shouldBe
        expected(q).sortBy((k, s) => (-s, k)).take(limit)
  }

  private def explain(query: String, options: OptimizerOptions): String =
    val (q, ctx)  = compile(query)
    given Context = ctx
    WvletEngine(optimizer = options).explain(q)

  test("should match in the scan's tasks and keep the best rows only below a sort by score") {
    val search = "from tpch.tiny.orders\napply search('furiously', o_comment)\n"
    val best   = explain(s"${search}order by score desc\nlimit 5", options)
    best shouldContain "SearchScore(top=5)"
    // Sources first: a morsel's tasks run what is above it in the text
    def matchesInTasks(plan: String): Boolean =
      plan.indexOf("SearchMatch") < plan.indexOf("Morsel[")
    // Scala.js has one thread, and so no tasks
    matchesInTasks(best) shouldBe TaskRunner.default.parallelism > 1
    matchesInTasks(
      explain(s"${search}order by score desc", options.withDisabled(Optimization.ParallelSearch))
    ) shouldBe false
    explain(s"${search}order by score desc\nlimit 5", options.withDisabled(Optimization.SearchTopK))
      .contains("top=") shouldBe false
    for other <- Seq(
        "order by score\nlimit 5",
        "order by score desc",
        "order by o_orderkey, score desc\nlimit 5",
        "where score > 1\norder by score desc\nlimit 5"
      )
    do
      explain(s"${search}${other}", options).contains("top=") shouldBe false
  }

end SearchQueryPlanTest
