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
package wvlet.lang.compiler.lsp

import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

class CompletionProviderTest extends UniTest:

  private def newCompiler: Compiler = Compiler(CompilerOptions(workEnv = WorkEnv(path = ".")))

  // Compiling the standard library takes most of a request, so the tests share a compiler, as the
  // requests of an editor do: each one releases its document
  private lazy val sharedCompiler = newCompiler

  private def complete(content: String, offset: Int): List[CompletionItem] = CompletionProvider
    .complete(content, offset, sharedCompiler)

  test("should always offer keyword candidates"):
    val items  = complete("", 0)
    val labels = items.map(_.label).toSet
    labels shouldContain "from"
    labels shouldContain "select"
    labels shouldContain "where"
    // Soft statement heads complete like keywords even though the scanner treats them as
    // identifiers (#1999)
    labels shouldContain "table"
    labels shouldContain "trait"
    labels shouldContain "reshape"
    // Keywords carry the Keyword kind
    items.find(_.label == "from").map(_.kind) shouldBe Some(CompletionItemKind.Keyword)
    items.find(_.label == "table").map(_.kind) shouldBe Some(CompletionItemKind.Keyword)

  test("should complete in-file model names"):
    val src =
      """model my_model = {
        |  from [[1, "alice", 10]] as person(id, name, age)
        |}
        |from my_model""".stripMargin
    val items     = complete(src, src.length)
    val modelItem = items.find(_.label == "my_model")
    modelItem.map(_.kind) shouldBe Some(CompletionItemKind.Class)
    modelItem.map(_.detail) shouldBe Some("model")

  test("should complete column names from an inline values relation"):
    val src    = """from [[1, "alice", 10], [2, "bob", 20]] as person(id, name, age)"""
    val items  = complete(src, src.length)
    val labels = items.map(_.label).toSet
    labels shouldContain "id"
    labels shouldContain "name"
    labels shouldContain "age"
    items.find(_.label == "id").map(_.kind) shouldBe Some(CompletionItemKind.Field)

  test("should complete columns of the input relation inside a select"):
    val src = "from [[1, \"alice\", 10]] as person(id, name, age)\nselect id"
    // Place the cursor inside the select projection
    val offset = src.length
    val labels = complete(src, offset).map(_.label).toSet
    labels shouldContain "id"
    labels shouldContain "name"
    labels shouldContain "age"

  test("should not throw on incomplete input with a trailing from"):
    val src = "from "
    // Must return at least keyword candidates without throwing
    val items = complete(src, src.length)
    items.map(_.label).toSet shouldContain "select"

  test("should not throw on an incomplete select projection"):
    val src   = "from [[1, \"alice\", 10]] as person(id, name, age)\nselect "
    val items = complete(src, src.length)
    // Keywords must still be present even if typing of the incomplete query fails
    items.map(_.label).toSet shouldContain "where"

  test("should suggest columns from the nearest query when the cursor is past the end of file"):
    // A large model at the top of the file plus a small query at the bottom. With a trailing
    // newline the cursor is outside every relation's span, so the fallback must pick the
    // nearest (bottom) query, not the widest relation inside the unrelated model
    val src =
      """model big_model = {
        |  from [[1, "x", 2.0, true, "y"]] as wide(model_c1, model_c2, model_c3, model_c4, model_c5)
        |}
        |from [[1, "alice"]] as person(id, name)
        |""".stripMargin
    val labels = complete(src, src.length).map(_.label).toSet
    labels shouldContain "id"
    labels shouldContain "name"
    labels shouldNotContain "model_c1"

  test("nodeAt should return None when the offset is outside every span"):
    // An empty source has no nodes covering a positive offset
    val emptyPlan = wvlet.lang.model.plan.LogicalPlan.empty
    CompletionProvider.nodeAt(emptyPlan, 5) shouldBe None

  test("should not retain stale document snapshots across requests"):
    // A long-lived compiler (editor session) serves many document snapshots; symbols of an
    // earlier snapshot must not leak into (or shadow) later requests
    val compiler = newCompiler
    val v1       =
      """model snapshot_model = {
        |  from [[1]] as t(v1_col)
        |}
        |""".stripMargin
    CompletionProvider.complete(v1, v1.length, compiler)

    // The definition existed only in the previous snapshot, so it must not resolve here
    val query  = "from snapshot_model\n"
    val labels = CompletionProvider.complete(query, query.length, compiler).map(_.label).toSet
    labels shouldNotContain "v1_col"

  test("should complete only columns of the aliased relation after a dot"):
    val src =
      """from [[1, "alice", 10]] as person(id, name, age)
        |select person.""".stripMargin
    val items  = complete(src, src.length)
    val labels = items.map(_.label).toSet
    labels shouldContain "id"
    labels shouldContain "name"
    labels shouldContain "age"
    // A member-access context must not include keywords
    labels shouldNotContain "select"

  test("should complete columns after a dot with a partial member name"):
    val src =
      """from [[1, "alice"]] as person(id, name)
        |select person.na""".stripMargin
    val labels = complete(src, src.length).map(_.label).toSet
    labels shouldContain "name"
    labels shouldNotContain "from"

  test("should complete table types bound to the schema after a dot"):
    val src =
      """type orders in mydb.sales = {
        |  order_id: long
        |}
        |type customers in mydb.sales = {
        |  customer_id: long
        |}
        |from sales.""".stripMargin
    val labels = complete(src, src.length).map(_.label).toSet
    labels shouldContain "orders"
    labels shouldContain "customers"
    labels shouldNotContain "select"

  test("should complete columns of a schema-bound table reference after a dot"):
    val src =
      """type orders in mydb.sales = {
        |  order_id: long
        |  status: string
        |}
        |from sales.orders
        |select orders.""".stripMargin
    val labels = complete(src, src.length).map(_.label).toSet
    labels shouldContain "order_id"
    labels shouldContain "status"

  private val typedInput =
    "from [[1, 'alice', [1, 2], '2024-01-01'::date, 1.5]] as person(id, name, arr, d, price)\n"

  /** Labels completed at the `|` mark */
  private def labelsAt(marked: String): Set[String] =
    val offset = marked.indexOf('|')
    complete(marked.patch(offset, "", 1), offset).map(_.label).toSet

  test("should complete members of a number literal after a dot"):
    val labels = labelsAt("select 1.|")
    labels shouldContain "abs"
    labels shouldContain "round"
    labels shouldContain "to_string"
    labels shouldNotContain "upper"
    labels shouldNotContain "select"
    // A literal is not a column to aggregate
    labels shouldNotContain "sum"
    labelsAt("select 1.5.|") shouldContain "ceil"
    labelsAt("select 1.to|") shouldContain "to_string"

  test("should not treat the digits of a decimal literal as a member"):
    labelsAt("select 1.5|") shouldContain "select"

  // (expression, a member of its type, a member of another type)
  List(
    ("'abc'", "upper", "sqrt"),
    ("\"abc\"", "upper", "sqrt"),
    ("(id + 1)", "sqrt", "upper"),
    ("[1, 2]", "size", "upper"),
    ("'2024-01-01'::date", "year", "upper"),
    ("name.upper", "trim", "sqrt"),
    ("name.upper()", "trim", "sqrt"),
    ("name.length", "sqrt", "upper"),
    ("name.substring(1, 2).trim", "upper", "sqrt"),
    ("concat(name, ')')", "upper", "sqrt"),
    ("d.year", "sqrt", "add_days"),
    ("arr[1]", "sqrt", "upper"),
    ("arr.size", "sqrt", "upper"),
    ("price.sum", "sqrt", "upper"),
    ("name.lag(1)", "upper", "sqrt"),
    ("[1, 2].distinct", "size", "upper"),
    ("['a'].distinct.max", "upper", "sqrt"),
    ("['a'].sort", "size", "sqrt"),
    ("name.concat('x')", "upper", "sqrt")
  ).foreach { (expr, member, other) =>
    test(s"should complete members of the type of ${expr}"):
      val labels = labelsAt(s"${typedInput}select ${expr}.|")
      labels shouldContain member
      labels shouldNotContain other
      labels shouldNotContain "select"
  }

  // The rest of the query is incomplete or follows the cursor
  List(
    "where name.|\nselect id",
    "select concat(name.|",
    "select id, concat(name.|, 'x') as",
    "select name.| as",
    "order by name.up|",
    "select sum(id) over (order by name.|",
    "select name\n  .|",
    "add name.| as n\nwhere"
  ).foreach { q =>
    test(s"should complete members in an incomplete query: ${q.replace("\n", " ")}"):
      val labels = labelsAt(s"${typedInput}${q}")
      labels shouldContain "upper"
      labels shouldNotContain "sqrt"
  }

  test("should complete columns of an alias in an incomplete call"):
    val labels = labelsAt(s"${typedInput}select concat(person.|")
    labels shouldContain "name"
    labels shouldNotContain "upper"

  test("should complete members inside a model that reads another model"):
    val labels = labelsAt(
      "model m1 = {\n  from [['a']] as t(s)\n}\nmodel m2 = {\n  from m1\n  where s.|\n  select s\n}"
    )
    labels shouldContain "upper"

  // (text, a member of the value's type, a member of another type)
  List(
    ("val a = 123.to_|", "to_string", "upper"),
    ("val a = 123.|", "round", "upper"),
    ("val a: string = 'x'.|", "upper", "sqrt"),
    ("val a = 'x'.upper.|", "trim", "sqrt"),
    ("val a = 'x'\nval b = a.|", "upper", "sqrt"),
    ("val a = 123.|\nfrom [[1]] as t(x)\nselect x", "round", "upper"),
    ("from [['s']] as t(s)\nwhere s = 'a'\n\nval a = 123.|", "round", "upper"),
    ("val a = round(1.5.|", "ceil", "upper"),
    ("def f = 123.|", "round", "upper"),
    ("def f(x: int, s: string): string = s.|", "upper", "sqrt"),
    ("def f(x: decimal(10,2), s: string): string = x.|", "round", "upper"),
    ("from [[1.|", "to_string", "upper"),
    ("model m = {\n  from [[1]] as t(x)\n}\nval a = 'x'.|", "upper", "sqrt")
  ).foreach { (text, member, other) =>
    test(s"should complete members outside a query operator: ${text.replace("\n", " ")}"):
      val labels = labelsAt(text)
      labels shouldContain member
      labels shouldNotContain other
      labels shouldNotContain "select"
      // A val is a single value, with no rows to aggregate
      labels shouldNotContain "sum"
  }

  test("should not complete columns of an earlier query in a val"):
    labelsAt("from [['s']] as t(col)\nselect col\n\nval a = col.|") shouldBe Set.empty

  test("should complete members inside a subquery"):
    val labels = labelsAt("from (from [['a']] as t(s) where s.upper.|")
    labels shouldContain "trim"

  test("should not offer aggregates of what is not a column"):
    labelsAt(s"${typedInput}select current_date.|") shouldNotContain "count"
    labelsAt(s"val v = 'abc'\n${typedInput}select v.|") shouldNotContain "count"
    val window = labelsAt(s"${typedInput}select id.sum over (partition by name.|")
    window shouldContain "upper"
    window shouldNotContain "count"
    labelsAt(s"${typedInput}agg name.|") shouldNotContain "bool_and"
    labelsAt(s"${typedInput}agg price.|") shouldNotContain "bit_and"
    labelsAt(s"${typedInput}agg id.|") shouldContain "bit_and"
    labelsAt(s"${typedInput}agg (price * 2).|") shouldContain "sum"

  // An unclosed interpolated string at the cursor must not hang the scanner
  List("from sql\"\nselect t.|x\n\"", "from sql\"abc\nwhere a.|", "from s`abc\nwhere a.|").foreach {
    q =>
      test(s"should return inside an unclosed string: ${q.replace("\n", " ")}"):
        labelsAt(q) shouldNotContain "select"
  }

  // (text, a member of the value's type, a member of another type)
  List(
    ("join [[1, 'b']] as u(k, nm) on name.|", "upper", "sqrt"),
    ("join [[1, 'b']] as u(k, nm) on id = k and nm.|", "upper", "sqrt"),
    ("test name.|", "upper", "sqrt"),
    ("test name.upper.|", "trim", "sqrt"),
    ("pivot on name.|", "upper", "sqrt"),
    ("select [[1]].flatten.max.|", "sqrt", "upper")
  ).foreach { (q, member, other) =>
    test(s"should complete members in: ${q}"):
      val labels = labelsAt(s"${typedInput}${q}")
      labels shouldContain member
      labels shouldNotContain other
  }

  test("should use the return type of a user-defined method named like an aggregate"):
    val labels = labelsAt(
      "type pt extends string = {\n  def max: date = this::date\n}\n" +
        "type tt = {\n  c: pt\n}\nfrom tt\nselect c.max.|"
    )
    labels shouldContain "add_days"

  test("should complete def arguments next to a vararg"):
    labelsAt("def g(x: int*, s: string): string = s.|") shouldContain "upper"

  test("should not offer keywords after a dot without a value"):
    labelsAt("select 1..|") shouldBe Set.empty
    labelsAt("from [[1]] as t(x)\nlimit 1.|") shouldNotContain "select"

  test("should offer aggregates of a column without group by"):
    val labels = labelsAt(s"${typedInput}agg price.|")
    labels shouldContain "sum"
    labels shouldContain "round"
    val strings = labelsAt(s"${typedInput}agg name.|")
    strings shouldContain "count_distinct"
    strings shouldContain "max"
    strings shouldNotContain "sum"
    labelsAt(s"${typedInput}where price.|") shouldNotContain "sum"

  test("should offer numeric aggregates only for grouped numeric columns"):
    labelsAt(s"${typedInput}group by id\nagg price.|") shouldContain "sum"
    val strings = labelsAt(s"${typedInput}group by id\nagg name.|")
    strings shouldContain "count_distinct"
    strings shouldNotContain "sum"

  test("should offer only functions of the target engine"):
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(path = "."), dbType = DBType.Trino))
    def signatures(member: String): Set[String] =
      val src = s"${typedInput}select name."
      CompletionProvider
        .complete(src, src.length, compiler)
        .filter(_.label == member)
        .map(_.detail)
        .toSet
    StdLibIndex
      .membersByType("string")
      .groupBy(_.name)
      .filter((_, ds) => ds.forall(d => d.dialects.nonEmpty && !d.dialects.contains("trino")))
      .keys
      .foreach(name => signatures(name) shouldBe Set.empty)
    signatures("upper").nonEmpty shouldBe true

  test("should not offer an any member hidden by the type's own one"):
    val src   = s"${typedInput}select id."
    val items = complete(src, src.length).filter(_.label == "to_string")
    items.size shouldBe 1

  test("should not treat dots inside string literals as member access"):
    // Typing a quoted file path must keep the general suggestions
    val src    = "from 'data."
    val labels = complete(src, src.length).map(_.label).toSet
    labels shouldContain "from"

  test("should not treat dots inside comments as member access"):
    val src    = "-- see foo.\nfrom [[1]] as t(secret_col)"
    val labels = complete(src, 11).map(_.label).toSet
    labels shouldContain "from"

  test("should complete the functions of a column qualified with an alias"):
    for q <- Seq(
        "from [['a']] as n(s)\nselect n.s.",
        "from [['a']] as n(s)\nwhere n.s.",
        "from [['a']] as n(s)\njoin [['b']] as m(s) on n.s = m.s\nselect m.s."
      )
    do
      val labels = complete(q, q.length).map(_.label)
      labels shouldContain "upper"
      labels shouldNotContain "sqrt"

  test("should return no members for an unknown qualifier"):
    val src   = "from [[1]] as t(x)\nselect unknown_alias."
    val items = complete(src, src.length)
    items shouldBe Nil

  test("should keep workspace-independent suggestions when the document does not parse"):
    // An incomplete `from ` must still offer keywords and function names
    val src    = "from "
    val labels = complete(src, src.length).map(_.label).toSet
    labels shouldContain "count"
    labels shouldContain "select"

  test("should prefer the schema over an alias of an unrelated statement"):
    val src =
      """type orders in mydb.sales = {
        |  order_id: long
        |}
        |from [[1]] as sales(alias_col)
        |
        |from sales.""".stripMargin
    val labels = complete(src, src.length).map(_.label).toSet
    labels shouldContain "orders"
    labels shouldNotContain "alias_col"

  test("should offer well-known SQL function names"):
    val labels = complete("from [[1]] as t(x)\n", 0).map(_.label).toSet
    labels shouldContain "count"
    labels shouldContain "regexp_replace"

  test("should offer function defs with their signature as the completion detail"):
    // Engine-native defs (e.g. generated by `wvlet catalog import` in functions.wv) surface
    // in completion with a `(args): ret` signature
    val src =
      """def date_trunc2(a1: string, a2: timestamp) in duckdb: timestamp = native
        |
        |from [[1]] as t(x)
        |""".stripMargin
    val items  = complete(src, src.length)
    val fnItem = items.find(_.label == "date_trunc2")
    fnItem.map(_.kind) shouldBe Some(CompletionItemKind.Function)
    fnItem.map(_.detail) shouldBe Some("(a1: string, a2: timestamp): timestamp")

  test("should serve the updated schema after a document changes"):
    val compiler = newCompiler
    val v1       =
      """model edited_model = {
        |  from [[1]] as t(old_col)
        |}
        |from edited_model
        |""".stripMargin
    CompletionProvider.complete(v1, v1.length, compiler).map(_.label).toSet shouldContain "old_col"

    val v2 =
      """model edited_model = {
        |  from [[1, 2]] as t(old_col, new_col)
        |}
        |from edited_model
        |""".stripMargin
    val labels = CompletionProvider.complete(v2, v2.length, compiler).map(_.label).toSet
    labels shouldContain "new_col"

  test("should suggest stdlib members of a string column after a dot"):
    val src    = "from [[1, \"alice\"]] as person(id, name)\nselect name."
    val items  = complete(src, src.length)
    val labels = items.map(_.label).toSet
    labels shouldContain "upper"
    labels shouldContain "trim"
    // any-type members apply to every value
    labels shouldContain "is_null"
    // string members must not leak numeric-only functions
    labels shouldNotContain "sqrt"

  test("should suggest numeric-widened stdlib members of an int column after a dot"):
    val src    = "from [[1, \"alice\"]] as person(id, name)\nselect id."
    val items  = complete(src, src.length)
    val labels = items.map(_.label).toSet
    // int's own member, the shared numeric member, and the any-type member
    labels shouldContain "abs"
    labels shouldContain "sqrt"
    labels shouldContain "to_string"
    labels shouldNotContain "upper"

  test("should offer each stdlib overload as its own completion item"):
    val src     = "from [[1, \"alice\"]] as person(id, name)\nselect name."
    val items   = complete(src, src.length)
    val details = items.filter(_.label == "substring").map(_.detail).toSet
    details shouldContain "(start: int): string"
    details shouldContain "(start: int, length: int): string"

  test("should suggest aggregation shorthands after an underscore dot"):
    val src    = "from [[1, \"alice\"]] as person(id, name)\ngroup by name\nagg _."
    val items  = complete(src, src.length)
    val labels = items.map(_.label).toSet
    labels shouldContain "count"
    labels shouldContain "count_distinct"

  test("should offer stdlib top-level functions with signatures"):
    val src   = "from [[1]] as t(x)\n"
    val items = complete(src, src.length)
    val rn    = items.find(_.label == "row_number")
    rn.map(_.kind) shouldBe Some(CompletionItemKind.Function)
    rn.map(_.detail) shouldBe Some(": long")
    val ntile = items.find(_.label == "ntile")
    ntile.map(_.detail) shouldBe Some("(n: int): long")

  test("should suggest user-defined row methods after an underscore dot"):
    val src =
      """table cm_users = {
        |  id: int
        |  deleted_at: string
        |  def is_active: boolean = deleted_at.is_null
        |}
        |from cm_users
        |where _.""".stripMargin
    val items = complete(src, src.length)
    val m     = items.find(_.label == "is_active")
    m.map(_.kind) shouldBe Some(CompletionItemKind.Function)
    m.map(_.detail) shouldBe Some(": boolean")
    // Columns of the input relation stay present
    items.map(_.label).toSet shouldContain "deleted_at"

  test("should suggest trait methods mixed in through extends parents"):
    val src =
      """type cm_ts = {
        |  created_at: string
        |}
        |trait cm_audit = {
        |  def audit_tag: string = created_at.upper()
        |}
        |table cm_events extends cm_ts, cm_audit = {
        |  id: int
        |}
        |from cm_events
        |where _.""".stripMargin
    val items = complete(src, src.length)
    val m     = items.find(_.label == "audit_tag")
    m.map(_.kind) shouldBe Some(CompletionItemKind.Function)
    m.map(_.detail) shouldBe Some(": string")
    // The mixed-in column is offered too (already covered by the composed schema)
    items.map(_.label).toSet shouldContain "created_at"

  test("should suggest row methods after an aliased relation dot"):
    val src =
      """table cm_users2 = {
        |  id: int
        |  deleted_at: string
        |  def is_active: boolean = deleted_at.is_null
        |}
        |from cm_users2 as u
        |select u.""".stripMargin
    val items  = complete(src, src.length)
    val labels = items.map(_.label).toSet
    labels shouldContain "id"
    labels shouldContain "is_active"
    items.find(_.label == "is_active").map(_.detail) shouldBe Some(": boolean")

  test("should suggest trait methods of a trait-typed column after a dot"):
    val src =
      """trait cm_masked extends string = {
        |  def masked: string = sql"'***'"
        |}
        |table cm_secrets = {
        |  id: int
        |  secret: cm_masked
        |}
        |from cm_secrets
        |select secret.""".stripMargin
    val items = complete(src, src.length)
    val m     = items.find(_.label == "masked")
    m.map(_.kind) shouldBe Some(CompletionItemKind.Function)
    m.map(_.detail) shouldBe Some(": string")
    // Members inherited from the stdlib parent (string) widen through the stdlib index
    val labels = items.map(_.label).toSet
    labels shouldContain "upper"
    labels shouldNotContain "sqrt"

  test("should prefer method variants of the target dialect after a dot"):
    // The default compile target is DuckDB, so the trino-scoped variant must not surface
    val src =
      """table cm_dialect = {
        |  x: int
        |  def fmt in duckdb: string = sql"'d'"
        |  def fmt in trino: int = sql"1"
        |}
        |from cm_dialect
        |where _.""".stripMargin
    val details = complete(src, src.length).filter(_.label == "fmt").map(_.detail).toSet
    details shouldContain ": string"
    details shouldNotContain ": int"

  test("should complete loop variables and body vals inside a for-loop"):
    val body  = "for outer_v in [1, 2] {\n  for inner_v in [3] {\n    val body_v = 0\n    select "
    val src   = s"${body}1\n  }\n}\nselect 2"
    val items = complete(src, body.length)
    items.find(_.label == "outer_v").map(_.detail) shouldBe Some("loop variable")
    items.find(_.label == "inner_v").map(_.kind) shouldBe Some(CompletionItemKind.Variable)
    items.find(_.label == "body_v").map(_.detail) shouldBe Some("val")

  test("should not complete loop variables outside the for-loop"):
    val src   = "for outer_v in [1, 2] {\n  val body_v = 0\n  select 1\n}\nselect "
    val items = complete(src, src.length)
    items.map(_.label) shouldNotContain "outer_v"
    items.map(_.label) shouldNotContain "body_v"

  private def labels(content: String): List[String] = complete(content, content.length).map(_.label)

  private val person = "from [[1, \"alice\"]] as person(id, name)\n"

  /** The candidate an editor selects first: the best ranked one that starts with the last word */
  private def first(content: String): String =
    val word = content.reverse.takeWhile(c => c.isLetterOrDigit || c == '_').reverse
    labels(content).find(_.startsWith(word)).getOrElse("")

  test("should rank query operators first on a new line"):
    first(s"${person}wh") shouldBe "where"
    first(s"${person}where id > 1\nwh") shouldBe "where"
    first(s"${person}select *\nwh") shouldBe "where"
    first(s"${person}select name\nli") shouldBe "limit"
    first(s"${person}  | or") shouldBe "order"

  test("should rank words that continue an expression first on the same line"):
    first(s"${person}where id > 1 a") shouldBe "and"
    first(s"${person}select id a") shouldBe "as"
    first(s"${person}order by id d") shouldBe "desc"

  test("should rank the next word of an if or case first"):
    first(s"${person}select case wh") shouldBe "when"
    first(s"${person}select case when id > 1 t") shouldBe "then"
    first(s"${person}select case\n  when id > 1 then 1\n  wh") shouldBe "when"
    first(s"${person}select if id > 1 then 1 e") shouldBe "else"
    // A finished one
    first(s"${person}select case when id > 1 then 1 else 2\nwh") shouldBe "where"

  test("should rank the word that must follow first"):
    first(s"${person}group b") shouldBe "by"
    first(s"${person}left j") shouldBe "join"

  test("should rank tables and models first where a relation is read"):
    val model = "model selected = {\n  from [[1]] as t(x)\n}\n"
    Seq("from ", "from a, ", "from a\njoin ", "from a\nleft join ", "from a\nintersect all ")
      .foreach { q =>
        labels(s"${model}${q}").head shouldBe "selected"
      }
    labels(s"${model}from a\nconcat ").take(3) shouldBe List("from", "select", "with")

  test("should rank a val first among the names after tables and models"):
    val src = "model b = {\n  from [[1]] as t(x)\n}\nval a = 1\nfrom "
    labels(src).take(2) shouldBe List("b", "a")

  test("should rank columns first in an expression"):
    labels(s"${person}select ").take(2) shouldBe List("id", "name")
    labels(s"${person}where ").take(2) shouldBe List("id", "name")

  test("should rank statement heads first at the start of a statement"):
    labels("").take(3) shouldBe List("from", "select", "with")
    labels("-- comment\n").head shouldBe "from"
    first("m") shouldBe "model"

  test("should start a statement after a complete definition"):
    first("model mm = {\n  from [[1]] as t(x)\n}\nf") shouldBe "from"
    first("val v = 1\ns") shouldBe "select"
    first("/* comment */\nf") shouldBe "from"
    first("---\ndoc\n---\nf") shouldBe "from"
    first("from (") shouldBe "from"

  test("should not offer a definition in its own body"):
    labels("model abc = {\n  from ") shouldNotContain "abc"
    val head = "model abc = {\n  from "
    complete(s"${head}\n}", head.length).map(_.label) shouldNotContain "abc"
    labels("val abc = ") shouldNotContain "abc"
    labels("val abc = 1\nselect ") shouldContain "abc"

  test("should not offer a val in its own body in a for-loop"):
    val head = "for x in [1] {\n  val abc = "
    complete(s"${head}\n}", head.length).map(_.label) shouldNotContain "abc"

  test("should not offer the placeholder name"):
    Seq("for ", "def ", "type ", "flow ", "select (", "from ").foreach { q =>
      labels(q).exists(_.startsWith("wv_completion")) shouldBe false
    }
    complete("for  in [1] {\n  from [[1]] as t(x)\n}", 4).exists(
      _.label.startsWith("wv_completion")
    ) shouldBe false

  test("should offer columns before existing text"):
    Seq("where " -> "id > 1", "select " -> "id, name", "select " -> "\nlimit 10").foreach {
      (head, rest) =>
        val before = s"${person}${head}"
        complete(s"${before} ${rest}", before.length).map(_.label).take(2) shouldBe
          List("id", "name")
    }

  test("should treat a keyword used as a name as a name"):
    val t = "from [[1, 2]] as t(flow, type)\n"
    first(s"${t}where flow = 1\nwh") shouldBe "where"
    first(s"${t}select flow\nwh") shouldBe "where"
    first(s"${t}where t.type = 1\nwh") shouldBe "where"
    first(s"${t}select flow as type\nwh") shouldBe "where"
    first(s"${t}where t.type = 1 a") shouldBe "and"

  test("should not offer columns without a usable name"):
    complete(s"${person}select (", s"${person}select (".length).exists(i =>
      i.label.startsWith("<")
    ) shouldBe false
    val src = s"${person}select (wv)"
    complete(src, src.length - 3).exists(_.label.startsWith("<")) shouldBe false

  test("should rank the target of save and describe first"):
    val model = "model abc = {\n  from [[1]] as t(x)\n}\n;\n"
    first(s"${person}save t") shouldBe "to"
    labels(s"${model}from abc\nsave to ").head shouldBe "abc"
    labels(s"${model}describe ").head shouldBe "abc"

  test("should not offer the word being typed as a column"):
    labels(s"${person}select n") shouldNotContain "n"
    labels(s"${person}select name") shouldContain "name"
    // With the cursor inside the word
    val src = s"${person}select nope"
    complete(src, src.length - 2).map(_.label) shouldNotContain "nope"

  test("should offer candidates alphabetically after a broken token"):
    val all = labels("select \"abc\nfrom ").map(_.toLowerCase)
    all shouldBe all.sorted

  test("should rank the functions of a type before the aggregates of a column"):
    val ls = labels("from [['a']] as t(name)\nselect name.")
    Seq("trim", "concat").foreach(f => ls shouldContain f)
    ls.indexOf("upper") < ls.indexOf("arbitrary") shouldBe true
    ls.indexOf("trim") < ls.indexOf("count") shouldBe true
    ls.indexOf("concat") < ls.indexOf("upper") shouldBe true

  test("should offer the models of a file with a syntax error"):
    val src =
      """model people = {
        |  from [[1, "alice"]] as person(id, name)
        |}
        |
        |from people
        |where (id =
        |
        |model others = {
        |  from people
        |  select name
        |}""".stripMargin
    val labels = complete(src, src.lastIndexOf("name")).map(_.label).toSet
    labels shouldContain "id"
    complete(src + "\nfrom ", src.length + 6).map(_.label).toSet shouldContain "others"

end CompletionProviderTest
