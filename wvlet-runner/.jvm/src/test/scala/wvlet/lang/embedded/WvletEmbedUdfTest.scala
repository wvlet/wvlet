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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.engine.udf.UserFunction
import wvlet.lang.engine.udf.UserTableFunction
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicInteger
import scala.util.Using

/** User-defined functions registered on [[WvletEmbed]] */
class WvletEmbedUdfTest extends UniTest:
  private def withEngine[A](body: WvletEmbed => A): A = Using.resource(WvletEmbed.open())(body)

  private val rows = "from [[1, 'a b'], [2, 'c'], [3, null]] as t(id, text)"

  private val plusOne =
    UserFunction.scalarRows("plus_one", Seq("x" -> "long"), "long", deterministic = true) { args =>
      args(0) match
        case null =>
          null
        case x: Long =>
          x + 1
    }

  private val tokens =
    UserFunction.tableRows(
      "tokens",
      Seq("text"  -> "string"),
      Seq("token" -> "string", "pos" -> "int")
    ) { args =>
      Option(args(0).asInstanceOf[String])
        .toSeq
        .flatMap(_.split(" ").zipWithIndex.map((t, i) => IndexedSeq(t, i)))
    }

  test("should call a registered scalar function") {
    withEngine { engine =>
      engine.registerFunction(plusOne)
      engine.functionNames shouldBe Seq("plus_one")
      val r = engine.query(s"${rows} select id, plus_one(id) as y")
      r.rows shouldBe IndexedSeq(IndexedSeq(1L, 2L), IndexedSeq(2L, 3L), IndexedSeq(3L, 4L))
      r.columns(1) shouldBe WvletEmbedColumn("y", "long")
    }
  }

  test("should call a registered function in a delete and in the clauses of a merge") {
    val dir = java.nio.file.Files.createTempDirectory("wvlet-embed-udf").toString
    Using.resource(WvletEmbed.open(WvletEmbedConfig(dir).withDatabase("db"))) { engine =>
      engine.registerFunction(plusOne)
      engine.query("from [[1, 10], [2, 20], [3, 30]] as t(id, x) save to t")
      engine.query("from t where plus_one(id) = 3 delete")
      engine.query("from t order by id select id").rows shouldBe
        IndexedSeq(IndexedSeq(1L), IndexedSeq(3L))
      engine.query("""from [[1, 11], [3, 31]] as s(id, x)
          |append to t on id
          |  when matched and plus_one(new.id) = 4 then update x = new.x
          |""".stripMargin)
      engine.query("from t order by id select x").rows shouldBe
        IndexedSeq(IndexedSeq(10L), IndexedSeq(31L))
    }
  }

  test("should call a function in a lambda over a constant list for each row") {
    val calls = AtomicInteger()
    val next  =
      UserFunction.scalarRows("next_id", Seq("x" -> "long"), "long")(_ =>
        calls.incrementAndGet().toLong
      )
    withEngine { engine =>
      engine.registerFunction(next)
      val r = engine.query(
        "select list_transform([1, 1], x -> next_id(x)) from (values (1), (2), (3)) t(id)",
        QueryLanguage.Sql
      )
      r.rows.flatMap(_(0).asInstanceOf[Seq[Long]]).toSet shouldBe (1L to 6L).toSet
    }
  }

  test("should name an unaliased call's column after the call") {
    withEngine { engine =>
      engine.registerFunction(plusOne)
      val r = engine.query(s"${rows} select plus_one(id), plus_one(id) + 1")
      r.columns.map(_.name) shouldBe Seq("plus_one(id)", "plus_one(id) + 1")
    }
  }

  test("should call a function over vectors once per batch") {
    val calls = AtomicInteger()
    val upper =
      UserFunction.scalar("upper_text", Seq("s" -> "string"), "string") { (args, n) =>
        calls.incrementAndGet()
        val b = VecBuilder(PType.Str, n)
        (0 until n).foreach { i =>
          args(0).get(i) match
            case null =>
              b.addNull()
            case s: String =>
              b.add(s.toUpperCase)
        }
        b.result()
      }
    withEngine { engine =>
      engine.registerFunction(upper)
      val r = engine.query(s"${rows} select upper_text(text) as u")
      r.rows.map(_(0)) shouldBe IndexedSeq("A B", "C", null)
      calls.get() shouldBe 1
    }
  }

  test("should call a function for each of two equal calls, unless it's declared deterministic") {
    Seq(false -> 2, true -> 1).foreach { (deterministic, expected) =>
      val calls   = AtomicInteger()
      val counted =
        UserFunction.scalar("counted", Seq("x" -> "long"), "long", deterministic) { (args, n) =>
          calls.incrementAndGet()
          args(0)
        }
      withEngine { engine =>
        engine.registerFunction(counted)
        engine.query(s"${rows} select counted(id) + 1 as a, counted(id) + 2 as b").rows shouldBe
          IndexedSeq(IndexedSeq(2L, 3L), IndexedSeq(3L, 4L), IndexedSeq(4L, 5L))
        calls.get() shouldBe expected
      }
    }
  }

  test("should apply a table function to each row") {
    withEngine { engine =>
      engine.registerFunction(tokens)
      val r = engine.query(s"${rows} apply tokens(text) select id, token, pos")
      r.rows shouldBe
        IndexedSeq(IndexedSeq(1L, "a", 0L), IndexedSeq(1L, "b", 1L), IndexedSeq(2L, "c", 0L))
      r.columns.map(_.name) shouldBe IndexedSeq("id", "token", "pos")
    }
  }

  test("should filter and aggregate over a table function's rows") {
    withEngine { engine =>
      engine.registerFunction(tokens)
      engine.registerFunction(plusOne)
      val r = engine.query(
        s"${rows} apply tokens(text) where pos = 0 group by id agg plus_one(pos.sum) as n " +
          "order by id"
      )
      r.rows shouldBe IndexedSeq(IndexedSeq(1L, 1L), IndexedSeq(2L, 1L))
    }
  }

  test("should not evaluate a call with constant arguments at plan time") {
    // A function that numbers the rows of each batch: folded into a constant, every row would
    // get the same number
    val rowNumber =
      UserFunction.scalar("row_number_in_batch", Seq("x" -> "long"), "long") { (_, n) =>
        val b = VecBuilder(PType.Int64, n)
        (0 until n).foreach(i => b.add(i.toLong))
        b.result()
      }
    withEngine { engine =>
      engine.registerFunction(rowNumber)
      val r = engine.query(s"${rows} select row_number_in_batch(1) as n")
      r.rows.map(_(0)) shouldBe IndexedSeq(0L, 1L, 2L)
    }
  }

  test("should keep a filter over a call above a join") {
    // Rows the function sees: pushed below the join, it would see every row of `a`
    val seen = AtomicInteger()
    val keep =
      UserFunction.scalar("keep", Seq("x" -> "long"), "boolean", deterministic = true) { (_, n) =>
        seen.addAndGet(n)
        Vec.constant(PType.Bool, true, n)
      }
    withEngine { engine =>
      engine.registerFunction(keep)
      val r = engine.query(
        "from [[1], [2], [3], [4]] as a(x) join [[2]] as b(y) on a.x = b.y where keep(a.x) " +
          "select a.x"
      )
      r.rows shouldBe IndexedSeq(IndexedSeq(2L))
      seen.get() shouldBe 1
    }
  }

  test("should give a table function the same sampled rows as other readers") {
    val dir  = java.nio.file.Files.createTempDirectory("wvlet-embed-udf-sample")
    val file = dir.resolve("ids.parquet")
    // A sample draws per row group, so the file needs several
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { c =>
      Using.resource(c.createStatement()) {
        _.execute(
          s"copy (select i from range(100000) t(i)) to '${file}' (format parquet, row_group_size 10240)"
        )
      }
    }
    val same =
      UserFunction.tableRows("same", Seq("x" -> "long"), Seq("y" -> "long")) { args =>
        Seq(IndexedSeq(args(0)))
      }
    try
      withEngine { engine =>
        engine.registerFunction(same)
        val sampled = s"model m = { from '${file}' sample 10% select i }\n"
        def ids(query: String): IndexedSeq[Any] = engine.query(s"${sampled}${query}").rows.map(_(0))
        val rows                                = ids("from m select i order by i")
        (rows.size > 9000 && rows.size < 11000) shouldBe true
        ids("from m apply same(i) select y order by y") shouldBe rows
      }
    finally
      java.nio.file.Files.delete(file)
      java.nio.file.Files.delete(dir)
  }

  test("should fail with UDF_ERROR when a function throws") {
    val failing =
      UserFunction.scalarRows("fails", Seq("x" -> "long"), "long") { _ =>
        throw IllegalStateException("broken model")
      }
    withEngine { engine =>
      engine.registerFunction(failing)
      val e = intercept[WvletLangException] {
        engine.query(s"${rows} select fails(id)")
      }
      e.statusCode shouldBe StatusCode.UDF_ERROR
      e.getMessage shouldContain "fails"
      e.getMessage shouldContain "broken model"
    }
  }

  test("should fail with UDF_ERROR when a function returns another type or row count") {
    val wrongType =
      UserFunction.scalar("wrong_type", Seq("x" -> "long"), "long") { (args, n) =>
        val b = VecBuilder(PType.Str, n)
        (0 until n).foreach(_ => b.add("x"))
        b.result()
      }
    val wrongRows =
      UserFunction.table("wrong_rows", Seq("x" -> "long"), Seq("y" -> "long")) { (args, n) =>
        UserTableFunction.Rows(Array(2, 0), IndexedSeq(LongVec(PType.Int64, Array(1L, 2L), null)))
      }
    withEngine { engine =>
      engine.registerFunction(wrongType)
      engine.registerFunction(wrongRows)
      val e1 = intercept[WvletLangException] {
        engine.query(s"${rows} select wrong_type(id)")
      }
      e1.statusCode shouldBe StatusCode.UDF_ERROR
      e1.getMessage shouldContain "type"
      val e2 = intercept[WvletLangException] {
        engine.query(s"${rows} apply wrong_rows(id)")
      }
      e2.statusCode shouldBe StatusCode.UDF_ERROR
      e2.getMessage shouldContain "out of order"
      engine.registerFunction(
        UserFunction.scalarRows("wrong_value", Seq("x" -> "long"), "long")(_ => "abc")
      )
      val e3 = intercept[WvletLangException] {
        engine.query(s"${rows} select wrong_value(id)")
      }
      e3.statusCode shouldBe StatusCode.UDF_ERROR
      e3.getMessage shouldContain "wrong_value"
    }
  }

  test("should report misuse of a function at compile time") {
    withEngine { engine =>
      engine.registerFunction(tokens)
      engine.registerFunction(plusOne)
      val e1 = intercept[WvletLangException] {
        engine.query(s"${rows} select tokens(text)")
      }
      e1.getMessage shouldContain "apply tokens"
      val e2 = intercept[WvletLangException] {
        engine.query(s"${rows} select plus_one(id, id)")
      }
      e2.getMessage shouldContain "Too many arguments"
    }
  }

  test("should replace and unregister functions") {
    withEngine { engine =>
      engine.registerFunction(plusOne)
      engine.registerFunction(
        UserFunction.scalarRows("plus_one", Seq("x" -> "long"), "long")(_ => 0L)
      )
      engine.query(s"${rows} select plus_one(id)").rows.map(_(0)) shouldBe IndexedSeq(0L, 0L, 0L)
      engine.unregisterFunction("plus_one")
      engine.functionNames shouldBe Nil
      intercept[WvletLangException] {
        engine.query(s"${rows} select plus_one(id)")
      }
    }
  }

  test("should reject invalid registrations") {
    withEngine { engine =>
      val builtin = intercept[WvletLangException] {
        engine.registerFunction(
          UserFunction.scalarRows("upper", Seq("s" -> "string"), "string")(_(0))
        )
      }
      builtin.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      val badType = intercept[WvletLangException] {
        engine.registerFunction(UserFunction.scalarRows("f", Seq("s" -> "varchar"), "string")(_(0)))
      }
      badType.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      val badName = intercept[WvletLangException] {
        engine.registerFunction(UserFunction.scalarRows("f; drop", Nil, "string")(_ => ""))
      }
      badName.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      val keyword = intercept[WvletLangException] {
        engine.registerFunction(UserFunction.scalarRows("f", Seq("from" -> "long"), "long")(_(0)))
      }
      keyword.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("should run no user-defined function when the process policy disables them") {
    withEngine { engine =>
      engine.registerFunction(plusOne)
      try
        UdfPolicy.restrictProcess(UdfPolicy.server)
        // Nothing loosens it
        UdfPolicy.restrictProcess(UdfPolicy.default)
        UdfPolicy.current.enabled shouldBe false
        val e = intercept[WvletLangException] {
          engine.query(s"${rows} select plus_one(id)")
        }
        e.statusCode shouldBe StatusCode.PERMISSION_DENIED
        e.getMessage shouldContain "udf.enabled"
        val r = intercept[WvletLangException] {
          engine.registerFunction(tokens)
        }
        r.statusCode shouldBe StatusCode.PERMISSION_DENIED
      finally
        UdfPolicy.resetProcessPolicyForTest()
    }
  }

  test("should register a function from Java") {
    WvletEmbedJavaUdfUsage.plusOne() shouldBe 2L
  }

  test("should pass dates to Java lambdas as LocalDate") {
    WvletEmbedJavaUdfUsage.nextDay() shouldBe "2027-01-01"
  }

  test("should convert timestamps for builder functions") {
    withEngine { engine =>
      engine.registerFunction(
        UserFunction
          .define("next_hour")
          .param("t", "timestamp")
          .scalar[java.time.LocalDateTime, java.time.LocalDateTime](
            "timestamp",
            t => t.plusHours(1)
          )
      )
      val r = engine.query("select next_hour('2026-12-13 23:30:00'::timestamp) as t")
      r.get(0, 0).toString shouldContain "2026-12-14"
    }
  }

  test("should reject a lambda whose arity differs from the parameters") {
    val e = intercept[WvletLangException] {
      UserFunction
        .define("f")
        .params("a: long, b: long")
        .scalar[java.lang.Long, java.lang.Long]("long", a => a)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "1 arguments for 2 parameters"
  }

  test("should fail with UDF_ERROR when a lambda takes another argument class") {
    withEngine { engine =>
      engine.registerFunction(
        UserFunction
          .define("wrong_class")
          .param("x", "long")
          .scalar[String, String]("string", s => s.toUpperCase)
      )
      val e = intercept[WvletLangException] {
        engine.query("select wrong_class(1) as y")
      }
      e.statusCode shouldBe StatusCode.UDF_ERROR
      e.getMessage shouldContain "wrong_class"
    }
  }

  test("should type the models that call a function again when it is replaced") {
    withEngine { engine =>
      engine.registerFunction(plusOne)
      engine.query("model m = { from [[1]] as t(id) select plus_one(id) as y }")
      engine.query("from m").columns.map(_.typeName) shouldBe IndexedSeq("long")
      engine.registerFunction(
        UserFunction.scalarRows("plus_one", Seq("x" -> "long"), "string")(_ => "a")
      )
      engine.query("from m where y = 'a'").rows shouldBe IndexedSeq(IndexedSeq("a"))
      engine
        .query("from information_schema.columns where table_name = 'm' select data_type")
        .rows shouldBe IndexedSeq(IndexedSeq("string"))
    }
  }

end WvletEmbedUdfTest
