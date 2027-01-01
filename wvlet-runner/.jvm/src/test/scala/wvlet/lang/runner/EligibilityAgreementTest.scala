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
package wvlet.lang.runner

import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.dispatch.EngineEligibility
import wvlet.lang.model.DataType
import wvlet.lang.runner.connector.trino.TestTrinoServer
import wvlet.uni.test.TestTag.Integration
import wvlet.uni.test.UniTest

/**
  * Generates queries, and runs those that [[EngineEligibility]] lets move on both engines, over
  * rows with NULLs, empty text, characters outside the basic plane, and the largest numbers. A
  * query that gives other rows, or fails on one engine only, is a wrong answer of the check
  */
class EligibilityAgreementTest extends UniTest:
  import EligibilityAgreementTest.*
  import EngineAgreement.*

  private val seed: Int  = sys.env.get("WVLET_ELIGIBILITY_SEED").map(_.toInt).getOrElse(1)
  private val count: Int = sys.env.get("WVLET_ELIGIBILITY_QUERIES").map(_.toInt).getOrElse(3000)

  private val sessionCount: Int = 6

  private def shared(c: ConnectorConfig) = c.withProperty(EngineEligibility.SharedTables, "test")

  /** Whether the check lets the query move from one of the engines to the other */
  private def isEligible(q: Generated, from: ConnectorConfig, to: ConnectorConfig): Boolean =
    val dbType = DBType.fromString(from.`type`)
    val c      = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    c.setDefaultCatalog(catalogOf(from.catalog.getOrElse(from.name), dbType))
    c.setDefaultSchema("s")
    val unit =
      if q.isSQL then
        CompilationUnit.fromSqlString(q.text)
      else
        CompilationUnit.fromWvletString(q.text)
    try
      val result = c.compileSingleUnit(unit)
      !result.hasFailures &&
      EngineEligibility
        .of(unit, shared(from).copy(schema = Some("s")), Seq(shared(to).copy(schema = Some("s"))))(
          using result.context
        )
        .forall(_.isEligible)
    catch
      // Any other error is a fault of the check, which a server would report
      case _: WvletLangException =>
        false

  private def catalogOf(name: String, dbType: DBType): InMemoryCatalog =
    val c = InMemoryCatalog(name, Nil, dbType)
    c.createSchema(Catalog.TableSchema(Some(name), "s"), Catalog.CreateMode.FAIL_IF_EXISTS)
    tables.foreach { t =>
      c.createTable(
        Catalog.TableDef(
          TableName(Some(name), Some("s"), t.name),
          t.columns.map((n, tpe) => Catalog.TableColumn(n, DataType.parse(tpe)))
        ),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
    }
    c

  private def createTables(e: Engine, c: ConnectorConfig): Unit =
    val statements = createSchema(c) ++ tables.flatMap(t => createTable(t, c.`type`))
    if c.`type` == "wvlet" then
      statements.foreach { q =>
        e.run(q) match
          case Left(error) if error != "no rows" =>
            fail(s"${error}: ${q}")
          case _ =>
      }
    else
      e.execute(statements)

  /** Compares the rows of the queries that may move between the engines, in either direction */
  private def compare(a: ConnectorConfig, b: ConnectorConfig, queries: Int): Unit =
    // Hive takes a second or more for most queries, so several connections share them
    val sessions =
      List.fill(sessionCount)(
        List(a, b).map(c => c -> Engine(profileOf(c), path = "target/eligibility/work"))
      )
    val name     = s"${a.name}-${b.name}"
    val generate = QueryGenerator(seed)
    try
      sessions.head.foreach((c, e) => createTables(e, c))
      // Each session of the Wvlet engine has its own tables
      sessions.tail.flatten.filter(_._1.`type` == "wvlet").foreach((c, e) => createTables(e, c))
      val all     = Iterator.continually(generate.next()).take(queries).toList.distinct
      val allowed = all.filter(q => isEligible(q, a, b) || isEligible(q, b, a))
      val results =
        inParallel(allowed, sessions) { (q, engines) =>
          val List(x, y) = engines.map((_, e) => e.run(q.text, q.isSQL)): @unchecked
          (q, x, y)
        }
      val wrong = results.filter {
        case (_, Left(_), Left(_)) =>
          false
        case (q, x, y) =>
          rowsOf(q, x) != rowsOf(q, y)
      }
      wrong
        .take(40)
        .foreach((q, x, y) =>
          warn(s"${q.text}\n  ${a.name}: ${text(x).take(400)}\n  ${b.name}: ${text(y).take(400)}")
        )
      val failed = results.count((_, x, y) => x.isLeft && y.isLeft)
      write(
        s"target/eligibility/${name}.txt",
        wrong.map((q, x, y) =>
          s"${q.text}\n  ${a.name}: ${text(x).take(600)}\n  ${b.name}: ${text(y).take(600)}"
        )
      )
      write(
        s"target/eligibility/${name}-failed.txt",
        results.collect { case (q, Left(e), Left(_)) =>
          s"${q.text}\n  ${e}"
        }
      )
      info(
        s"${name}, seed ${seed}: of ${all.size} queries ${allowed
            .size} may move. ${failed} fail on " + s"both engines, and ${wrong.size} differ"
      )
      wrong.map { (q, x, y) =>
        val reason = List(a.name -> x, b.name -> y)
          .collectFirst { case (engine, Left(error)) =>
            s"${engine} failed: ${error}"
          }
          .getOrElse("other rows")
        s"${q.text}: ${reason}"
      } shouldBe Nil
      // Otherwise the queries that run prove little
      (allowed.size - failed) * 20 > all.size shouldBe true
    finally
      sessions.flatten.foreach(_._2.close())
    end try

  end compare

  /** Runs each query in the first free session, in the order of the queries */
  private def inParallel[A, S, B](queries: List[A], sessions: List[S])(run: (A, S) => B): List[B] =
    val results = java.util.concurrent.ConcurrentHashMap[Int, B]()
    val next    = java.util.concurrent.atomic.AtomicInteger()
    val todo    = queries.toIndexedSeq
    val threads = sessions.map { s =>
      Thread(() =>
        Iterator
          .continually(next.getAndIncrement())
          .takeWhile(_ < todo.size)
          .foreach(i => results.put(i, run(todo(i), s)))
      )
    }
    threads.foreach(_.start())
    threads.foreach(_.join())
    // A thread that dies leaves a query without a result
    results.size shouldBe todo.size
    todo.indices.map(results.get).toList

  private def rowsOf(q: Generated, r: Either[String, Seq[Seq[Any]]]): Any =
    r match
      case Left(_) =>
        "failed"
      case Right(rows) =>
        val values = rows.map(_.map(v => exact(v)))
        if q.isOrdered then
          values.toList
        else
          values.groupMapReduce(_.toList)(_ => 1)(_ + _)

  private def exact(v: Any): Any =
    v match
      case null =>
        null
      case n: (Byte | Short | Int | Long | java.math.BigDecimal | BigDecimal | BigInt) =>
        number(n.toString)
      case s: String if s.matches("-?[0-9]+([.][0-9]+)?") =>
        number(s)
      case other =>
        other.toString

  private def number(s: String): String = java.math.BigDecimal(s).stripTrailingZeros.toPlainString

  private val wvlet = ConnectorConfig(name = "wvlet", `type` = "wvlet")

  private def withTrino(f: ConnectorConfig => Unit): Unit =
    val server = TestTrinoServer().withMemoryPlugin
    try f(
        ConnectorConfig(
          name = "trino",
          `type` = "trino",
          user = Some("test"),
          password = Some(""),
          host = Some(server.address),
          catalog = Some("memory"),
          schema = Some("main"),
          properties = Map("useSSL" -> false)
        )
      )
    finally server.close()

  test("should give the Wvlet engine the rows with edge cases") {
    val e = Engine(profileOf(wvlet), path = "target/eligibility/work")
    try
      createTables(e, wvlet)
      tables.foreach(t => e.run(s"from ${t.name}").map(_.size) shouldBe Right(t.rows.size))
    finally
      e.close()
  }

  test(
    "should let queries move between Trino and the Wvlet engine only with the same rows",
    Integration
  ) {
    withTrino(compare(_, wvlet, count))
  }

  test("should let queries move between Hive and Trino only with the same rows", Integration) {
    if HiveTestEnv.address.isEmpty then
      skip(HiveTestEnv.missingMessage)
    withTrino(compare(_, HiveTestEnv.connectorConfig, count / 10))
  }

  test(
    "should let queries move between Hive and the Wvlet engine only with the same rows",
    Integration
  ) {
    if HiveTestEnv.address.isEmpty then
      skip(HiveTestEnv.missingMessage)
    compare(wvlet, HiveTestEnv.connectorConfig, count / 10)
  }

end EligibilityAgreementTest

object EligibilityAgreementTest:

  /** @param isOrdered whether the query says the order of all its rows */
  case class Generated(text: String, isSQL: Boolean, isOrdered: Boolean)

  case class Table(name: String, columns: Seq[(String, String)], rows: Seq[Seq[String]])

  private val emoji = String(Character.toChars(0x1f600))
  private val wide  = String(Character.toChars(0xff01))

  val tables: List[Table] = List(
    Table(
      "t",
      Seq(
        "id" -> "long",
        "n"  -> "int",
        "v"  -> "string",
        "a"  -> "decimal(15,2)",
        "d"  -> "date",
        "b"  -> "boolean"
      ),
      Seq(
        Seq("1", "1", "'a'", "1.50", "date '2024-02-29'", "true"),
        Seq("2", "2", "'A'", "-1.50", "date '2023-12-31'", "false"),
        Seq("2", "2", "'a '", "0.00", "date '2024-01-01'", "true"),
        Seq("3", "null", "''", "null", "null", "null"),
        Seq("null", "0", "null", "2.00", "date '1583-01-01'", "false"),
        Seq("0", "-1", "'a_b%'", "9999999999999.99", "date '9999-12-31'", "true"),
        Seq("-7", "2147483647", s"'${emoji}a'", "-9999999999999.99", "date '1969-12-31'", "null"),
        Seq(
          "9223372036854775807",
          "-2147483648",
          s"'${wide}'",
          "0.01",
          "date '2000-02-29'",
          "true"
        ),
        Seq("null", "null", "null", "null", "null", "null")
      )
    ),
    Table(
      "u",
      Seq("uid" -> "long", "m" -> "int", "w" -> "string", "e" -> "date"),
      Seq(
        Seq("1", "10", "'a'", "date '2024-02-29'"),
        Seq("2", "null", "'b'", "date '2024-03-01'"),
        Seq("2", "3", "null", "null"),
        Seq("null", "3", "''", "date '2023-12-31'"),
        Seq("5", "2147483647", "'\u00e9t\u00e9'", "date '1970-01-01'")
      )
    ),
    // Digits that an engine may cut when a result has more than 38
    Table(
      "p",
      Seq(
        "pid" -> "int",
        "g"   -> "decimal(27,2)",
        "f"   -> "decimal(8,6)",
        "h"   -> "decimal(32,3)",
        "r"   -> "decimal(20,18)"
      ),
      Seq(
        Seq("1", "1234567890123456789012345.67", "0.000001", "1.001", "0.123456789012345678"),
        Seq(
          "2",
          "-0.01",
          "-99.999999",
          "12345678901234567890123456789.123",
          "-0.000000000000000001"
        ),
        Seq("2", "0.00", "0.000000", "-0.001", "99.999999999999999999"),
        Seq("null", "null", "null", "null", "null"),
        Seq("0", "9999999999999999999999999.99", "1.500000", "0.500", "0.000000000000000000")
      )
    ),
    Table("z", Seq("zid" -> "long", "zv" -> "string"), Nil)
  )

  /** The schema of the profile, which only Trino lacks */
  def createSchema(c: ConnectorConfig): List[String] =
    if c.`type` == "trino" then
      List(s"create schema if not exists ${c.catalog.get}.${c.schema.get}")
    else
      Nil

  def createTable(t: Table, engine: String): List[String] =
    val columns = t
      .columns
      .map { (n, tpe) =>
        val sqlType =
          tpe match
            case "long" =>
              "bigint"
            case "string" if engine != "hive" =>
              "varchar"
            case other =>
              other
        s"${n} ${sqlType}"
      }
      .mkString(", ")
    if engine == "wvlet" then
      // An empty table gets the types of its columns from a row that is dropped again
      val rows =
        if t.rows.isEmpty then
          Seq(t.columns.map(_ => "null"))
        else
          t.rows
      val lists = rows
        .map(_.map(_.replaceFirst("^date ('.*')$", "$1:date")).mkString("[", ", ", "]"))
        .mkString("[", ", ", "]")
      val casts = t
        .columns
        .map((n, tpe) => s"cast(${n} as ${tpe.replace('(', '[').replace(')', ']')}) as ${n}")
        .mkString(", ")
      val none =
        if t.rows.isEmpty then
          " where false"
        else
          ""
      List(
        s"from ${lists} as r(${t.columns.map(_._1).mkString(", ")})${none} select ${casts} " +
          s"save to ${t.name}"
      )
    else
      val rows = t.rows.map(_.mkString("(", ", ", ")")).mkString(", ")
      List(s"drop table if exists ${t.name}", s"create table ${t.name} (${columns})") ++
        Option.when(t.rows.nonEmpty)(s"insert into ${t.name} values ${rows}")

  end createTable

  /** The same queries for the same seed. Many of them are ones that the check must refuse */
  class QueryGenerator(seed: Int):
    private val random = scala.util.Random(seed)

    private case class Column(name: String, kind: String)

    private def pick[A](xs: A*): A         = xs(random.nextInt(xs.size))
    private def chance(p: Double): Boolean = random.nextDouble() < p

    def next(): Generated =
      if chance(0.08) then
        selfJoin(chance(0.5))
      else if chance(0.08) then
        setOperation(chance(0.5))
      else if chance(0.35) then
        sql()
      else
        flow()

    private def columnsOf(t: String): List[Column] =
      tables
        .find(_.name == t)
        .get
        .columns
        .map((n, tpe) =>
          Column(
            n,
            tpe match
              case "long" | "int" =>
                "whole"
              case d if d.startsWith("decimal") =>
                "decimal"
              case other =>
                other
          )
        )
        .toList

    private def column(cs: List[Column], kinds: String*): Option[String] =
      val found = cs.filter(c => kinds.contains(c.kind))
      Option.when(found.nonEmpty)(pick(found*).name)

    private def value(cs: List[Column], kind: String, depth: Int, isSQL: Boolean): String =
      def nested(k: String) = value(cs, k, depth - 1, isSQL)
      def literal: String   =
        kind match
          case "whole" =>
            pick("0", "1", "2", "-1", "10", "2147483647", "3000000000")
          case "decimal" =>
            pick("0.5", "1.50", "0.0", "10.25")
          case "string" =>
            pick("'a'", "''", "'A'", "'a '", s"'${emoji}a'", s"'${wide}'", "'10'")
          case "date" =>
            val d = pick("2024-02-29", "2023-12-31", "1583-01-01", "9999-12-31")
            if isSQL then
              s"date '${d}'"
            else
              s"'${d}':date"
          case _ =>
            pick("true", "false")
      def call(f: String, of: String): String =
        if isSQL then
          s"${f}(${of})"
        else
          s"${of}.${f}"
      val leaf = column(cs, kind).filter(_ => chance(0.8)).getOrElse(literal)
      if depth <= 0 then
        leaf
      else
        random.nextInt(10) match
          case 0 | 1 if kind == "whole" || kind == "decimal" =>
            s"(${nested(kind)} ${pick("+", "-", "*", "*", "/", "%")} ${nested(
                pick("whole", kind)
              )})"
          case 2 =>
            s"(case when ${condition(cs, depth - 1, isSQL)} then ${nested(kind)}" +
              s"${pick("", s" else ${nested(kind)}")} end)"
          case 3 if kind == "whole" =>
            column(cs, "string").fold(leaf)(call("length", _))
          case 4 if kind == "whole" =>
            column(cs, "date").fold(leaf)(call(pick("year", "month", "day", "quarter"), _))
          case 5 if kind == "whole" && !isSQL =>
            column(cs, "date").fold(leaf)(c => s"${c}.diff_days(${nested("date")})")
          case _ =>
            leaf

    end value

    private def condition(cs: List[Column], depth: Int, isSQL: Boolean): String =
      def compared: String =
        val kind = pick("whole", "whole", "decimal", "string", "date")
        // Now and then of another type
        val other =
          if chance(0.08) then
            pick("whole", "string", "date")
          else
            kind
        val x = value(cs, kind, depth, isSQL)
        random.nextInt(8) match
          case 0 =>
            s"${x} between ${value(Nil, other, 0, isSQL)} and ${value(Nil, kind, 0, isSQL)}"
          case 1 =>
            s"${x} in (${value(Nil, other, 0, isSQL)}, ${value(Nil, kind, 0, isSQL)})"
          case 2 =>
            s"${x} is ${pick("", "not ")}null"
          case 3 =>
            val c = column(cs, "string").getOrElse("'a'")
            s"${c} like ${pick("'a%'", "'%a%'", "'_'", "'a_b%'", "''", "'%'", s"'${emoji}_'")}"
          case 4 if !isSQL =>
            val c = column(cs, "string").getOrElse("'a'")
            s"${c}.starts_with(${pick("'a'", "''", "'A'")})"
          case _ =>
            s"${x} ${pick("=", "!=", "<", "<=", ">", ">=")} ${value(cs, other, depth, isSQL)}"
      random.nextInt(7) match
        case 0 =>
          s"(${condition(cs, depth - 1, isSQL)} ${pick("and", "or")} ${compared})"
        case 1 =>
          s"not (${compared})"
        case 2 =>
          column(cs, "boolean").getOrElse(compared)
        case 3 if chance(0.1) =>
          column(cs, "whole").getOrElse(compared)
        case _ =>
          compared

    end condition

    /** A condition with a subquery over another table, which often reads the row around it */
    private def subQuery(cs: List[Column], isSQL: Boolean): String =
      val (table, key, others) = pick(
        ("u", "uid", List("m", "w", "e")),
        ("u", "m", List("uid", "w", "e")),
        ("z", "zid", List("zv")),
        ("p", "pid", List("f"))
      )
      val x      = column(cs, "whole").getOrElse(pick(cs*).name)
      val y      = pick(cs*).name
      val other  = pick(others*)
      val joined = s"${key} ${pick("=", "=", "=", "=", "<")} ${x}"
      val nested =
        if isSQL then
          s" and ${key} in (select id from t)"
        else
          s" and ${key} in (from t select id)"
      val residual = pick("", "", s" and ${other} != ${y}", s" and ${other} is not null", nested)
      val where    = pick(s" where ${joined}${residual}", s" where ${joined}${residual}", "")
      def query(item: String): String =
        if isSQL then
          s"(select ${item} from ${table}${where})"
        else
          s"{ from ${table}${where} select ${item} }"
      def call(f: String): String =
        if isSQL then
          s"${f}(${other})"
        else
          s"${other}.${f}"
      random.nextInt(4) match
        case 0 =>
          s"${pick("", "not ")}exists ${query("*")}"
        case 1 =>
          if isSQL then
            s"${x} not in (select ${key} from ${table})"
          else
            s"${x}.not_in(from ${table} select ${key})"
        case 2 =>
          s"${y} ${pick("=", "!=", "=")} ${query(call(pick("min", "max")))}"
        case _ =>
          s"${x} ${pick("<", ">=")} ${query(call(pick("count", "min", "max", "sum")))}"

    end subQuery

    /** An aggregate and the kind of its result. The input is a column or an expression */
    private def aggregate(cs: List[Column], isSQL: Boolean): (String, String) =
      val c      = pick(cs*)
      val number =
        val kind = pick("whole", "decimal")
        if chance(0.3) then
          Column(s"(${value(cs, kind, 2, isSQL)})", kind)
        else
          column(cs, kind).fold(c)(Column(_, kind))
      def call(f: String, of: String): String =
        if isSQL then
          s"${f}(${of})"
        else
          s"${of}.${f}"
      random.nextInt(6) match
        case 0 =>
          (
            if isSQL then
              "count(*)"
            else
              "_.count"
            ,
            "whole"
          )
        case 1 =>
          (call("count", c.name), "whole")
        case 2 if isSQL =>
          (s"count(distinct ${c.name})", "whole")
        case 2 =>
          (s"${c.name}.count_distinct", "whole")
        case 3 | 4 if chance(0.5) =>
          (call(pick("min", "max"), c.name), c.kind)
        case _ =>
          (call("sum", number.name), number.kind)

    end aggregate

    private def someColumns(cs: List[Column]): List[Column] = random
      .shuffle(cs)
      .take(1 + random.nextInt(3))

    private def source(isSQL: Boolean): (String, List[Column]) =
      val one = pick("t", "t", "t", "u", "u", "p", "z")
      if chance(0.3) then
        val kind = pick("join", "left join", "right join", "full join")
        val on   = pick("t.id = u.uid", "t.v = u.w", "t.d = u.e", "t.id < u.uid", "t.n = u.uid")
        (s"t ${kind} u on ${on}", columnsOf("t") ++ columnsOf("u"))
      else
        (one, columnsOf(one))

    /** A select over a table joined with itself, whose columns share their names */
    private def selfJoin(isSQL: Boolean): Generated =
      val table = pick("t", "u")
      val cs    = columnsOf(table)
      val all   = List("a", "b").flatMap(t => cs.map(c => Column(s"${t}.${c.name}", c.kind)))
      val on    = cs.find(_.kind == "whole").get.name
      val from  =
        s"from ${table} as a ${pick("join", "left join")} ${table} as b on a.${on} = b.${on}"
      val where =
        if chance(0.5) then
          s" where ${condition(all, 0, isSQL)}"
        else
          ""
      val x = pick(all*).name
      val y = pick(all*).name
      if isSQL then
        Generated(s"select ${x} as x, ${y} as y ${from}${where}", isSQL = true, isOrdered = false)
      else if chance(0.5) then
        Generated(s"${from}${where} select ${x} as x, ${y} as y", isSQL = false, isOrdered = false)
      else
        Generated(
          s"${from}${where} group by ${x} agg ${y}.${pick("count", "min", "max")} as n",
          isSQL = false,
          isOrdered = false
        )

    end selfJoin

    /** Both sides have the columns `x` and `y`, mostly of the same types */
    private def setOperation(isSQL: Boolean): Generated =
      val op    = pick("all", "all", "intersect", "except")
      val kinds = List(pick("whole", "decimal", "string", "date"), pick("whole", "string"))
      def side(table: String) =
        val cs    = columnsOf(table)
        val x     = column(cs, kinds.head).getOrElse(cs.head.name)
        val y     = column(cs, kinds.last).getOrElse(cs.head.name)
        val items = s"${x} as x, ${y} as y"
        val where =
          if chance(0.4) then
            s" where ${condition(cs, 1, isSQL)}"
          else
            ""
        if isSQL then
          s"select ${items} from ${table}${where}"
        else
          s"from ${table}${where} select ${items}"
      val left  = side("t")
      val right = side(pick("t", "t", "u"))
      if isSQL then
        val word =
          if op == "all" then
            "union all"
          else
            op
        Generated(s"${left} ${word} ${right}", isSQL = true, isOrdered = false)
      else
        val word =
          if op == "all" then
            "concat"
          else
            op
        val rest = pick("", " group by x agg _.count as n", " where y is not null")
        Generated(s"from { ${left} ${word} { ${right} } }${rest}", isSQL = false, isOrdered = false)

    end setOperation

    private def flow(): Generated =
      val (from, columns) = source(false)
      var cs              = columns
      var ordered         = false
      val q               = StringBuilder(s"from ${from}")
      (0 until 1 + random.nextInt(4)).foreach { i =>
        val x = s"x${i}"
        random.nextInt(9) match
          case 0 | 1 =>
            q ++= s" where ${condition(cs, 1, false)}"
          case 2 =>
            val kept = someColumns(cs)
            val kind = pick("whole", "decimal", "string", "date")
            // Now and then under the name of a column
            val name =
              if chance(0.15) then
                pick(cs*).name
              else
                x
            q ++=
              s" select ${kept.map(_.name).mkString(", ")}, ${value(cs, kind, 2, false)} as ${name}"
            cs = kept.filterNot(_.name == name) :+ Column(name, kind)
            ordered = false
          case 3 =>
            q ++= s" add ${value(cs, "whole", 2, false)} as ${x}"
            cs = cs :+ Column(x, "whole")
          case 4 =>
            val c = pick(cs*)
            q ++= s" exclude ${c.name}"
            if cs.size > 1 then
              cs = cs.filterNot(_ == c)
          case 5 =>
            val c = pick(cs*)
            q ++= s" rename ${c.name} as ${x}"
            cs = cs.map(o =>
              if o == c then
                Column(x, c.kind)
              else
                o
            )
          case 6 =>
            val key          = pick(cs*)
            val (call, kind) = aggregate(cs, false)
            // Now and then under the name of a column
            val name =
              if chance(0.15) then
                pick(cs*).name
              else
                x
            if chance(0.7) && name != key.name then
              q ++= s" group by ${key.name} agg ${call} as ${name}"
              cs = List(key, Column(name, kind))
            else
              q ++= s" agg ${call} as ${name}"
              cs = List(Column(name, kind))
            ordered = false
            // The key alone orders the groups
            if cs.size == 2 && chance(0.3) then
              q ++= s" order by ${key.name}${pick("", " desc")} limit ${1 + random.nextInt(4)}"
              ordered = true
            else if cs.size == 1 && chance(0.2) then
              q ++= pick(s" order by ${call} limit 1", " limit 1")
          case 7 =>
            if chance(0.5) then
              q ++= " dedup"
              ordered = false
            else if chance(0.6) then
              q ++= s" where ${subQuery(cs, false)}"
            else
              q ++= s" where ${pick(cs*).name} in (from u select ${pick("uid", "m", "w")})"
          case _ =>
            val keys = random.shuffle(cs.map(_.name))
            q ++= s" order by ${keys.map(k => s"${k}${pick("", " desc")}").mkString(", ")}"
            ordered = true
            if chance(0.6) then
              q ++= s" limit ${1 + random.nextInt(4)}"
        end match
      }
      Generated(q.toString, isSQL = false, isOrdered = ordered)

    end flow

    private def sql(): Generated =
      val (from, cs) = source(true)
      val where      =
        if chance(0.2) then
          s" where ${subQuery(cs, true)}"
        else if chance(0.5) then
          s" where ${condition(cs, 1, true)}"
        else
          ""
      if chance(0.4) then
        val key    = pick(cs*).name
        val having =
          if chance(0.3) then
            s" having ${pick("count(*) > 1", s"${key} is not null")}"
          else
            ""
        val order =
          if chance(0.4) then
            s" order by ${pick(key, "x")}${pick("", " desc")} nulls last limit 2"
          else
            ""
        Generated(
          s"select ${key}, ${aggregate(cs, true)
              ._1} as x from ${from}${where} group by ${key}${having}${order}",
          isSQL = true,
          isOrdered = order.nonEmpty
        )
      else
        val kept  = someColumns(cs).map(_.name)
        val kind  = pick("whole", "decimal", "string", "date")
        val items = kept.mkString(", ") + s", ${value(cs, kind, 2, true)} as x"
        val sorts = chance(0.4)
        val order =
          if sorts then
            (kept :+ "x")
              .map(k => s"${k}${pick("", " desc")} nulls last")
              .mkString(" order by ", ", ", "") + pick("", " limit 2")
          else
            ""
        Generated(
          s"select ${pick("", "distinct ")}${items} from ${from}${where}${order}",
          isSQL = true,
          isOrdered = sorts
        )
      end if

    end sql

  end QueryGenerator

end EligibilityAgreementTest
