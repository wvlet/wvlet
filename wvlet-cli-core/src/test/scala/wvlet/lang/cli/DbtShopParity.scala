package wvlet.lang.cli

import wvlet.lang.dbt.DbtImporter
import wvlet.uni.io.IO
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.test.UniTest

/**
  * Applies three days of inserts, updates, and deletes to the raw tables of `spec/dbt/shop`, builds
  * its models after each day, and compares every model with the rows of `dbt build`
  * (`spec/dbt/shop/expected`, made by `spec/dbt/regen-shop-expected.sh`)
  */
trait DbtShopParity:
  self: UniTest =>

  /** Run a `wvlet` command line and return what it prints */
  protected def wvlet(args: String*): String

  private val spec = "spec/dbt/shop"

  private val columnTypes = Map(
    "id"           -> "int",
    "customer_id"  -> "int",
    "order_id"     -> "int",
    "amount_cents" -> "int",
    "created_at"   -> "timestamp",
    "updated_at"   -> "timestamp",
    "ordered_at"   -> "timestamp",
    "event_time"   -> "timestamp"
  )

  private val views  = List("stg_customers", "stg_orders", "stg_payments", "stg_events")
  private val tables = List(
    "fct_orders",
    "dim_customers",
    "event_sessions",
    "sessions",
    "revenue_by_country"
  )

  // The wvlet engine doesn't store views, so the test adds a table of each one's rows
  private def tableOf(model: String): String =
    if views.contains(model) then
      s"${model}_rows"
    else
      model

  private def addTablesOfViews(dir: IOPath): Unit = IO.writeString(
    dir.resolve("view_rows.wv"),
    views
      .map(v => s"model ${tableOf(v)} with { materialized: 'table' } = {\n  from ${v}\n}\n")
      .mkString("\n")
  )

  private def copy(from: IOPath, to: IOPath): Unit = IO.writeString(to, IO.readString(from))

  /** The native Wvlet models */
  protected def nativeProject(): String =
    val dir  = IO.createTempDirectory(prefix = "dbt-shop")
    val root = s"${spec}/wvlet/"
    IO.list(IOPath.parse(root), ListOptions.default.withRecursive(true))
      .map(_.posixPath)
      .filter(_.matches(".*\\.(wv|csv|json)"))
      .foreach { f =>
        copy(IOPath.parse(f), dir.resolve(f.substring(f.indexOf(root) + root.length)))
      }
    addTablesOfViews(dir)
    dir.path

  /** The converted dbt models, with the ones left as a TODO taken from the native project */
  protected def importedProject(): String =
    val dir    = IO.createTempDirectory(prefix = "dbt-shop-import").resolve("shop")
    val result = DbtImporter.importProject(s"${spec}/dbt")
    result.todos.map(_.file).filter(_.startsWith("models/")) shouldBe
      List("models/customer_history.wv", "models/stg_customers.wv")
    DbtImporter.write(result, dir.path, force = false)
    copy(
      IOPath.parse(s"${spec}/wvlet/models/staging/stg_customers.wv"),
      dir.resolve("models/stg_customers.wv")
    )
    addTablesOfViews(dir)
    dir.path

  private def raw(dir: String): String = s"${dir}/target/lstore/raw"

  /** Apply the changes of a day to the raw tables */
  private def load(dir: String, day: Int): Unit =
    val statements = List("customers", "orders", "payments", "events").flatMap { table =>
      val csv     = s"${IO.currentDirectory.path}/${spec}/days/${day}/${table}.csv"
      val columns = IO
        .readString(csv)
        .linesIterator
        .next()
        .split(",")
        .map(c => columnTypes.get(c).fold(c)(t => s"${c}::${t} as ${c}"))
      val upsert =
        s"from '${csv}'\nselect ${columns.mkString(", ")}\n" + (
          if day == 1 then
            s"save to raw.${table}"
          else
            s"append to raw.${table} on id"
        )
      val deleted = IOPath.parse(s"${spec}/days/${day}/deleted_${table}.csv")
      val delete  =
        Option.when(IO.exists(deleted)) {
          val ids = IO.readString(deleted).linesIterator.drop(1).mkString(", ")
          s"from raw.${table}\nwhere id in (${ids})\ndelete"
        }
      upsert :: delete.toList
    }
    val open =
      if day == 1 then
        s"create database '${raw(dir)}' as raw"
      else
        s"import '${raw(dir)}' as raw"
    wvlet("run", (open :: statements).mkString("\n;\n"))

  end load

  // dbt and Wvlet print decimals with different trailing zeros
  private def rowsOf(csv: String): List[String] =
    val lines =
      csv
        .trim
        .linesIterator
        .map(
          _.split(",", -1)
            .map { v =>
              if v.matches("-?[0-9]+\\.[0-9]+") then
                BigDecimal(v).bigDecimal.stripTrailingZeros.toPlainString
              else
                v
            }
            .mkString(",")
        )
        .toList
    // The header first, then the rows in any order
    lines.take(1) ++ lines.drop(1).sorted

  /** The differences from dbt after each day, as `day <n> <model>` and the rows */
  protected def differences(dir: String): List[String] =
    for
      day <- List(1, 2, 3)
      _ = load(dir, day)
      _ = wvlet("build", "-w", dir)
      model <- views ++ tables
      actual = wvlet(
        "run",
        "--format",
        "csv",
        s"import '${dir}/target/lstore/main' as built\n;\nfrom built.${tableOf(model)}"
      )
      expected = rowsOf(IO.readString(s"${spec}/expected/day${day}/${model}.csv"))
      if rowsOf(actual) != expected
    yield s"day ${day} ${model}:\n${rowsOf(actual).mkString("\n")}\ndbt:\n${expected.mkString(
        "\n"
      )}"

end DbtShopParity
