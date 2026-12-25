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

  private val views = List("stg_customers", "stg_orders", "stg_payments", "stg_events")

  // CSV prints NULL as an empty string, so these columns are compared with their NULLs marked
  private val textColumns = Set(
    "email",
    "full_name",
    "country",
    "country_code",
    "region",
    "status",
    "method",
    "page"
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
      List("models/stg_customers.wv")
    DbtImporter.write(result, dir.path, force = false)
    for file <- List("keys.wv", "staging/stg_customers.wv") do
      val source = IOPath.parse(s"${spec}/wvlet/models/${file}")
      copy(source, dir.resolve(s"models/${source.fileName}"))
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

  private def expected(day: Int): List[(String, String)] =
    IO.list(IOPath.parse(s"${spec}/expected/day${day}"), ListOptions.default)
      .map(f => f.fileName.stripSuffix(".csv") -> IO.readString(f))
      .sortBy(_._1)
      .toList

  private def markNulls(csv: String): String =
    val lines  = csv.trim.linesIterator.toList
    val isText = lines.head.split(",").map(textColumns)
    val rows   = lines
      .tail
      .map(
        _.split(",", -1)
          .zip(isText)
          .map { (v, text) =>
            if text && v.isEmpty then
              "NULL"
            else
              v
          }
          .mkString(",")
      )
    (lines.head :: rows).mkString("\n")

  // The number of failing rows of each data test that only warned in dbt
  private def dbtWarnings(day: Int): List[Int] =
    IO.readString(s"${spec}/expected/tests.csv")
      .linesIterator
      .map(_.split(","))
      .collect {
        case Array(d, _, "warn", rows) if d == day.toString =>
          rows.toInt
      }
      .toList
      .sorted

  /**
    * The differences from dbt after each day, as `day <n> <model>` and the rows, and the models of
    * `incremental` that a later day rebuilt in full. With `warnings`, the build's data tests must
    * warn about as many rows as dbt's. A failed test fails the build
    */
  protected def differences(
      dir: String,
      incremental: List[String] = Nil,
      warnings: Boolean = false
  ): List[String] = List(1, 2, 3).flatMap { day =>
    load(dir, day)
    val build = wvlet("build", "-w", dir)
    val full  = incremental
      .filter(m => day > 1 && !s"stage ${m}: .*, incremental \\(".r.unanchored.matches(build))
      .map(m => s"day ${day} ${m} wasn't refreshed incrementally:\n${build}")
    val warned =
      "success, warning: ([0-9]+) was not equal to 0"
        .r
        .findAllMatchIn(build)
        .map(_.group(1).toInt)
        .toList
        .sorted
    if warnings then
      warned shouldBe dbtWarnings(day)
    val models = expected(day)
    models.size shouldBe 10
    val rows = models.flatMap { (model, csv) =>
      val columns = csv
        .linesIterator
        .next()
        .split(",")
        .map { c =>
          if model == "customer_history" && c == "valid_to" then
            // The history of a deleted customer ends at the time of the build, after the last day
            "if valid_to > '2026-02-04 00:00:00'::timestamp then 'build time' else valid_to::string as valid_to"
          else if textColumns(c) then
            s"if ${c} is null then 'NULL' else ${c} as ${c}"
          else
            c
        }
      val actual = DbtRows.normalize(
        wvlet(
          "run",
          "--format",
          "csv",
          s"import '${dir}/target/lstore/main' as built\n;\nfrom built.${tableOf(
              model
            )}\nselect ${columns.mkString(", ")}"
        )
      )
      val dbt = DbtRows.normalize(markNulls(csv))
      Option.when(actual != dbt)(
        s"day ${day} ${model}:\n${actual.mkString("\n")}\ndbt:\n${dbt.mkString("\n")}"
      )
    }
    full ++ rows
  }

end DbtShopParity
