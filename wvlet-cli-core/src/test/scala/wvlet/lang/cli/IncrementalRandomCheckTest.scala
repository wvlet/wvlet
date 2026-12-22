package wvlet.lang.cli

import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * Applies random changes to the sources of the incremental models in `spec/incremental/` and,
  * after every step, compares each model's table with a full rebuild of the same models over the
  * same sources (Enzyme's randomized check)
  */
class IncrementalRandomCheckTest extends UniTest with IncrementalBuildSupport:

  private val modelsFile = "spec/incremental/models.wv"
  private val sources    = Set("rc_orders", "rc_customers")
  // The models without a delta rule, which other models read
  private val rebuilt = Set("rc_largest")
  private val seeds   = Seq(1L, 2L, 3L)
  private val steps   = 8

  // Epoch microseconds of a day of January 2026 (2026-01-01 is epoch day 20454)
  private def day(d: Int): Long = (20453L + d) * 86400L * 1000000L

  private def models: List[String] = IO
    .readString(modelsFile)
    .linesIterator
    .collect {
      case l if l.startsWith("model ") =>
        l.split(" ")(1)
    }
    .toList
    .filterNot(sources)

  // The rows of models as sorted lines, so the comparison ignores row order
  private def rowsOf(dir: String, models: List[String]): List[String] =
    runOn(dir, models.map(m => s"from d.main.${m}").mkString("\n;\n")).linesIterator.toList.sorted

  /**
    * A random change to a source, as statements on its database: its kind and the statements.
    * `lastId` is the largest order id so far, and `nextId` and `nextCustomer` give new ones. Some
    * orders name customers that come later
    */
  private def change(
      r: Random,
      lastId: Long,
      nextId: () => Long,
      nextCustomer: () => Int
  ): (String, String) =
    def value[A](xs: A*): A     = xs(r.nextInt(xs.size))
    def order(id: Long): String =
      s"[${id}, ${value("10", "20", "30", "40", "50", "60", "null")}, ${value(
          "'a'",
          "'b'",
          "'c'",
          "null"
        )}, ${r.nextInt(150)}, '2026-01-${f"${1 + r.nextInt(20)}%02d"}']"
    def append(rows: Seq[String]): String =
      s"""from [${rows.mkString(", ")}] as t(id, customer, kind, amount, s)
         |select id::long as id, customer, kind, amount, s::date as day
         |append to d.main.rc_orders""".stripMargin
    val existing = 1 + r.nextInt(lastId.toInt)
    r.nextInt(9) match
      case 0 | 1 =>
        "append" -> append(Seq.fill(1 + r.nextInt(4))(order(nextId())))
      case 2 =>
        "delete" -> s"from d.main.rc_orders\nwhere id = ${existing}\ndelete"
      case 3 =>
        "update" ->
          s"from d.main.rc_orders\nwhere id = ${existing}\ndelete\n;\n${append(
              Seq(order(existing))
            )}"
      case 4 =>
        "compact" -> "call d.rewrite_files('rc_orders')"
      case 5 =>
        "replace" ->
          s"from d.main.rc_orders\nwhere id % 5 != ${r.nextInt(5)}\nsave to d.main.rc_orders"
      case 6 =>
        "customer" -> s"""from d.main.rc_customers
             |where customer = ${value(10, 20, 30, 40)}
             |delete
             |;
             |from [[${value(10, 20, 30, 40)}, ${value("'east'", "'west'")}]] as t(customer, region)
             |append to d.main.rc_customers""".stripMargin
      case 7 =>
        "new customer" ->
          s"from [[${nextCustomer()}, 'west']] as t(customer, region)\nappend to d.main.rc_customers"
      case _ =>
        "compact customers" -> "call d.rewrite_files('rc_customers')"

  end change

  test("keep every incremental model equal to a full rebuild under random source changes") {
    val names = models
    // Each model's last action other than a refresh of changed rows, until it has one
    val unapplied = collection.mutable.Map.from(models.map(_ -> "never built"))
    seeds.foreach { seed =>
      val r          = Random(seed)
      val (inc, ref) = (project(IO.readString(modelsFile)), project(IO.readString(modelsFile)))
      var at         = day(6)
      // Both builds start from the same sources
      List(inc, ref).foreach(dir => build(dir, at = Some(at)))
      var id             = 5L
      val log            = List.newBuilder[String]
      val actions        = List.newBuilder[String]
      def nextId(): Long =
        id += 1
        id
      var customer            = 40
      def nextCustomer(): Int =
        customer += 10
        customer
      (1 to steps).foreach { step =>
        val (kind, statements) = change(r, id, () => nextId(), () => nextCustomer())
        log += kind
        List(inc, ref).foreach(runOn(_, statements))
        at += day(r.nextInt(3)) - day(0)
        val result = build(inc, names, at = Some(at))
        build(ref, names, fullRefresh = true, at = Some(at))
        names.foreach { m =>
          result
            .stageResult(m)
            .flatMap(_.action)
            .foreach { a =>
              actions += a
              if a.startsWith("incremental") && !a.contains("(0 changes)") then
                unapplied -= m
              else if unapplied.contains(m) then
                unapplied(m) = a
            }
        }
        if rowsOf(inc, names) != rowsOf(ref, names) then
          val m = names.find(m => rowsOf(inc, List(m)) != rowsOf(ref, List(m))).getOrElse("?")
          fail(
            s"seed ${seed}, step ${step} (${log.result().mkString(", ")}): ${m} " +
              s"(${result.stageResult(m).flatMap(_.action).getOrElse("?")}) differs from a " +
              s"full rebuild\nincremental:\n${rowsOf(inc, List(m)).mkString("\n")}\n" +
              s"rebuild:\n${rowsOf(ref, List(m)).mkString("\n")}"
          )
      }
      // The steps exercise the delta rules, not only rebuilds and compactions
      actions.result().count(a => a.startsWith("incremental") && !a.contains("(0 changes)")) >
        names.size shouldBe true
    }
    // A model that only ever rebuilds would match a full rebuild without testing its delta rule
    unapplied.keySet.toSet shouldBe rebuilt
  }

end IncrementalRandomCheckTest
