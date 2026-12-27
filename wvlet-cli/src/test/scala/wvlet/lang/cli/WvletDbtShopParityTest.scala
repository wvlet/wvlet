package wvlet.lang.cli

import wvlet.uni.test.UniTest

/** The shop of `spec/dbt/shop` with the JVM CLI, which builds models in parallel */
class WvletDbtShopParityTest extends UniTest with DbtShopParity:

  override protected def wvlet(args: String*): String = captureStdout {
    WvletMain.main(args.toArray)
  }

  test("should build the rows of dbt on each day with the native models") {
    differences(
      nativeProject(),
      incremental = List("order_payments", "fct_orders", "sessions", "revenue_by_country"),
      warnings = true
    ) shouldBe Nil
  }

end WvletDbtShopParityTest
