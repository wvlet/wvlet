package wvlet.lang.cli

import wvlet.uni.test.UniTest

/** The shop of `spec/dbt/shop` with the sequential builder of the npm and Native `wvlet` */
class DbtShopParityTest extends UniTest with IncrementalBuildSupport with DbtShopParity:

  override protected def wvlet(args: String*): String = runCli(args*)

  test("should build the rows of dbt on each day with the native models") {
    differences(
      nativeProject(),
      incremental = List("order_payments", "fct_orders", "sessions", "revenue_by_country")
    ) shouldBe Nil
  }

  test("should build the rows of dbt on each day with the converted models") {
    differences(importedProject(), missing = Set("customer_history")) shouldBe Nil
  }

end DbtShopParityTest
