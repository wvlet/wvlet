package wvlet.lang.runner.connector

import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.hive.HiveConfig
import wvlet.lang.connector.hive.HiveConnector
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.lang.connector.trino.TrinoConnector
import wvlet.uni.test.UniTest

class SourceTableStagingTest extends UniTest:

  private val table = List("lake", "sales", "orders")

  test("should name a table with its catalog, unless the engine has no names for catalogs") {
    val hive  = HiveConnector(HiveConfig("localhost"), WorkEnv())
    val trino = TrinoConnector(TrinoConfig("lake", "sales", "localhost:1"), WorkEnv())
    SourceTableStaging.selectAll(hive, table) shouldBe "select * from `sales`.`orders`"
    SourceTableStaging.selectAll(hive, List("orders")) shouldBe "select * from `orders`"
    SourceTableStaging.selectAll(trino, table) shouldBe """select * from "lake"."sales"."orders""""
  }

end SourceTableStagingTest
