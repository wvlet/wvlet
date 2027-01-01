package wvlet.lang.runner

import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.test.UniTest

/** New L-Store databases under `target/`, and the results of `call` statements on them */
trait LogDatabaseFixture extends UniTest with NewWarehouses:
  /** Runs `body` on a new engine after `setup`, with a new database `prod` at the path it gets */
  protected def withDatabase[A](setup: String*)(body: (WvletEmbed, String) => A): A =
    withDatabaseAt(newWarehouse())(setup*)(body)

  protected def withDatabaseAt[A](root: String)(setup: String*)(
      body: (WvletEmbed, String) => A
  ): A =
    val e = WvletEmbed.open(".")
    try
      e.query(s"create database '${root}' as prod")
      setup.foreach(e.query(_))
      body(e, root)
    finally
      e.close()

  /** The connector, tool, status, and content of a call, which has one row */
  protected def callRow(e: WvletEmbed, q: String): Seq[Any] =
    val rows = e.query(s"${q}\nselect connector, tool, status, content").rows
    rows.size shouldBe 1
    rows.head

  /** The content of a call that must succeed */
  protected def call(e: WvletEmbed, q: String): String =
    val row = callRow(e, q)
    row(2) shouldBe "ok"
    row(3).toString

end LogDatabaseFixture
