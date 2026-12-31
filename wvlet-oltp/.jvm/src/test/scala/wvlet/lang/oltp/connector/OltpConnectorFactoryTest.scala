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
package wvlet.lang.oltp.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.KeyedTableStore
import wvlet.uni.test.UniTest

import java.nio.file.Files

class OltpConnectorFactoryTest extends UniTest:
  private def connector(props: (String, String)*) = OltpConnectorFactory.create(
    ConnectorConfig(
      name = "app",
      `type` = "oltp",
      properties = Map("ddl" -> "create table t (id bigint primary key, v bigint);") ++ props
    ),
    WorkEnv()
  )

  // Write skew: each transaction reads both rows and writes the one the other didn't
  private def writeSkewCommits(props: (String, String)*): Boolean =
    val c     = connector(props*)
    val store = c.keyedTables.get
    try
      val load = store.begin()
      load.put("t", Array[Any](1L, 0L))
      load.put("t", Array[Any](2L, 0L))
      load.commit()
      val a = store.begin()
      val b = store.begin()
      Seq(a, b).foreach(t => Seq(1L, 2L).foreach(k => t.get("t", Seq(k))))
      a.put("t", Array[Any](1L, 1L))
      b.put("t", Array[Any](2L, 1L))
      a.commit()
      try
        b.commit()
        true
      catch
        case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
          false
    finally
      c.close()

  test("should run transactions under SSI by default") {
    writeSkewCommits() shouldBe false
  }

  test("should run transactions under the isolation property") {
    writeSkewCommits("isolation" -> "si") shouldBe true
    writeSkewCommits("isolation" -> "SSI") shouldBe false
  }

  test("should reject an unknown isolation") {
    val e = intercept[WvletLangException](connector("isolation" -> "read committed"))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should take the buffer's size, and reject one it can't read") {
    connector("buffer" -> "512MB").close()
    connector("buffer" -> "2 gb").close()
    for v <- Seq("512", "0MB", "1.5GB", "-1GB", "lots") do
      val e = intercept[WvletLangException](connector("buffer" -> v))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "512MB"
  }

  private def withStore[A](path: String, ddl: String)(body: KeyedTableStore => A): A =
    val c = connector("path" -> path, "ddl" -> ddl)
    try body(c.keyedTables.get)
    finally c.close()

  private def put(store: KeyedTableStore, rows: Array[Any]*): Unit =
    val tx = store.begin()
    rows.foreach(tx.put("accounts", _))
    tx.commit()

  private def idsOf(store: KeyedTableStore, column: String, value: Any): Seq[Any] =
    val tx = store.begin()
    try tx.lookup("accounts", column, value).map(_(0)).toSeq
    finally tx.rollback()

  private val accounts = "create table accounts (id bigint primary key, name text);"
  private val byName   = "create index on accounts (name);"

  test("should find the rows from before an index was added to the schema") {
    val path = Files.createTempDirectory("oltp-index").toString
    withStore(path, accounts)(put(_, Array(1L, "alice"), Array(2L, "bob"), Array(3L, "alice")))
    withStore(path, accounts + byName) { store =>
      idsOf(store, "name", "alice") shouldBe Seq(1L, 3L)
      put(store, Array(1L, "carol"))
      idsOf(store, "name", "alice") shouldBe Seq(3L)
    }
  }

  test("should find each row once by an index that was taken out and put back") {
    val path = Files.createTempDirectory("oltp-index").toString
    withStore(path, accounts + byName)(
      put(_, Array(1L, "alice"), Array(2L, "alice"), Array(3L, "alice"))
    )
    withStore(path, accounts)(put(_, Array(2L, "bob")))
    withStore(path, accounts + byName) { store =>
      idsOf(store, "name", "alice") shouldBe Seq(1L, 3L)
      idsOf(store, "name", "bob") shouldBe Seq(2L)
    }
  }

  test("should find the rows by an indexed column that was renamed") {
    val path = Files.createTempDirectory("oltp-index").toString
    withStore(path, accounts + byName)(put(_, Array(1L, "alice"), Array(2L, null)))
    withStore(path, (accounts + byName).replace("name", "owner")) { store =>
      idsOf(store, "owner", "alice") shouldBe Seq(1L)
    }
  }

  test("should refuse to open a folder with columns that its rows can't be read with") {
    val path  = Files.createTempDirectory("oltp-schema").toString
    val three = "create table accounts (id bigint primary key, qty bigint, name text);"
    withStore(path, three)(put(_, Array(1L, 5L, "alice")))
    val e = intercept[WvletLangException](withStore(path, accounts)(_ => ()))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "accounts.name"
    // The folder is free again, and its rows are as before
    withStore(path, three + byName)(idsOf(_, "name", "alice")) shouldBe Seq(1L)
  }

  test("should name the index that can't be built from the stored rows") {
    val path = Files.createTempDirectory("oltp-index").toString
    withStore(path, accounts)(put(_, Array(1L, "alice")))
    val e = intercept[WvletLangException](
      withStore(
        path,
        "create table accounts (id bigint primary key, name text, city text);" +
          "create index on accounts (city);"
      )(_ => ())
    )
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "accounts.city"
    // The folder is free again, and its rows are as before
    withStore(path, accounts + byName)(idsOf(_, "name", "alice")) shouldBe Seq(1L)
  }

end OltpConnectorFactoryTest
