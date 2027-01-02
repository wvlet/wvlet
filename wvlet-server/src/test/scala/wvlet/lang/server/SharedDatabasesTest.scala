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
package wvlet.lang.server

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.runner.engine.NewSharedDatabase

import java.nio.file.Files
import java.nio.file.attribute.PosixFilePermissions
import java.nio.file.Path
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch

/** Two orgs that read the databases of one server by name */
class SharedDatabasesTest extends SharedDatabasesFixture:
  private val notFound = Set(
    StatusCode.TABLE_NOT_FOUND,
    StatusCode.SCHEMA_NOT_FOUND,
    StatusCode.CATALOG_NOT_FOUND
  )

  private def reads(db: String): Seq[String] = Seq(
    s"from ${db}.main.t",
    s"from ${db}.t",
    s"from ${db.toUpperCase}.t",
    s"with q as { from ${db}.t }\nfrom q",
    s"model m = { from ${db}.t }\nfrom m",
    s"for i in [1] {\n  from ${db}.t\n}"
  )

  test("should let users read a shared database by name in new sessions and after a restart") {
    val grants = Seq(
      grant(Privilege.read, SecurableObject.catalog("sales"), eva),
      grant(Privilege.read, SecurableObject.catalog("staff"), gus)
    )
    def check(s: Server): Unit =
      for
        session          <- Seq("a", "b")
        (user, own, not) <- Seq((eva, "sales", "staff"), (gus, "staff", "sales"))
      do
        reads(own).foreach(q => s.run(user, q, session) shouldBe Seq(s"${own} row"))
        s.run(user, "show catalogs", session) shouldContain own
        s.run(user, "show catalogs", session) shouldNotContain not
        s.run(user, s"show tables in ${own}", session) shouldBe Seq("t")
        s.run(
          user,
          "from information_schema.tables select table_catalog, table_schema, table_name",
          session
        ) shouldBe Seq(s"${own}\tmain\tt")
        reads(not).foreach { q =>
          notFound shouldContain intercept[WvletLangException](s.run(user, q, session)).statusCode
        }
        // As two statements, as the check of one script can't follow the switch
        s.run(user, s"use database ${own}", s"${session}-use")
        s.run(user, "from main.t", s"${session}-use") shouldBe Seq(s"${own} row")
        notFound shouldContain s.codeOf(user, s"use database ${not}")

    withServer() { s =>
      for db <- Seq("sales", "staff") do
        s.run(root, s"create database 's3://lake/ops/${db}' as ${db}")
        s.run(root, s"from [['${db} row']] as r(v) save to ${db}.main.t")
        // Before any grant, and in a session that began before the database
        users.foreach { u =>
          reads(db).foreach(q => notFound shouldContain s.codeOf(u, q))
        }
      grants.foreach(s.access.grant)
      check(s)
    }
    Files.readString(file) shouldContain "s3://lake/ops/sales"
    withServer(grants*)(check)
  }

  test("should write to a shared database with a grant alone") {
    withServer(
      grant(Privilege.ownership, SecurableObject.catalog("w1"), eva),
      grant(Privilege.read, SecurableObject.catalog("w1"), gus)
    ) { s =>
      s.run(root, "create database 's3://lake/ops/w1' as w1")
      s.codeOf(gus, "from [[1]] as r(v) save to w1.main.t") shouldBe StatusCode.PERMISSION_DENIED
      s.run(eva, "from [[1]] as r(v) save to w1.main.t")
      s.run(gus, "from w1.t") shouldBe Seq("1")
      s.codeOf(gus, "drop table w1.main.t") shouldBe StatusCode.PERMISSION_DENIED
      s.run(eva, "from [[2]] as r(v) append to w1.main.t")
      s.run(gus, "from w1.t select v order by v") shouldBe Seq("1", "2")
    }
  }

  test("should let a user create a database with each of the rights it needs, and own it") {
    val eu    = SecurableObject.location("eu")
    val needs = Seq(
      grant(Privilege.read, eu, eva),
      grant(Privilege.write, eu, eva),
      grant(Privilege.create, SecurableObject.org("acme"), eva)
    )
    val q = "create database 's3://lake/eu/mine' as mine"
    withServer() { s =>
      s.codeOf(eva, q) shouldBe StatusCode.PERMISSION_DENIED
      needs.foreach { missing =>
        val some = needs.filterNot(_ == missing)
        some.foreach(s.access.grant)
        s.codeOf(eva, q) shouldBe StatusCode.PERMISSION_DENIED
        some.foreach(s.access.revoke)
      }
      needs.foreach(s.access.grant)
      // Elsewhere, on this host, and with other credentials
      for path <- Seq("s3://lake/us/mine", "s3://lake/ops/mine", s"${folder}/mine", "s3://x/mine")
      do
        s.codeOf(eva, s"create database '${path}' as mine") shouldBe StatusCode.PERMISSION_DENIED
      s.codeOf(eva, s"${q} with endpoint: 'http://localhost:1'") shouldBe
        StatusCode.PERMISSION_DENIED
      Files.exists(file) shouldBe false
      s.run(eva, q)
      s.run(eva, "from [['mine']] as r(v) save to mine.main.t")
      notFound shouldContain s.codeOf(ann, "from mine.t")
      notFound shouldContain s.codeOf(gus, "from mine.t")
      s.run(eva, "grant read on table mine.main.t to user gus")
      // The database stays hidden without usage of it
      notFound shouldContain s.codeOf(gus, "from mine.main.t")
      s.run(eva, "grant usage on database mine to user gus")
      s.run(eva, "grant usage on schema mine.main to user gus")
      s.run(gus, "from mine.main.t") shouldBe Seq("mine")
      s.run(eva, s"${q} if not exists")
    }
  }

  test("should give no database a name that means something else") {
    val eu = SecurableObject.location("eu")
    withServer(
      grant(Privilege.read, eu, eva),
      grant(Privilege.write, eu, eva),
      grant(Privilege.create, SecurableObject.org("acme"), eva),
      grant(Privilege.read, SecurableObject.table("payroll", "main", "t"), gus)
    ) { s =>
      s.run(root, "create database 's3://lake/ops/hidden' as hidden")
      s.run(root, "create schema staging")
      s.run(root, "import database ':memory:' as scratch")
      val names = Seq(
        "hidden",
        "HIDDEN",
        "staging",
        "scratch",
        "payroll",
        "wvlet",
        "memory",
        "main",
        "system",
        "tpch",
        "information_schema",
        "gpu"
      )
      val messages = names.map { n =>
        val e = s.failure(eva, s"create database 's3://lake/eu/n_${n}' as `${n}`")
        e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
        e.getMessage.replace(n.toLowerCase, "?")
      }
      // Nothing tells a hidden database from a name that is only not allowed
      messages.distinct shouldBe messages.take(1)
      // The control
      s.run(eva, "create database 's3://lake/eu/n_free' as free")
      // Nor can anything take the name later
      s.codeOf(root, "import database ':memory:' as free") shouldBe StatusCode.INVALID_ARGUMENT
      s.codeOf(root, "create schema free") shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("should let no user share a folder that holds a database, or is near one") {
    val eu = SecurableObject.location("eu")
    withServer(
      grant(Privilege.read, eu, eva),
      grant(Privilege.write, eu, eva),
      grant(Privilege.create, SecurableObject.org("acme"), eva)
    ) { s =>
      s.run(root, "create database 's3://lake/eu/near/db' as near")
      for
        path  <- Seq("near/db", "near/db/", "near/db/data", "near")
        exist <- Seq("", " if not exists")
      do
        s.codeOf(eva, s"create database 's3://lake/eu/${path}' as other${exist}") shouldBe
          StatusCode.INVALID_ARGUMENT
      Files.delete(file)
    }
    withServer(
      grant(Privilege.read, eu, eva),
      grant(Privilege.write, eu, eva),
      grant(Privilege.create, SecurableObject.org("acme"), eva)
    ) { s =>
      // Forgotten by the list, but its files are there
      s.codeOf(eva, "create database 's3://lake/eu/near/db' as other if not exists") shouldBe
        StatusCode.PERMISSION_DENIED
      s.run(root, "create database 's3://lake/eu/near/db' as other if not exists")
    }
  }

  test("should follow edits of the list, and keep the names of an engine's schemas") {
    withServer(grant(Privilege.ownership, SecurableObject.catalog("wvlet"), eva)) { s =>
      s.run(root, "create database 's3://lake/ops/e1' as e1")
      s.run(root, "from [['database row']] as r(v) save to e1.main.t")
      s.run(root, "create schema clash")
      s.run(root, "from [['schema row']] as r(v) save to clash.t")
      Files.writeString(
        file,
        """{"databases": {
          |  "e1": {"path": "s3://lake/ops/e1"},
          |  "later": {"path": "s3://lake/ops/later"},
          |  "clash": {"path": "s3://lake/ops/clash"}, // comments are allowed
          |}}""".stripMargin
      )
      s.run(eva, "from clash.t") shouldBe Seq("schema row")
      s.run(root, "from e1.t") shouldBe Seq("database row")
      // Not there yet, which is no reason to give the name away
      val e = s.failure(root, "from later.t")
      e.getMessage shouldContain "Database later can't be opened now"
      notFound shouldContain s.codeOf(eva, "from later.t")
      s.failure(eva, "from later.t").getMessage shouldNotContain "opened"
      s.codeOf(root, "create schema later") shouldBe StatusCode.INVALID_ARGUMENT
      s.codeOf(root, "from [[1]] as r(v) save to later.main.t") shouldBe
        StatusCode.CATALOG_NOT_FOUND
      val list = Files.readString(file)
      Files.writeString(file, "{ broken")
      s.run(root, "from e1.t") shouldBe Seq("database row")
      Files.writeString(file, list)
      LogWarehouse.create("s3://lake/ops/later", s3 = S3Settings.of(engine))
      eventuallyFound("the database to open") {
        try
          Some(s.run(root, "from [['late row']] as r(v) save to later.main.t"))
        catch
          case _: WvletLangException =>
            None
      }
      s.run(root, "from later.t", "new") shouldBe Seq("late row")
      // A database that is moved or removed stays until the restart
      for entry <- Seq("\"e1\": {\"path\": \"s3://lake/ops/later\"}", "") do
        Files.writeString(file, s"{\"databases\": {${entry}}}")
        s.run(root, "from e1.t") shouldBe Seq("database row")
    }
  }

  test("should read an edited list again that could not be read at first") {
    withServer() { s =>
      s.run(root, "create database 's3://lake/ops/r1' as r1")
      LogWarehouse.create("s3://lake/ops/r2", s3 = S3Settings.of(engine))
      Files.writeString(
        file,
        """{"databases": {
          |  "r1": {"path": "s3://lake/ops/r1"}, "r2": {"path": "s3://lake/ops/r2"}
          |}}""".stripMargin
      )
      def names = s.databases.get.current().map(_.name)
      // Changes neither the time nor the size of the file
      Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("---------"))
      try
        if Files.isReadable(file) then
          skip("This user can read every file")
        names shouldNotContain "r2"
      finally
        Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"))
      eventually("the list to be read")(names.contains("r2"))
    }
  }

  test("should say how to go on when a new database could not be added to the list") {
    withServer() { s =>
      // In the way of the new list
      val blocker = Files.createDirectories(folder.resolve("databases.json.tmp/x"))
      try
        val e = s.failure(root, "create database 's3://lake/ops/half' as half")
        e.getMessage shouldContain "Failed to share database half"
        e.getMessage shouldContain "DirectoryNotEmptyException"
        e.getMessage shouldContain "`if not exists`"
      finally
        Files.delete(blocker)
        Files.delete(blocker.getParent)
      s.run(root, "create database 's3://lake/ops/half' as half if not exists")
      s.run(root, "from [['half row']] as r(v) save to half.main.t")
      s.run(root, "from half.t") shouldBe Seq("half row")
    }
  }

  test("should let nobody save a file into the folder of a shared database") {
    val eu = SecurableObject.location("eu")
    withServer(
      grant(Privilege.write, eu, eva),
      grant(Privilege.ownership, SecurableObject.catalog("wvlet"), eva)
    ) { s =>
      s.run(root, "create database 's3://lake/eu/kept' as kept")
      s.run(root, "from [['kept']] as r(v) save to kept.main.t")
      for
        user <- Seq(eva, root)
        path <- Seq("kept/x.parquet", "kept/log/x.parquet", "kept/data/a/x.csv")
      do
        s.codeOf(user, s"from [[1]] as r(v) save to 's3://lake/eu/${path}'") shouldBe
          StatusCode.PERMISSION_DENIED
      // The control: beside it
      s.run(eva, "from [[1]] as r(v) save to 's3://lake/eu/kept-out/x.parquet'")
      s.run(root, "from kept.t") shouldBe Seq("kept")
    }
  }

  test("should keep a database of a relative folder after a restart, and find it from anywhere") {
    val here     = Path.of("").toAbsolutePath
    val relative = here.relativize(folder.toAbsolutePath).toString
    val s        = Server(workFolder = relative)
    try
      s.run(root, "create database 'x/../rel' as rel")
      s.run(root, "create database 'rel' as rel if not exists")
      s.codeOf(root, "create database 'rel/inside' as other") shouldBe StatusCode.INVALID_ARGUMENT
      s.run(root, "from [['rel row']] as r(v) save to rel.main.t")
    finally
      s.close()
    withServer()(s => s.run(root, "from rel.t") shouldBe Seq("rel row"))
  }

  test("should share an entry that the operator adds just before a user creates a database") {
    withServer() { s =>
      s.run(root, "create database 's3://lake/ops/o1' as o1")
      LogWarehouse.create("s3://lake/ops/o2", s3 = S3Settings.of(engine))
      Files.writeString(
        file,
        DatabaseConfig.render(Seq("o1", "o2").map(n => n -> DatabaseEntry(s"s3://lake/ops/${n}")))
      )
      s.databases
        .get
        .create(
          NewSharedDatabase("o3", "s3://lake/ops/o3", false, root, s.access, AccessAudit.none)
        )
      eventuallyFound("all to be open") {
        Option.when(s.databases.get.current().count(_.catalog.isRight) == 3)(())
      }
    }
  }

  test("should show a database to every one of many first statements at once") {
    withServer() { s =>
      for i <- 1 to 4 do
        s.run(root, s"create database 's3://lake/ops/m${i}' as m${i}")
        s.run(root, s"from [[${i}]] as r(v) save to m${i}.main.t")
    }
    for _ <- 1 to 10 do
      withServer() { s =>
        val start   = CountDownLatch(1)
        val results = (1 to 8).map { c =>
          CompletableFuture.supplyAsync(
            () =>
              start.await()
              (1 to 4).map(i => s.run(root, s"from m${i}.t", s"c${c}"))
            ,
            r => Thread.ofVirtual().start(r)
          )
        }
        start.countDown()
        results.foreach(_.get() shouldBe (1 to 4).map(i => Seq(i.toString)))
      }
  }

  test("should share nothing without a list") {
    val s = Server(
      Seq(
        grant(Privilege.read, SecurableObject.location("eu"), eva),
        grant(Privilege.write, SecurableObject.location("eu"), eva),
        grant(Privilege.create, SecurableObject.org("acme"), eva)
      ),
      sharing = false
    )
    try
      s.codeOf(eva, "create database 's3://lake/eu/none' as none") shouldBe
        StatusCode.PERMISSION_DENIED
      s.run(root, "create database 's3://lake/eu/none' as none")
      Files.exists(file) shouldBe false
    finally
      s.close()
  }

end SharedDatabasesTest
