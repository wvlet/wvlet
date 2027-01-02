package wvlet.lang.compiler.lsp

import wvlet.lang.access.AccessPolicy
import wvlet.lang.access.Grant
import wvlet.lang.access.Grantee
import wvlet.lang.access.InMemoryAccessControl
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

class CatalogCompletionTest extends UniTest:

  private class CountingCatalog(name: String) extends InMemoryCatalog(name, Nil):
    var schemaLists                           = 0
    override def listSchemaNames: Seq[String] =
      schemaLists += 1
      super.listSchemaNames

  private def catalogOf(name: String, tables: (String, String)*): CountingCatalog =
    val c = CountingCatalog(name)
    tables
      .map(_._1)
      .distinct
      .foreach { s =>
        c.createSchema(Catalog.TableSchema(Some(name), s), Catalog.CreateMode.CREATE_IF_NOT_EXISTS)
      }
    tables.foreach { (s, t) =>
      c.createTable(
        Catalog.TableDef(
          Catalog.TableName(Some(name), Some(s), t),
          Seq(Catalog.TableColumn("id", DataType.LongType))
        ),
        Catalog.CreateMode.CREATE_IF_NOT_EXISTS
      )
    }
    c

  private val warehouse = catalogOf(
    "wh",
    "main"      -> "sales",
    "sales"     -> "orders",
    "my-schema" -> "events"
  )

  private lazy val compiler =
    val c = Compiler(CompilerOptions(workEnv = WorkEnv(path = ".")))
    c.setDefaultCatalog(warehouse)
    c.setDefaultSchema("main")
    c.addConnectorCatalog("MyTrino", catalogOf("hive", "web" -> "logs"), "web")
    c

  private def labels(text: String): List[String] = CompletionProvider
    .complete(text, text.length, compiler)
    .map(_.label)

  test("should offer schemas and connectors where a relation is read"):
    val names = labels("from ")
    names shouldContain "my-schema"
    names shouldContain "MyTrino"

  test("should list the tables of a schema that has the name of a table"):
    labels("from sales.") shouldBe List("orders")
    // An alias of that name still has columns
    labels("from sales as sales\nwhere sales.") shouldContain "id"

  test("should go on after a connector name in its own case"):
    labels("from MyTrino.").toSet shouldBe Set("web", "logs")
    labels("from MyTrino.web.") shouldBe List("logs")

  test("should go on after a name in backquotes"):
    labels("from `my-schema`.") shouldBe List("events")
    labels("from wh.`my-schema`.ev") shouldBe List("events")

  test("should not list schemas, which may ask a remote service, for a value"):
    val before = warehouse.schemaLists
    labels("from sales\nwhere ") shouldContain "id"
    warehouse.schemaLists shouldBe before

  test("should list tables only of a default schema that the user may see"):
    def tablesFor(schema: String): List[String] =
      val c = Compiler(CompilerOptions(workEnv = WorkEnv(path = ".")))
      c.setDefaultCatalog(warehouse)
      c.setDefaultSchema("main")
      val grants = List(SecurableObject.catalog("wh"), SecurableObject.schema("wh", schema)).map(
        Grant(Privilege.usage, _, Grantee.parse("user alice"))
      )
      c.setAccessControl(Principal("alice"), InMemoryAccessControl(AccessPolicy(grants = grants)))
      CompletionProvider.complete("from ", 5, c).filter(_.detail == "table").map(_.label)
    tablesFor("main") shouldBe List("sales")
    tablesFor("sales") shouldBe Nil

end CatalogCompletionTest
