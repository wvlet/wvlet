package wvlet.lang.compiler

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

class WvletProjectTest extends UniTest:

  private def folderWithManifest(manifest: String): String =
    val dir = IO.createTempDirectory(prefix = "wvlet-project-test")
    IO.writeString(dir.resolve(WvletProject.ManifestFileName), manifest)
    dir.path

  test("parse name, target, and runAs from JSONC") {
    val m = WvletProject.parseManifest(
      """{
        |  // the project's name
        |  "name": "finance_etl",
        |  "target": { "catalog": "prod", "schema": "finance", },
        |  "runAs": "svc-finance",
        |}""".stripMargin,
      "wvlet.json"
    )
    m shouldBe
      ProjectManifest(
        name = Some("finance_etl"),
        target = ProjectTarget(Some("prod"), Some("finance")),
        runAs = Some("svc-finance")
      )
  }

  test("accept a manifest without name or target, and ignore unknown keys") {
    WvletProject.parseManifest("""{"deploy": {}}""", "wvlet.json") shouldBe ProjectManifest()
    WvletProject.parseManifest("""{"target": {"schema": "s"}}""", "wvlet.json").target shouldBe
      ProjectTarget(schema = Some("s"))
  }

  test("reject malformed manifests, naming the file") {
    def invalid(text: String): String =
      val e = intercept[WvletLangException](WvletProject.parseManifest(text, "p/wvlet.json"))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "p/wvlet.json"
      e.getMessage

    invalid("""{"name": "finance-etl"}""") shouldContain "name 'finance-etl'"
    invalid("""{"name": 1}""") shouldContain "name must be a string"
    invalid("""{"target": "prod"}""") shouldContain "target must be an object"
    invalid("""["a"]""") shouldContain "JSON object"
    invalid("""{"name": """) shouldContain "malformed JSON"
  }

  test("an unnamed project is the work folder without wvlet.json") {
    val dir = IO.createTempDirectory(prefix = "wvlet-project-test").path
    WvletProject.of(dir) shouldBe WvletProject(dir)
    WvletProject.discover(".", IO.path(dir)) shouldBe WvletProject(".")
  }

  test("find the nearest wvlet.json from a subfolder") {
    val root = folderWithManifest("""{"name": "p", "target": {"schema": "s"}}""")
    val sub  = IO.path(root, "models", "marts")
    IO.createDirectory(sub)
    val p = WvletProject.discover(".", sub)
    p.root shouldBe IO.path(root).normalize.path
    p.name shouldBe Some("p")
    p.targetSchema shouldBe Some("s")
    WvletProject.discover(".", IO.path(root)).root shouldBe "."
  }

  test("-w names the root without searching up") {
    val root = folderWithManifest("""{"name": "p"}""")
    val sub  = IO.path(root, "models")
    IO.createDirectory(sub)
    WvletProject.discover(sub.path) shouldBe WvletProject(sub.path)
    WvletProject.discover(root).name shouldBe Some("p")
  }

end WvletProjectTest
