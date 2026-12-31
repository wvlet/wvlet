package wvlet.lang.server

import wvlet.lang.access.AccessPolicyFile
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WvletProject
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.server.job.EcsWorkerConfig
import wvlet.lang.server.job.MachineConfig
import wvlet.lang.server.job.QueueConfig
import wvlet.lang.test.DocBlock
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/** Loads every settings file that the docs show with the reader of the product */
class DocSettingsTest extends UniTest:

  private val connectorKeys =
    classOf[wvlet.lang.catalog.ConnectorConfig].getDeclaredFields.map(_.getName).toSet

  private def temporaryFile(name: String, text: String): Path =
    val file = Files.createTempDirectory("wv-doc-settings").resolve(name)
    Files.writeString(file, text)

  private def objectsOf(json: JSONObject, key: String): Seq[JSONObject] =
    json
      .get(key)
      .toSeq
      .collect { case JSONArray(vs) =>
        vs.collect { case o: JSONObject =>
          o
        }
      }
      .flatten

  private def loadProfiles(text: String): Unit =
    // A page can't set the variables
    val file = temporaryFile("profiles.json", text.replaceAll("""\$\{?(\w+)\}?""", "$1"))
    JSON.parse(text) match
      case o: JSONObject =>
        val profiles = objectsOf(o, "profiles")
        profiles.nonEmpty shouldBe true
        for p <- profiles do
          objectsOf(p, "connectors").flatMap(_.v.map(_._1)).filterNot(connectorKeys) shouldBe Nil
          p.get("name") match
            case Some(JSONString(name)) =>
              Profile.getProfile(name, file.getParent.toString).map(_.name) shouldBe Some(name)
            case other =>
              fail(s"A profile without a name: ${other}")
      case other =>
        fail(s"Not an object: ${other}")

  /** The reader only warns about an unknown key */
  private def loadManifest(text: String): Unit =
    val manifest =
      JSON.parse(text) match
        case o: JSONObject =>
          o
        case other =>
          fail(s"Not an object: ${other}")
    manifest.v.map(_._1).filterNot(WvletProject.knownKeys) shouldBe Nil
    manifest
      .get("target")
      .foreach {
        case t: JSONObject =>
          t.v.map(_._1).filterNot(WvletProject.knownTargetKeys) shouldBe Nil
        case other =>
          fail(s"target isn't an object: ${other}")
      }
    WvletProject.parseManifest(text, "wvlet.json")

  /** The reader only warns about a grant that means nothing, and says nothing of an unknown key */
  private def loadAccess(text: String): Unit =
    val keys = classOf[AccessPolicyFile].getDeclaredFields.map(_.getName).toSet
    JSON.parse(text) match
      case o: JSONObject =>
        o.v.map(_._1).filterNot(keys) shouldBe Nil
        AccessPolicyFile.parse(text).grants.size shouldBe objectsOf(o, "grants").size
      case other =>
        fail(s"Not an object: ${other}")

  private val readers: Map[String, String => Unit] = Map(
    "profiles.json" -> loadProfiles,
    "wvlet.json"    -> loadManifest,
    "server.jsonc"  -> (
      t =>
        ServerFiles(temporaryFile("server.jsonc", t).getParent.toString).load(WvletServerOptions())
    ),
    "api-keys.json" -> (
      t =>
        // A page shortens the digests: "9f86d0…"
        val full = """([0-9a-f]+)…""".r.replaceAllIn(t, m => m.group(1).padTo(64, '0'))
        ApiKeyAuthenticator.load(temporaryFile("api-keys.json", full).toString)
    ),
    "access.json"     -> loadAccess,
    "queues.jsonc"    -> (t => QueueConfig.parse(t)),
    "machines.jsonc"  -> (t => MachineConfig.parse(t)),
    "locations.jsonc" -> (t => LocationConfig.parse(t)),
    "databases.json"  -> (t => DatabaseConfig.parse(t)),
    "workers.jsonc"   -> (t => EcsWorkerConfig.parse(t))
  )

  /** The settings file that an untitled block is a part of, by a key of its object */
  private val fileOfKey: List[(String, String)] = List(
    "profiles" -> "profiles.json",
    "vars"     -> "wvlet.json",
    "target"   -> "wvlet.json",
    "queues"   -> "queues.jsonc",
    "engines"  -> "queues.jsonc",
    "machines" -> "machines.jsonc",
    "pools"    -> "machines.jsonc"
  )

  /**
    * Blocks that aren't settings files: the page, a text in the block or an empty one for all
    * blocks, and what it is
    */
  private val otherBlocks: List[(String, String, String)] = List(
    ("bindings/c.md", "\"success\"", "An answer of the library"),
    ("book/final-project/raw-files.md", "a1", "Data"),
    ("engines/wvlet-engine-cluster-deploy.md", "requiresCompatibilities", "An AWS task definition"),
    ("engines/wvlet-engine-table-keys.md", "primaryKey", "The keys of a table"),
    ("syntax/test-syntax.md", "alice", "Data"),
    ("usage/cli-reference.md", "_change", "Output of a command"),
    ("usage/cli-reference.md", "\"before\"", "Output of a command"),
    ("usage/http-api.md", "", "Answers of the server"),
    ("usage/remote-server.md", "2012-10-17", "An AWS policy")
  )

  private def profileOf(connectors: String): String =
    s"""{"profiles": [{"name": "docs", "connectors": ${connectors}}]}"""

  /** The file name and the text of the file, if the block shows a settings file or a part of one */
  private def settingsOf(b: DocBlock): Option[(String, String)] =
    val code = b.code.trim
    val text =
      if code.startsWith("\"") then
        s"{${code}}"
      else
        code
    val file = b.title.map(_.split('/').last)
    // A block may have a JSON object in each line
    val isLines = code.linesIterator.count(_.startsWith("{")) > 1
    if isLines || file.exists(!readers.contains(_)) then
      None
    else
      JSON.parse(text) match
        case o: JSONObject if o.get("type").isDefined && o.get("name").isDefined =>
          Some("profiles.json" -> profileOf(s"[${text}\n]"))
        case o: JSONObject if file.isEmpty && o.get("connectors").isDefined =>
          Some("profiles.json" -> profileOf(o.get("connectors").get.toJSON))
        case o: JSONObject if file.isEmpty && o.v.map(_._1) == Seq("properties") =>
          val connector = s"""{"name": "docs", "type": "wvlet", ${text.stripPrefix("{")}"""
          Some("profiles.json" -> profileOf(s"[${connector}]"))
        case o: JSONObject =>
          file
            .orElse(
              fileOfKey.collectFirst {
                case (key, f) if o.get(key).isDefined =>
                  f
              }
            )
            .map(_ -> text)
        case _ =>
          None

  end settingsOf

  private val settings =
    for
      (page, blocks) <- DocBlock.ofPages()
      b              <- blocks
      if b.lang == "json" || b.lang == "jsonc"
    yield (page, b)

  test("should find the settings files of the docs") {
    settings.flatMap((_, b) => settingsOf(b).map(_._1)).toSet shouldBe readers.keySet
  }

  test("should list only blocks of the docs that aren't settings files") {
    otherBlocks.filterNot { (page, text, _) =>
      settings.exists((p, b) => p == page && b.code.contains(text) && settingsOf(b).isEmpty)
    } shouldBe Nil
  }

  for
    (page, b) <- settings
    if !otherBlocks.exists((p, text, _) => p == page && b.code.contains(text))
  do
    test(s"should read ${page.replace("/", ":")}:${b.line}") {
      settingsOf(b) match
        case Some((name, text)) =>
          readers(name)(text)
        case None =>
          fail("Add a title with the name of the settings file, or list the block in otherBlocks")
    }

end DocSettingsTest
