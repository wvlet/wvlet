package wvlet.lang.server

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.uni.test.UniTest

import java.net.ServerSocket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermissions
import java.util.concurrent.TimeUnit

class ServerFilesTest extends UniTest:

  /** A base folder, as `WVLET_HOME`, and a work folder */
  private class Env:
    private val base = Files.createTempDirectory("server-files").toRealPath()
    val home: Path   = Files.createDirectory(base.resolve("home"))
    val work: Path   = Files.createDirectory(base.resolve("work"))
    val folder: Path = home.resolve("server")

    def add(name: String, text: String): Unit =
      Files.createDirectories(folder)
      Files.writeString(folder.resolve(name), text)

    def settings(text: String): Unit = add(ServerFiles.Settings, text)

    def load(options: WvletServerOptions = WvletServerOptions()): WvletServerConfig = ServerFiles(
      folder.toString
    ).load(options)

    /** Reads the files, and checks who gets in, as a start does */
    def check(options: WvletServerOptions = WvletServerOptions()): Unit =
      val c = load(options)
      c.checkAuthentication(c.loadAuthenticators(), c.loadAccessControl())

    def errorOf(body: => Any): String = intercept[WvletLangException](body).getMessage

  end Env

  private val keys   = s"""{"keys": [{"sha256": "${"0" * 64}", "user": "a"}]}"""
  private val policy = """{"grants": []}"""

  test("start as without a configuration when the user has no server folder") {
    val env = Env()
    env.load() shouldBe WvletServerConfig()
    env.check()
  }

  test("have the server's files at fixed names") {
    val env = Env()
    env.add("api-keys.json", keys)
    env.load().apiKeys shouldBe Some(s"${env.folder}/api-keys.json")
    env.load().accessPolicy shouldBe None
    Seq("access.json", "queues.jsonc", "machines.jsonc", "workers.jsonc", "locations.jsonc")
      .foreach(env.add(_, "{}"))
    val c = env.load()
    c.accessPolicy shouldBe Some(s"${env.folder}/access.json")
    c.queues shouldBe Some(s"${env.folder}/queues.jsonc")
    c.machines shouldBe Some(s"${env.folder}/machines.jsonc")
    c.clusterWorkerLauncher shouldBe Some(s"${env.folder}/workers.jsonc")
    c.locations shouldBe Some(s"${env.folder}/locations.jsonc")
  }

  test("allow the paths of locations.jsonc, and keep the job log out of them") {
    val env = Env()
    env.add(
      "locations.jsonc",
      """{"locations": {
        |  // The files of the sales team
        |  "sales": {"path": "s3://lake/sales/"},
        |}}""".stripMargin
    )
    val c = env.load()
    c.locationConfig.paths shouldBe Map("sales" -> "s3://lake/sales/")
    c.remoteAccessPolicy.toString shouldBe "s3://lake/sales/"
    intercept[WvletLangException] {
      c.copy(jobLog = Some("s3://lake/sales/jobs")).jobStoreConfig
    }.getMessage shouldContain "locations.jsonc"
  }

  test("read the role or the profile of a location") {
    val env  = Env()
    val role = "arn:aws:iam::123456789012:role/lake/reader"
    env.add(
      "locations.jsonc",
      s"""{"locations": {
         |  "sales": {"path": "s3://lake/sales/", "role": "${role}", "externalId": "e1"},
         |  "old": {"path": "s3://store/old/", "profile": "old-store"},
         |  "open": {"path": "s3://open/data/"}
         |}}""".stripMargin
    )
    env.load().remoteAccessPolicy match
      case p: RemoteAccessPolicy.AllowPrefixes =>
        p.locationIdentities shouldBe
          Map(
            "sales" -> LocationIdentity(Some(role), Some("e1")),
            "old"   -> LocationIdentity(profile = Some("old-store"))
          )
      case other =>
        fail(other.toString)
  }

  for text <- Seq(
      """{"locations": {"a": {"path": "s3://lake/a/", "role": "reader"}}}""",
      """{"locations": {"a": {"path": "s3://lake/a/", "externalId": "x"}}}""",
      """{"locations": {"a": {"path": "s3://lake/a/", "profile": "p", "role": "arn:aws:iam::123456789012:role/r"}}}""",
      """{"locations": {"a": {"path": "gs://lake/a/", "role": "arn:aws:iam::123456789012:role/r"}}}""",
      """{"sales": {"path": "s3://lake/sales/"}}""",
      """{"locations": {"sales": "s3://lake/sales/"}}""",
      """{"locations": {"sales": {}}}""",
      """{"locations": {"sales": {"path": "s3://lake/sales"}}}""",
      """{"locations": {"sales": {"path": "s3://lake/sales/", "key": "x"}}}""",
      """{"locations": {"a": {"path": "s3://lake/"}, "b": {"path": "s3://lake/b/"}}}"""
    )
  do
    test(s"refuse the locations ${text}") {
      val env = Env()
      env.add("locations.jsonc", text)
      intercept[WvletLangException](env.load().remoteAccessPolicy).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    }

  // One value of each setting, other than its default
  private val values = Seq(
    "port"                  -> "9191",
    "host"                  -> "\"0.0.0.0\"",
    "allowedHosts"          -> """["wvlet.example.com"]""",
    "profile"               -> "\"production\"",
    "catalog"               -> "\"sales\"",
    "schema"                -> "\"main\"",
    "authentication"        -> "\"none\"",
    "oidcIssuer"            -> "\"https://idp.example.com\"",
    "oidcAudience"          -> "\"wvlet\"",
    "oidcClientId"          -> "\"ui\"",
    "oidcCliClientId"       -> "\"cli\"",
    "oidcUserClaim"         -> "\"sub\"",
    "oidcGroupsClaim"       -> "\"roles\"",
    "oidcOrgClaim"          -> "\"org\"",
    "oidcOrg"               -> "\"acme\"",
    "maxRunningQueries"     -> "4",
    "maxQueuedQueries"      -> "100",
    "maxQueryMemory"        -> "\"2GB\"",
    "memoryPoolSize"        -> "\"8GB\"",
    "lowMemoryKillerDelay"  -> "\"off\"",
    "maxQueryRunTime"       -> "\"12h\"",
    "maxQueryInput"         -> "\"1TB\"",
    "maxOrgInputPerDay"     -> "\"10TB\"",
    "allowRemote"           -> """["s3://bucket/sales/"]""",
    "allowWebhooks"         -> """["https://hooks.example.com/wvlet/"]""",
    "duckdbExternalAccess"  -> "true",
    "allowDriverInstall"    -> "true",
    "projectsDir"           -> "\"/data/projects\"",
    "jobsDir"               -> "\"/data/jobs\"",
    "jobLog"                -> "\"s3://bucket/jobs\"",
    "stateStore"            -> "\"s3://bucket/state\"",
    "jobRetention"          -> "\"30d\"",
    "unrecordedUsers"       -> """["collector"]""",
    "maxTokenDays"          -> "30",
    "clusterPort"           -> "9091",
    "clusterHost"           -> "\"0.0.0.0\"",
    "clusterMode"           -> "\"cluster\"",
    "clusterLearning"       -> "\"trials\"",
    "clusterWorkers"        -> "\"0-4\"",
    "clusterWorkerIdle"     -> "\"30s\"",
    "clusterWorkerMemory"   -> "\"8GB\"",
    "clusterMaxQueryMemory" -> "\"64GB\"",
    "clusterExchange"       -> "\"s3://bucket/exchange\""
  )

  test("put each setting in its own place") {
    ServerFiles.settings.map(_.key) shouldBe values.map(_._1)
    val env = Env()
    env.settings("{}")
    val names  = env.load().productElementNames.toSeq
    val before = env.load().productIterator.toSeq
    values.foreach { (key, value) =>
      env.settings(s"""{"${key}": ${value}}""")
      val changed = env
        .load()
        .productIterator
        .toSeq
        .zip(before)
        .zip(names)
        .collect {
          case ((a, b), name) if a != b =>
            name
        }
      val expected =
        if key == "authentication" then
          "authenticationNone"
        else
          key
      changed shouldBe Seq(expected)
    }
  }

  test("take an empty list as none") {
    val env = Env()
    env.settings("""{"allowRemote": [], "allowedHosts": [], "unrecordedUsers": []}""")
    env.load() shouldBe WvletServerConfig(settingsFolder = Some(env.folder.toString))
  }

  test("have every field of the configuration in a file or on the command line") {
    val perStart = Set("workDir", "openBrowser", "quitImmediately", "prepareTPCH", "authToken")
    val files    = Set(
      "apiKeys",
      "accessPolicy",
      "queues",
      "machines",
      "locations",
      "databases",
      "clusterWorkerLauncher"
    )
    val fields = WvletServerConfig().productElementNames.toSet
    fields -- perStart -- files - "settingsFolder" - "authenticationNone" shouldBe
      values.map(_._1).toSet - "authentication"
    (WvletServerOptions().productElementNames.toSet -- fields) shouldBe Set.empty
  }

  test("let options replace settings, also with a default value") {
    val env = Env()
    env.settings("""{
        |  // Shared with the other services of the host
        |  "port": 9191, "host": "0.0.0.0", "clusterMode": "cluster",
        |  "allowRemote": ["s3://a/", "s3://b/"], "maxQueryMemory": "2GB",
        |}""".stripMargin)
    val c = env.load(
      WvletServerOptions(
        port = Some(9090),
        host = Some("127.0.0.1"),
        workDir = "/srv/w",
        allowRemote = Seq("s3://c/")
      )
    )
    c.port shouldBe 9090
    c.host shouldBe "127.0.0.1"
    c.workDir shouldBe "/srv/w"
    c.allowRemote shouldBe Seq("s3://c/")
    c.clusterMode shouldBe "cluster"
    c.maxQueryMemory shouldBe Some("2GB")
  }

  test("stop on an invalid file, and name the setting") {
    val env = Env()
    Seq(
      """{"maxRuningQueries": 4}"""               -> "unknown key 'maxRuningQueries'",
      """{"workDir": "/"}"""                      -> "unknown key 'workDir'",
      """{"port": 1, "port": 2}"""                -> "'port' repeats",
      """{"port": "9090"}"""                      -> "port must be an integer",
      """{"port": 70000}"""                       -> "port must be an integer within 1 and 65535",
      """{"host": 1}"""                           -> "host must be a text",
      """{"authentication": "off"}"""             -> "authentication can only be \"none\"",
      """{"allowRemote": "s3://a/"}"""            -> "allowRemote must be a list",
      """{"duckdbExternalAccess": "yes"}"""       -> "duckdbExternalAccess must be true or false",
      """{"maxQueryMemory": "2 bananas"}"""       -> "maxQueryMemory: Invalid memory size",
      """{"maxQueryRunTime": "0s"}"""             -> "maxQueryRunTime: Invalid time",
      """{"clusterMode": "remote"}"""             -> "clusterMode: ",
      """{"clusterLearning": "maybe"}"""          -> "clusterLearning: ",
      """{"clusterWorkers": "4-1"}"""             -> "clusterWorkers: ",
      """{"jobRetention": "soon"}"""              -> "jobRetention: ",
      """{"jobsDir": "jobs"}"""                   -> "jobsDir must be an absolute path",
      """{"authToken": "s"}"""                    -> "WVLET_SERVER_TOKEN",
      """{"apiKeys": "/etc/keys.json"}"""         -> "The server reads api-keys.json beside it",
      """{"accessPolicy": "a.json"}"""            -> "The server reads access.json beside it",
      """{"jobLog": "s3://${BUCKET}/jobs"}"""     -> "jobLog has a variable",
      """{"allowRemote": ["https://u:p@h/x/"]}""" -> "may hold a secret",
      """{"clusterMode": "https://u\r:p@h/x"}"""  -> "may hold a secret",
      """{"clusterMode": "https://u :p@h/x"}"""   -> "may hold a secret",
      """{"clusterMode": "https://u':p@h/x"}"""   -> "may hold a secret",
      """{"clusterMode": "https:///u:p@h/x"}"""   -> "may hold a secret",
      """{"clusterMode": "HTTPS:/u:p@h/x"}"""     -> "may hold a secret",
      """{"clusterMode": "https: //u:p@h/x"}"""   -> "may hold a secret",
      """{"clusterMode": "https://u r:p/http:x/q@h"}""" -> "may hold a secret",
      """{"clusterMode": "/data/http:/a@b"}"""          -> "Invalid clusterMode: /data/http:/a@b",
      """{"clusterMode": "https://h/a@b"}"""            -> "Invalid clusterMode: https://h/a@b",
      """{"https://u:p@h/x": 1}"""                      -> "unknown key '***' in the file",
      """["port"]"""                                    -> "must be an object",
      """{"port": """                                   -> "malformed JSON"
    ).foreach { (text, expected) =>
      env.settings(text)
      val e = env.errorOf(env.load())
      e shouldContain s"${env.folder}/server.jsonc"
      e shouldContain expected
    }
    // An option doesn't hide a bad value
    env.settings("""{"maxQueryMemory": "many"}""")
    env.errorOf(env.load(WvletServerOptions(maxQueryMemory = Some("1GB")))) shouldContain
      "maxQueryMemory"
  }

  test("print a hostile text without its control characters") {
    val env     = Env()
    val hostile = "\\u001b[2K\\u202e\\nerror"
    Seq(s"""{"${hostile}": 1}""", s"""{"maxQueryMemory": "${hostile}"}""").foreach { text =>
      env.settings(text)
      val e = env.errorOf(env.load())
      e shouldContain "001b"
      Seq("\u001b", "\u202e", "\nerror").exists(e.contains(_)) shouldBe false
    }
  }

  test("stay closed when a file that let users in or held their grants is gone") {
    val env = Env()
    env.settings("""{"maxRunningQueries": 4}""")
    env.add("api-keys.json", keys)
    env.add("access.json", policy)
    env.check()

    Files.delete(env.folder.resolve("access.json"))
    env.errorOf(env.check()) shouldContain "need access.json"

    env.add("access.json", policy)
    Files.delete(env.folder.resolve("api-keys.json"))
    env.errorOf(env.check()) shouldContain "no api-keys.json there"
    Files.delete(env.folder.resolve("access.json"))
    env.errorOf(env.check()) shouldContain "no api-keys.json there"
    // Also without any file left
    Files.delete(env.folder.resolve("server.jsonc"))
    env.errorOf(env.check()) shouldContain s"${env.folder}, but no api-keys.json there"
  }

  test("need no users with a token, or when the settings say that everyone is the admin") {
    val env = Env()
    env.settings("""{"maxRunningQueries": 4}""")
    env.check(WvletServerOptions(authToken = Some("t")))
    env.settings("""{"maxRunningQueries": 4, "authentication": "none"}""")
    env.check()
    // The other rules hold
    env.errorOf(env.check(WvletServerOptions(host = Some("0.0.0.0")))) shouldContain
      "Listening on 0.0.0.0 needs"
    env.errorOf(
      env.check(WvletServerOptions(allowedHosts = Seq("wvlet.example.com")))
    ) shouldContain "--allowed-host needs"
    // Files that say otherwise
    env.add("access.json", policy)
    env.errorOf(env.check()) shouldContain "\"authentication\": \"none\""
    env.add("api-keys.json", keys)
    env.errorOf(env.check()) shouldContain "\"authentication\": \"none\""
  }

  test("stop when a file is there but can't be read") {
    val env   = Env()
    val files = Seq("server.jsonc" -> "{}", "api-keys.json" -> keys, "access.json" -> policy)
    files.foreach(env.add(_, _))
    // Lets the server start without the keys
    val withToken = WvletServerOptions(authToken = Some("t" * 32))
    env.check(withToken)
    files.foreach { (name, text) =>
      val file = env.folder.resolve(name)
      Files.delete(file)
      // To nowhere, as to a disk that is missing
      Files.createSymbolicLink(file, env.home.resolve("gone"))
      env.errorOf(env.check(withToken)) shouldContain name
      Files.delete(file)
      env.add(name, text)
    }
    files.foreach((name, _) => Files.delete(env.folder.resolve(name)))
    Files.delete(env.folder)
    Files.writeString(env.folder, "")
    env.errorOf(env.load()) shouldContain "is not a folder"
  }

  test("stop when the base folder is a link to a disk that is missing") {
    val env  = Env()
    val link = Files.createSymbolicLink(env.home.resolve("base"), env.home.resolve("gone")).toString
    env.errorOf(ServerFiles.of(link, chosen = false)) shouldContain "doesn't exist"
    val none = env.home.resolve("none").toString
    ServerFiles.of(none, chosen = false).load(WvletServerOptions()) shouldBe WvletServerConfig()
    env.errorOf(ServerFiles.of(none, chosen = true)) shouldContain "doesn't exist"
  }

  test("stop when the folder belongs to someone else, instead of taking its files for missing") {
    val env = Env()
    env.add("api-keys.json", keys)
    def permit(p: String) = Files.setPosixFilePermissions(
      env.folder,
      PosixFilePermissions.fromString(p)
    )
    permit("---------")
    try
      if Files.isReadable(env.folder) then
        skip("root reads every folder")
      env.errorOf(env.load()) shouldContain "Can't look up the server's file"
    finally
      permit("rwx------")
  }

  private def start(env: Env, home: Path, args: String*): ServerProcess = ServerProcess.start(
    env.home,
    home,
    env.work,
    args*
  )

  private def outputOf(env: Env, home: Path, args: String*): String =
    val server = start(env, home, args*)
    try
      if !server.process.waitFor(60, TimeUnit.SECONDS) then
        fail(s"The command didn't end:\n${server.output}")
      server.output
    finally
      server.process.destroyForcibly()

  test("stop when WVLET_HOME names a folder that doesn't exist") {
    val env = Env()
    outputOf(env, env.home.resolve("gone"), "--quit-immediately") shouldContain "doesn't exist"
  }

  test("start with the files of WVLET_HOME, and take none from the work folder") {
    val socket = ServerSocket(0)
    val port   = socket.getLocalPort
    socket.close()
    val env = Env()
    env.add("access.json", policy)
    env.add("api-keys.json", keys)
    env.settings(s"""{"port": ${port}}""")
    // As a cloned project could bring them
    val open = """{"authentication": "none", "duckdbExternalAccess": true, "port": 1}"""
    Seq("server.jsonc", "wvlet-server.jsonc", "server/server.jsonc", ".wvlet/server/server.jsonc")
      .foreach { name =>
        val f = env.work.resolve(name)
        Files.createDirectories(f.getParent)
        Files.writeString(f, open)
      }

    val server = start(env, env.home)
    try
      def status(path: String, method: String): Option[Int] =
        try
          val request = HttpRequest
            .newBuilder(URI(s"http://localhost:${port}${path}"))
            .method(method, HttpRequest.BodyPublishers.ofString("{}"))
            .build()
          Some(
            HttpClient
              .newHttpClient()
              .send(request, HttpResponse.BodyHandlers.discarding())
              .statusCode
          )
        catch
          case _: java.io.IOException =>
            None
      val deadline = System.currentTimeMillis() + 60_000
      while server.process.isAlive && status("/ready", "GET").isEmpty &&
        System.currentTimeMillis() < deadline
      do
        Thread.sleep(100)
      if !status("/ready", "GET").contains(200) then
        fail(s"The server didn't start:\n${server.output}")
      // The keys of the file are in force
      status("/v1/statement", "POST") shouldBe Some(401)
    finally
      server.close()
  }

end ServerFilesTest
