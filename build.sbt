import scala.scalanative.build.BuildTarget
import scala.scalanative.build.GC
import scala.scalanative.build.Mode
import scala.scalanative.build.NativeConfig
// sbt 2.x auto-caches task results. File / Seq[File] outputs need @transient task keys to opt out;
// the keys live in project/Keys.scala so the annotation is respected by the sbt macro.
import scala.language.implicitConversions
import WvletBuildKeys.*

val UNI_VERSION = "2026.12.7"
// The Kafka client of `wvlet changes --sink kafka://` (wvlet-kafka, JVM only)
val KAFKA_CLIENTS_VERSION = "4.4.0"

val TRINO_VERSION          = "484"
val AWS_SDK_VERSION        = "2.20.146"
val SCALAJS_DOM_VERSION    = "2.8.1"
val DUCKDB_JDBC_VERSION    = "2.0.1.0"
val SNOWFLAKE_JDBC_VERSION = "4.4.2"
// SHA-256 of the driver jars on Maven Central, checked by `wvlet install`. Update with the
// versions: JdbcDriverTest fails until they match
val DUCKDB_JDBC_SHA256    = "3f55cea5cac918c8b4f0519be019f2323fffbdc482dfcd5f73f54189ba9ad5ce"
val SNOWFLAKE_JDBC_SHA256 = "8dcc192a7d5452f29c49a21d2f4e347ec3591fb138345ce9a00f15cafb67d2f8"
val CAFFEINE_VERSION      = "3.3.1"
val CUDF_VERSION          = "26.12.0"
// A cudf jar to compile wvlet-engine-gpu against instead of the CUDF_CLASSIFIER build, e.g. one
// without the native libraries (under 1 MB of 320; .github/scripts/cudf-classes.sh), as CI and the
// release do. The CLI package includes the GPU plugin only when it is set
val CUDF_JAR = sys.env.get("CUDF_JAR").filter(_.nonEmpty)
// SHA-256 of each cudf build that `wvlet install gpu` downloads. Maven Central publishes only SHA-1
// for them: download each jar, check its .sha1, and record its SHA-256 when bumping CUDF_VERSION
val CUDF_SHA256 = Seq(
  "cuda12"       -> "2e0cfd5bf57061c08f0b429e550a5d4a6e5149db25711860bd1d4027f94e3ed0",
  "cuda12-arm64" -> "a64e8fe644a2f905eb7ffdff90ae84c9b3f7e858add029f4d9cadeaa7472b88b",
  "cuda13"       -> "21e31de22eead0f4177924e985b784f5e3db77521aaa5c7da0f1d416786e8d89",
  "cuda13-arm64" -> "46ed05ec75fc731cd1e02dea15de8aeb7ad2f92d6177ee91d1bbafa5b0a56a84"
)

val SNAPPY_JAVA_VERSION = "1.1.10.12"

val SCALA_3 = IO.read(file("SCALA_VERSION")).trim
// Uni releases are published to repo.wvlet.org first; Maven Central limits release frequency and size
ThisBuild / resolvers += "wvlet" at "https://repo.wvlet.org/maven2/"

Global / onChangedBuildSource := ReloadOnSourceChanges
Global / scalaVersion         := SCALA_3

// Versions are YYYY.(milestone).patch, so the first two components form the binary-compatible series
ThisBuild / versionScheme := Some("pvp")
// publishSigned stages releases into target/sona-staging; the Release workflow uploads that tree to
// repo.wvlet.org (see design/releasing.md)
ThisBuild / publishTo := localStaging.value

val buildSettings = Seq[Setting[?]](
  organization      := "org.wvlet.lang",
  description       := "wvlet: A flow-style query language",
  crossPaths        := true,
  publishMavenStyle := true,
  licenses += ("Apache-2.0", uri("https://www.apache.org/licenses/LICENSE-2.0.html")),
  homepage := Some(uri("https://wvlet.org/wvlet/")),
  scmInfo  :=
    Some(
      ScmInfo(
        browseUrl = uri("https://github.com/wvlet/wvlet"),
        connection = "scm:git:git@github.com:wvlet/wvlet.git"
      )
    ),
  developers :=
    List(
      Developer(
        id = "leo",
        name = "Taro L. Saito",
        email = "leo@xerial.org",
        url = uri("http://xerial.org/leo")
      )
    ),
  scalacOptions ++= Seq("-deprecation", "-feature"),
  // Tell the runtime that we are running tests in SBT
  Test / testOptions += Tests.Setup(() => sys.props("wvlet.sbt.testing") = "true"),
  Test / javaOptions += "-Dwvlet.sbt.testing=true",
  Test / parallelExecution := false,
  Test / logBuffered       := false,
  libraryDependencies +=
    // scala3-library is not published for Scala Native 0.5 (no _native0.5_3 artifact); the
    // Scala.js workaround in the linked thread only applies to JS/JVM, so keep it out of the
    // shared cross-project deps.
    "org.wvlet.uni" %% "uni-test" % UNI_VERSION % Test,
  testFrameworks += new TestFramework("wvlet.uni.test.Framework"),
  // Don't use pipelining as it tends to slowdown the build
  usePipelining := false
)

// uni-core's JS compat$ references java.security.SecureRandom, so any Scala.js module that
// links uni's randomness or ULID code paths needs this polyfill on the classpath. The artifact
// name is hard-coded with the sjs1_2.13 classifier because the polyfill is only published
// against the Scala 2.13 binary ABI on Scala.js 1.x — `%%%` would not resolve under Scala 3.
val scalajsJavaSecureRandom: ModuleID =
  "org.scala-js" % "scalajs-java-securerandom_sjs1_2.13" % "1.0.0"

// uni-native ships `uni_curl_shim.c` in its resources, which is unconditionally compiled into
// every downstream Scala Native binary and calls `curl_easy_setopt` / `curl_easy_getinfo`.
// Scala Native's `@link("curl")` on `CurlBindings` only fires when the Extern object is
// reachable through DCE — test binaries that don't touch the HTTP client would otherwise link
// the shim without `-lcurl` and fail with `undefined reference to curl_easy_setopt`.
val uniNativeCurlLinking =
  nativeConfig ~= { c =>
    c.withLinkingOptions(c.linkingOptions :+ "-lcurl")
  }

lazy val jvmProjects: Seq[ProjectReference] = Seq(
  api.jvm,
  lstore.jvm,
  oltp.jvm,
  httpServer,
  server,
  lang.jvm,
  engine.jvm,
  connector,
  runner.jvm,
  jdbc,
  client.jvm,
  spec,
  bench,
  cli,
  cliCore.jvm,
  kafka,
  testUtil
)

lazy val jsProjects: Seq[ProjectReference] = Seq(
  api.js,
  lstore.js,
  client.js,
  lang.js,
  engine.js,
  runner.js,
  ui,
  uiMain,
  playground,
  docsRunner,
  sdkJs,
  vscodeRunner,
  cliCore.js
)

lazy val nativeProjects: Seq[ProjectReference] = Seq(
  api.native,
  lstore.native,
  oltp.native,
  client.native,
  lang.native,
  engine.native,
  runner.native,
  cliCore.native,
  // Without wvcLib: it has no Scala sources, but its test task would link the whole library.
  // native.yml builds it
  wvc
)

val noPublish = Seq(
  publishArtifact := false,
  publish         := {},
  publishLocal    := {},
  publish / skip  := true,
  // Aggregated project should not be a part of pipelining
  usePipelining := false,
  // Skip importing aggregated projects in IntelliJ IDEA
  ideSkipProject := true
  // Use a stable coverage directory name without containing scala version
  // coverageDataDir := target.value
)

Global / excludeLintKeys += ideSkipProject

lazy val projectJVM    = project.settings(noPublish).aggregate(jvmProjects*)
lazy val projectJS     = project.settings(noPublish).aggregate(jsProjects*)
lazy val projectNative = project.settings(noPublish).aggregate(nativeProjects*)

// The library modules published to repo.wvlet.org on every v* tag (JVM only). The Release workflow
// runs `projectPublish/publishSigned`, so only the modules listed here are ever published.
lazy val publishedProjects: Seq[ProjectReference] = Seq(
  api.jvm,
  lstore.jvm,
  lang.jvm,
  engine.jvm,
  client.jvm,
  runner.jvm,
  jdbc,
  connector
)

lazy val projectPublish = project.settings(noPublish).aggregate(publishedProjects*)

// Applications and examples that are distributed as packages (or not at all), never as Maven
// artifacts. Unlike noPublish, this keeps the project importable in IDEs.
val skipPublish = Seq(publishArtifact := false, publish / skip := true)

lazy val api = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("wvlet-api"))
  .enablePlugins(BuildInfoPlugin)
  .settings(
    buildSettings,
    name          := "wvlet-api",
    buildInfoKeys := Seq[BuildInfoKey](name, version, scalaVersion, sbtVersion),
    buildInfoOptions += BuildInfoOption.BuildTime,
    buildInfoPackage                       := "wvlet.lang",
    libraryDependencies += "org.wvlet.uni" %% "uni" % UNI_VERSION
  )
  .jsSettings(libraryDependencies += scalajsJavaSecureRandom)
  .nativeSettings(uniNativeCurlLinking)

// Code shared by the JVM and Native but not Scala.js (threads, blocking waits, java.nio.file), in
// <project>/.jvm-native next to .jvm, .js, and .native
lazy val jvmNativeSharedSources = Seq[Setting[?]](
  Compile / unmanagedSourceDirectories +=
    baseDirectory.value.getParentFile / ".jvm-native" / "src" / "main" / "scala",
  Test / unmanagedSourceDirectories +=
    baseDirectory.value.getParentFile / ".jvm-native" / "src" / "test" / "scala"
)

// L-Store: the log-oriented store under the log-structured catalog. It must not depend on
// wvlet-lang, so it can move to uni as a package rename (plans/2026-12-01-log-structured-catalog.md)
lazy val lstore = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("wvlet-lstore"))
  .settings(buildSettings, name := "wvlet-lstore", description := "Log-oriented store")
  // LocalLogStorageTest starts other JVMs from the test classpath
  .jvmSettings(Test / fork := true, jvmNativeSharedSources)
  .jsSettings(
    libraryDependencies += scalajsJavaSecureRandom,
    // NodeLocalLogStorage reaches Node's fs through @JSImport
    scalaJSLinkerConfig ~= {
      _.withModuleKind(ModuleKind.CommonJSModule)
    }
  )
  .nativeSettings(uniNativeCurlLinking, jvmNativeSharedSources)
  .dependsOn(api)

// OLTP engine (plans/2026-12-12-oltp-engine.md): a log-as-database key-value store and its batch
// subscription into L-Store (wvlet.lang.oltp.mirror). File access goes through uni so it builds
// on Scala Native; no Scala.js, which has no threads for the sequencer. The engine must not
// depend on it
lazy val oltp = crossProject(JVMPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("wvlet-oltp"))
  .settings(
    buildSettings,
    skipPublish,
    jvmNativeSharedSources,
    name        := "wvlet-oltp",
    description := "OLTP engine"
  )
  .jvmSettings(
    Test / fork := true,
    // The Postgres baselines of the benchmarks in .jvm/src/test
    libraryDependencies += "org.postgresql" % "postgresql" % "42.7.15" % Test
  )
  .nativeSettings(uniNativeCurlLinking)
  .dependsOn(api, engine)
  // The `oltp` connector (wvlet-oltp/.jvm), registered through ConnectorFactoryProvider
  .jvmConfigure(_.dependsOn(connector))

/**
  * Generate a Scala object holding every ```wvlet run code fence of the docs site, so a Scala.js
  * test can run them without file access
  */
def generateDocExamples(docsDir: File): String =
  val fence                      = """^(\s*)```wvlet\s+(.*)$""".r
  def literal(s: String): String =
    "\"" +
      s.flatMap {
        case '"' =>
          "\\\""
        case '\\' =>
          "\\\\"
        case '\n' =>
          "\\n"
        case '\r' =>
          ""
        case c =>
          c.toString
      } + "\""
  val files =
    (
      (
        docsDir ** "*.md"
      ) +++ (docsDir ** "*.mdx")
    ).get().sortBy(_.getPath)
  val examples = files.flatMap { f =>
    val path  = f.relativeTo(docsDir).get.getPath.replace("\\", "/")
    val lines = IO.readLines(f).toIndexedSeq
    lines
      .zipWithIndex
      .collect {
        case (fence(indent, info), i) if info.trim.split("\\s+").contains("run") =>
          val body = lines
            .drop(i + 1)
            .takeWhile(!_.trim.startsWith("```"))
            .map(l =>
              if l.startsWith(indent) then
                l.drop(indent.length)
              else
                l
            )
          s"    DocExample(${literal(path)}, ${i + 1}, ${literal(body.mkString("\n"))})"
      }
  }
  s"""|package wvlet.lang.ui.docs
      |
      |/** A ```wvlet run block of website/docs: its file, 1-origin fence line, and code */
      |case class DocExample(file: String, line: Int, code: String)
      |
      |object DocExamples:
      |  val all: Seq[DocExample] = Seq(
      |${examples.mkString(",\n")}
      |  )
      |""".stripMargin

end generateDocExamples

/**
  * Embed the query files under `path` (`.wv`, or the given extensions) as Scala strings in
  * `<packageName>.<className>`, keyed by their relative paths in `allFiles`.
  */
def generateWvletLib(
    path: File,
    packageName: String,
    className: String,
    extensions: Seq[String] = Seq("wv")
): String =
  val srcDir = path
  val files  = extensions.flatMap(ext =>
    (
      srcDir ** s"*.${ext}"
    ).get()
  )
  val keys = Seq.newBuilder[(String, String)]

  def resourceDefs: String = files
    .map { f =>
      // Use replace instead of replaceAll to handle both Unix and Windows path separators
      val key = f.relativeTo(srcDir).get.getPath.replace("\\", "/")
      // .wv files keep their method names of before (no extension); others name theirs
      val stem =
        if key.endsWith(".wv") then
          key.stripSuffix(".wv")
        else
          key.replace(".", "_")
      val methodName = stem.replace("/", "__").replaceAll("-", "_")
      keys += (key -> methodName)
      val content    = IO
        .read(f)
        .replaceAll("""\$""", """\$\$""")
        .replaceAll("""\"\"\"""", """\${"\\"\\"\\""}""")
      s"""|  def _${methodName}: String = s\"\"\"${content}\"\"\"
          |""".stripMargin
    }
    .mkString("\n")

  def allFiles: String =
    val all = keys.result().sortBy(_._1)
    s"""  def allFiles: ListMap[String, String] = ListMap(
       |    ${all.map((k, m) => s""""${k}"-> _${m}""").mkString(",\n    ")}
       |  )
       |""".stripMargin

  def body =
    s"""package ${packageName}
       |import scala.collection.immutable.ListMap
       |
       |object ${className}:
       |${resourceDefs}
       |${allFiles}
       |end ${className}
       |""".stripMargin

  body

end generateWvletLib

/**
  * Embed the Markdown files of the bundled AI-agent skill as Scala strings, so that `wvlet skill`
  * prints the copy that matches the compiler on every platform (JVM, Scala.js, Native).
  */
def generateSkillBundle(skillDir: File, packageName: String, className: String): String =
  val mdFiles =
    (
      skillDir ** "*.md"
    ).get().sortBy(_.relativeTo(skillDir).get.getPath)
  val q3      = "\"\"\""
  val entries = mdFiles.map { f =>
    val name    = f.relativeTo(skillDir).get.getPath.replace("\\", "/")
    val content = IO.read(f)
    // Constant strings in a class file are limited to 64 KB
    require(content.getBytes("UTF-8").length < 60000, s"${name} is too large to embed")
    // Raw triple-quoted string; a literal triple quote is spliced in as a separate string
    val literal = content
      .split(q3, -1)
      .map(part => s"${q3}${part}${q3}")
      .mkString(" + \"\\\"\\\"\\\"\" + ")
    s"""    "${name}" -> (${literal})"""
  }
  // Embedded content is appended after stripMargin, which would otherwise strip Markdown table rows
  val header =
    s"""package ${packageName}
     |
     |import scala.collection.immutable.ListMap
     |
     |// Generated from plugins/wvlet/skills/wvlet by the skillGen task. Do not edit.
     |object ${className}:
     |  val files: ListMap[String, String] = ListMap(
     |""".stripMargin
  header + entries.mkString(",\n") + s"\n  )\nend ${className}\n"

lazy val lang = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("wvlet-lang"))
  .settings(
    buildSettings,
    name := "wvlet-lang",
    // Embed the standard library in the jar
    Compile / unmanagedResourceDirectories += (
      ThisBuild / baseDirectory
    ).value / "wvlet-stdlib",
    libraryDependencies ++= Seq("org.wvlet.uni" %% "uni" % UNI_VERSION),
    stdlibGen := {
      val libDir =
        (
          ThisBuild / baseDirectory
        ).value / "wvlet-stdlib" / "module"
      val targetFile =
        (
          Compile / sourceManaged
        ).value / "stdlib.scala"
      val body = generateWvletLib(libDir, "wvlet.lang.stdlib", "StdLib")
      state.value.log.debug(s"Generating stdlib.scala:\n${body}")
      IO.write(targetFile, body)
      Seq(targetFile)
    },
    Compile / sourceGenerators += stdlibGen.taskValue,
    skillGen := {
      val skillDir =
        (
          ThisBuild / baseDirectory
        ).value / "plugins" / "wvlet" / "skills" / "wvlet"
      val targetFile =
        (
          Compile / sourceManaged
        ).value / "BundledSkill.scala"
      IO.write(targetFile, generateSkillBundle(skillDir, "wvlet.lang.skill", "BundledSkill"))
      Seq(targetFile)
    },
    Compile / sourceGenerators += skillGen.taskValue,
    // Re-run tests in watch mode (~test) when example .wv files change
    Test / watchTriggers ++=
      Seq(
        (
          ThisBuild / baseDirectory
        ).value.toGlob / "spec" / ** / "*.wv",
        (
          ThisBuild / baseDirectory
        ).value.toGlob / "wvlet-stdlib" / ** / "*.wv"
      )
  )
  .jvmSettings(
    // scala3-compiler is JVM-only; kept out of the shared crossProject deps so `%%` on
    // Scala.js/Native doesn't try to resolve non-existent _sjs1_3 / _native0.5_3 artifacts.
    libraryDependencies ++=
      Seq(
        "org.scala-lang" %% "scala3-compiler" % SCALA_3 % Test,
        // DuckDB is optional at runtime: when the driver is on the classpath or installed by
        // `wvlet install`, DuckDBCompat uses it for file schema inference. Tests use it as the
        // conformance oracle
        "org.duckdb" % "duckdb_jdbc" % DUCKDB_JDBC_VERSION % Test
      ),
    // The driver versions and checksums that `wvlet install` downloads
    Compile / sourceGenerators +=
      Def
        .task {
          val targetFile =
            (
              Compile / sourceManaged
            ).value / "JdbcDriverVersions.scala"
          IO.write(
            targetFile,
            s"""package wvlet.lang.compiler.connector
             |
             |/** Pinned JDBC driver versions and jar checksums, generated from build.sbt */
             |object JdbcDriverVersions:
             |  val duckdbVersion: String    = "${DUCKDB_JDBC_VERSION}"
             |  val duckdbSha256: String     = "${DUCKDB_JDBC_SHA256}"
             |  val snowflakeVersion: String = "${SNOWFLAKE_JDBC_VERSION}"
             |  val snowflakeSha256: String  = "${SNOWFLAKE_JDBC_SHA256}"
             |""".stripMargin
          )
          Seq(targetFile)
        }
        .taskValue
  )
  .jsSettings(
    libraryDependencies += scalajsJavaSecureRandom,
    // wvlet-lang.js targets Node.js — uni.io.FileSystemJS uses @JSImport for `os` / `fs` /
    // `path` / `zlib`, which the linker can only emit under a real ModuleKind. CommonJSModule
    // is the most compatible option for Node-side test runs and downstream consumers.
    scalaJSLinkerConfig ~= {
      _.withModuleKind(ModuleKind.CommonJSModule)
    }
  )
  .nativeSettings(uniNativeCurlLinking)
  .dependsOn(api)

val specRunnerSettings = Seq(
  // Fork JVM to enable JVM options for Trino
  Test / fork := true,
  // When forking, the base directory should be set to the root directory
  Test / baseDirectory := (
    ThisBuild / baseDirectory
  ).value,
  // Re-run tests in watch mode (~test) when example .wv files change
  Test / watchTriggers ++=
    Seq(
      (
        ThisBuild / baseDirectory
      ).value.toGlob / "spec" / ** / "*.wv",
      (
        ThisBuild / baseDirectory
      ).value.toGlob / "wvlet-lang" / ** / "*.wv"
    )
)

lazy val wvc = project
  .enablePlugins(ScalaNativePlugin)
  .in(file("wvc"))
  .settings(buildSettings, skipPublish, name := "wvc")
  .dependsOn(lang.native, cliCore.native)

lazy val wvcLib = project
  .in(file("wvc-lib"))
  .enablePlugins(ScalaNativePlugin)
  .settings(
    buildSettings,
    skipPublish,
    name := "wvc-lib",
    nativeConfig ~= { c =>
      val baseConfig = c
        .withBuildTarget(BuildTarget.libraryDynamic)
        // Generates libwvlet.so, libwvlet.dylib, libwvlet.dll
        .withBaseName("wvlet")
        .withSourceLevelDebuggingConfig(_.enableAll) // enable generation of debug information
        // Scala Native's default Immix GC. Boehm was used from #925 to avoid a segfault in host
        // processes, but Scala Native 0.5.13's Boehm glue fails to link on Windows against
        // vcpkg's bdwgc; see design/platforms.md
        .withGC(GC.immix)
        // Start the runtime on the first API call (scala-native/wvlet_lib.c) instead of in the
        // library constructor, whose stack walk crashes in Nix's x86_64 glibc 2.42 loader
        .withCompileOptions(c.compileOptions :+ "-DSCALANATIVE_NO_DYLIB_CTOR")
      // Allow overriding target triple via environment variable for cross-compilation
      val targetConfig =
        sys.env.get("SCALANATIVE_TARGET_TRIPLE") match
          case Some(triple) =>
            baseConfig.withTargetTriple(triple)
          case None =>
            baseConfig
      // Scala Native 0.5.13 still compiles javalib's zlib glue (z.c) but, unlike 0.5.12, leaves
      // zlib out of wvc-lib's Windows link libraries. A Windows DLL must resolve every symbol at
      // link time, so link zlib explicitly there (zlib.lib, prepared by native.yml)
      val windowsTarget = targetConfig
        .targetTriple
        .map(_.contains("windows"))
        .getOrElse(sys.props.getOrElse("os.name", "").startsWith("Windows"))
      if windowsTarget then
        targetConfig.withLinkingOptions(targetConfig.linkingOptions :+ "-lzlib")
      else
        targetConfig
    }
  )
  .dependsOn(wvc)

lazy val wvcLibStatic = project
  .in(file("wvc-lib"))
  .enablePlugins(ScalaNativePlugin)
  .settings(
    buildSettings,
    skipPublish,
    name   := "wvc-lib",
    target := Def.uncached(target.value / "static"),
    nativeConfig ~= { c =>
      c.withBuildTarget(BuildTarget.libraryStatic).withBaseName("wvlet")
    }
  )
  .dependsOn(wvc)

/**
  * @param name
  * @param llvmTriple
  *   https://clang.llvm.org/docs/CrossCompilation.html
  * @return
  */
def nativeCrossProject(
    name: String,
    llvmTriple: String,
    compileOptions: Seq[String] = Seq.empty,
    linkerOptions: Seq[String] = Seq.empty
) =
  val id = s"wvc-${name}"
  Project(id = id, file(s"wvlet-native-cli"))
    .enablePlugins(ScalaNativePlugin)
    .settings(noPublish)
    .settings(
      target := Def.uncached(
        (
          ThisBuild / baseDirectory
        ).value / id / "target"
      ),
      nativeConfig ~= { c =>
        c.withTargetTriple(llvmTriple)
          .withCompileOptions(c.compileOptions ++ compileOptions)
          .withLinkingOptions(c.linkingOptions ++ linkerOptions)
          .withBuildTarget(BuildTarget.libraryDynamic)
      }
    )
    .dependsOn(wvcLib)

// Cross compile for different platforms
// Native libraries (include headers in C) will be necessary for nativeLink,
// So we may need to use https://github.com/dockcross/dockcross to cross build native libraries
// DEBUG: temporarily commented out for sbt 2 migration
// lazy val nativeCliMacArm = nativeCrossProject(...)
// lazy val nativeCliLinuxIntel = ...
// lazy val nativeCliLinuxArm = ...
// lazy val nativeCliWindowsArm = ...
// lazy val nativeCliWindowsIntel = ...

val packQuick = taskKey[Unit]("Run pack task quickly for faster development")

// Lets the sbt-pack launchers run the Java runtime that the per-platform CLI packages bundle in
// runtime/ (.github/scripts/add-jlink-runtime.sh). It goes right before the launcher checks
// JAVACMD, after sbt-pack's macOS branch has set JAVACMD to the first java on PATH, so it wins
// over JAVA_HOME and PATH without changing the PATH that child processes see.
// See design/releasing.md
val bundledRuntimeLauncherSnippet =
  """# Prefer the Java runtime bundled in the per-platform packages (runtime/)
    |if [ -x "$PROG_HOME/runtime/bin/java" ] ; then
    |  JAVA_HOME="$PROG_HOME/runtime"
    |  JAVACMD="$JAVA_HOME/bin/java"
    |  export JAVA_HOME
    |fi
    |
    |""".stripMargin

def useBundledRuntime(packDir: File, launchers: Iterable[String]): Unit = launchers.foreach {
  name =>
    val script = packDir / "bin" / name
    val text   = IO.read(script)
    val marker = "\nif [ ! -x \"$JAVACMD\" ] ; then\n"
    if !text.contains(bundledRuntimeLauncherSnippet) then
      require(text.contains(marker), s"sbt-pack launcher layout changed: ${script}")
      IO.write(script, text.replace(marker, s"\n${bundledRuntimeLauncherSnippet}${marker.drop(1)}"))
}

// The JVM CLI (wvlet-cli-<version>.tar.gz): runs on the wvlet engine, Trino, and the other built-in
// connectors. The DuckDB and Snowflake drivers are opt-in and used only by tests here, e.g.,
// DuckDB as the conformance oracle. See design/connectors.md
lazy val cli = project
  .in(file("wvlet-cli"))
  .enablePlugins(PackPlugin)
  .settings(
    buildSettings,
    skipPublish,
    name := "wvlet-cli",
    libraryDependencies ++=
      Seq(
        "org.duckdb"    % "duckdb_jdbc"    % DUCKDB_JDBC_VERSION    % Test,
        "net.snowflake" % "snowflake-jdbc" % SNOWFLAKE_JDBC_VERSION % Test
      ),
    // Need to fork a JVM to avoid DuckDB crash while running runner/cli test simultaneously
    Test / fork          := true,
    Test / baseDirectory := (
      ThisBuild / baseDirectory
    ).value,
    // Build the web UI assets (pnpm + Vite) before packing. In sbt 2, sbt-pack 1.0.0's
    // `pack` no longer lives in the `Runtime` scope, so we can't wrap it via
    // `(Runtime / pack).toTask`. Instead, run the asset build as a `pack`-time dependency
    // through a dedicated task key.
    packUiAssets := {
      // Install pnpm dependencies
      scala
        .sys
        .process
        .Process(
          List("pnpm", "install", "--silent"),
          (
            ThisBuild / baseDirectory
          ).value
        )
        .!
      // Trigger compilation from Scala.js to JS
      val _ =
        (
          uiMain / Compile / fullLinkJS
        ).value
      // Package the web assets using Vite.js
      scala
        .sys
        .process
        .Process(
          List("pnpm", "run", "--silent", "build-ui"),
          (
            ThisBuild / baseDirectory
          ).value
        )
        .!
    },
    // Non-UI pack for faster development iteration
    // The GPU accelerator plugin (plugins/gpu, outside lib/): `wvlet install gpu` adds the cudf jar.
    // Compiling it needs cudf's classes, so the package has it only when CUDF_JAR names a cudf jar
    // (.github/scripts/cudf-classes.sh makes one without the native libraries)
    packGpuPlugin :=
      Def.uncached(
        Def
          .taskDyn {
            if CUDF_JAR.isEmpty then
              Def.task(Seq.empty[File])
            else
              Def.task {
                val jar =
                  (
                    LocalProject("engineGpu") / Compile / packageBin
                  ).value
                Seq(fileConverter.value.toPath(jar).toFile)
              }
          }
          .value
      ),
    packQuick := Def.uncached(pack.value),
    pack      :=
      Def.uncached {
        val dir     = pack.dependsOn(packUiAssets).value
        val plugins = dir / "plugins" / "gpu"
        IO.delete(plugins)
        packGpuPlugin.value.foreach(f => IO.copyFile(f, plugins / "wvlet-engine-gpu.jar"))
        useBundledRuntime(dir, packMain.value.keys)
        dir
      },
    packMain :=
      Map(
        // Wvlet REPL launcher
        "wv" -> "wvlet.lang.cli.WvletREPLMain",
        // wvlet compiler/run/ui server command launcher
        "wvlet" -> "wvlet.lang.cli.WvletMain"
      ),
    packJvmVersionSpecificOpts := {
      val jvmOpts = Seq(
        "--sun-misc-unsafe-memory-access=allow",
        "--enable-native-access=ALL-UNNAMED"
      )
      Map("wv" -> Map(25 -> jvmOpts), "wvlet" -> Map(25 -> jvmOpts))
    },
    packResourceDir ++= Map(
      (
        ThisBuild / baseDirectory
      ).value / "wvlet-ui-main/dist" -> "web"
    )
  )
  // oltp.jvm only registers the `oltp` connector at runtime; main code never references it
  .dependsOn(server % "compile->compile;test->test", cliCore.jvm, oltp.jvm, kafka, testUtil % Test)

// The Kafka sink of `wvlet changes --sink kafka://`. Shared CLI code finds it through
// ServiceLoader (WvletChangeSinkProvider), so only the JVM CLI carries the Java client. The
// producer writes uncompressed, so the compression codecs' jars stay out of the pack
lazy val kafka = project
  .in(file("wvlet-kafka"))
  .settings(
    buildSettings,
    noPublish,
    name        := "wvlet-kafka",
    description := "Kafka sink of wvlet changes",
    libraryDependencies ++=
      Seq(
        (
          "org.apache.kafka" % "kafka-clients" % KAFKA_CLIENTS_VERSION
        ).exclude("com.github.luben", "zstd-jni")
          .exclude("at.yawk.lz4", "lz4-java")
          .exclude("org.xerial.snappy", "snappy-java")
      )
  )
  .dependsOn(cliCore.jvm, testUtil % Test)

/**
  * Shared test helpers that wrap uni-test (e.g., AirSpec-DI-style `initDesign` + per-test
  * dependency injection).
  */
lazy val testUtil = project
  .in(file("wvlet-test-util"))
  .settings(
    buildSettings,
    noPublish,
    ideSkipProject := false,
    name           := "wvlet-test-util",
    libraryDependencies ++=
      Seq("org.wvlet.uni" %% "uni" % UNI_VERSION, "org.wvlet.uni" %% "uni-test" % UNI_VERSION)
  )

// In-process, cross-platform columnar query engine that executes Wvlet logical plans directly,
// reading Parquet / Iceberg through uni's pure-Scala readers (no JDBC, parquet-java, or Hadoop)
lazy val engine = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("wvlet-engine"))
  .settings(
    buildSettings,
    name        := "wvlet-engine",
    description := "Columnar query engine for Wvlet plans",
    // A pass over the engine's closed plan enums must handle every case
    scalacOptions += "-Wconf:id=E029:e"
  )
  .jvmSettings(
    jvmNativeSharedSources,
    specRunnerSettings,
    // WVLET_ENGINE_TEST_HEAP sets the test JVM's -Xmx (e.g. 32g for SF100 tests); without
    // it, the JVM default (a quarter of RAM) applies. Uncached: sbt's task cache doesn't see
    // environment variables
    Test / javaOptions ++=
      Def.uncached(
        sys.env.get("WVLET_ENGINE_TEST_HEAP").filter(_.nonEmpty).map(h => s"-Xmx${h}").toSeq
      ),
    libraryDependencies ++=
      Seq(
        // uni decodes Snappy pages with snappy-java's native library when it is on the classpath
        // (JVM only; -Dwvlet.uni.snappy.useSnappyJava=false keeps uni's own decoder). The runner,
        // server, and CLI packs get it through this module. It is the engine's only native library:
        // other codecs, and JS and Native, use uni's Scala decoders
        "org.xerial.snappy" % "snappy-java" % SNAPPY_JAVA_VERSION,
        // DuckDB is the conformance oracle of the engine tests
        "org.duckdb" % "duckdb_jdbc" % DUCKDB_JDBC_VERSION % Test
      )
  )
  .jsSettings(
    libraryDependencies += scalajsJavaSecureRandom,
    scalaJSLinkerConfig ~= {
      _.withModuleKind(ModuleKind.CommonJSModule)
    }
  )
  .nativeSettings(uniNativeCurlLinking, jvmNativeSharedSources)
  .dependsOn(lang, lstore)

// GPU executor for the in-process engine: runs the plan subtrees it supports on an NVIDIA GPU
// through cudf-java. JVM only. The CLI package ships its jar as a plugin (plugins/gpu, see
// packGpuPlugin) without cudf, which `wvlet install gpu` downloads. cudf ships its native
// libraries per CUDA version and CPU: set CUDF_CLASSIFIER (default cuda13-arm64, e.g. for a DGX
// Spark; cuda12 for x86_64 with CUDA 12), or CUDF_JAR (see its definition)

lazy val engineGpu = project
  .in(file("wvlet-engine-gpu"))
  .enablePlugins(PackPlugin)
  .settings(
    buildSettings,
    skipPublish,
    name        := "wvlet-engine-gpu",
    description := "Example GPU executor for the wvlet engine (cudf)",
    libraryDependencies ++= Seq("org.duckdb" % "duckdb_jdbc" % DUCKDB_JDBC_VERSION % Test) ++ (
      if CUDF_JAR.isEmpty then
        Seq(
          (
            "ai.rapids" % "cudf" % CUDF_VERSION
          ).classifier(sys.env.getOrElse("CUDF_CLASSIFIER", "cuda13-arm64"))
        )
      else
        Seq("org.slf4j" % "slf4j-api" % "1.7.30") // As cudf depends on
    ),
    Compile / unmanagedJars ++=
      Def.uncached {
        val converter = fileConverter.value
        CUDF_JAR.toSeq.map(f => Attributed.blank(converter.toVirtualFile(file(f).toPath)))
      },
    specRunnerSettings,
    // The heap shares a DGX Spark's memory with the GPU pool: raise WVLET_GPU_TEST_HEAP for SF100 tests.
    // Uncached: sbt's task cache doesn't see environment variables
    Test / javaOptions ++=
      Def.uncached(
        Seq(
          "--enable-native-access=ALL-UNNAMED",
          s"-Xmx${sys.env.getOrElse("WVLET_GPU_TEST_HEAP", "16g")}"
        )
      )
  )
  .settings(
    // engineGpu/pack: the `engine-bench` command with cudf on its class path, for `--gpu`.
    // wvlet-bench is on the runtime class path only, so the plugin jar (packGpuPlugin) and this
    // module's classes don't depend on it
    packMain                   := Map("engine-bench" -> "wvlet.lang.engine.bench.EngineBenchMain"),
    packJvmVersionSpecificOpts := benchJvmOpts(Seq("engine-bench")),
    packIncludedProjectScopes  := Seq("compile->", "runtime->")
  )
  .dependsOn(engine.jvm % "compile->compile;test->test", bench % "runtime->compile")

// Capability-based Connector traits, the ServiceLoader-based factory registry, and the built-in
// connectors (Trino over REST, Slack, DuckDB, Snowflake). The DuckDB and Snowflake JDBC drivers are
// Provided: their connectors register only when users add the driver jar. See
// design/connectors.md
lazy val connector = project
  .in(file("wvlet-connector"))
  .settings(
    buildSettings,
    name        := "wvlet-connector",
    description := "Connector interface and built-in engine connectors for wvlet",
    libraryDependencies ++=
      Seq(
        // ConnectorCatalog's table-schema cache
        "com.github.ben-manes.caffeine" % "caffeine"       % CAFFEINE_VERSION,
        "org.duckdb"                    % "duckdb_jdbc"    % DUCKDB_JDBC_VERSION    % Provided,
        "net.snowflake"                 % "snowflake-jdbc" % SNOWFLAKE_JDBC_VERSION % Provided
      )
  )
  .dependsOn(lang.jvm)

// Cross-platform query runner. Shared sources (wvlet-runner/src) hold the engine-agnostic
// runtime built on SqlConnector — usable from JVM, Node.js, and Native CLIs. The JVM-only
// runtime (QueryExecutor, flows, scheduler, run stores, JDBC connectors via wvlet-connector,
// SQLite and PostgreSQL) lives in wvlet-runner/.jvm/src.
lazy val runner = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("wvlet-runner"))
  .settings(
    buildSettings,
    name        := "wvlet-runner",
    description := "wvlet query executor using trino, duckdb, etc."
  )
  .jsSettings(
    libraryDependencies += scalajsJavaSecureRandom,
    // Node.js target, same as wvlet-lang.js — uni.io needs a real ModuleKind for @JSImport.
    scalaJSLinkerConfig ~= {
      _.withModuleKind(ModuleKind.CommonJSModule)
    }
  )
  .nativeSettings(uniNativeCurlLinking)
  .jvmSettings(
    specRunnerSettings,
    // The cudf version and jar checksums that `wvlet install gpu` downloads
    Compile / sourceGenerators +=
      Def
        .task {
          val targetFile =
            (
              Compile / sourceManaged
            ).value / "CudfVersions.scala"
          val entries = CUDF_SHA256.map((c, h) => s"""    "${c}" -> "${h}"""").mkString(",\n")
          IO.write(
            targetFile,
            s"""package wvlet.lang.runner.engine
             |
             |/** The cudf version and the SHA-256 of each of its builds, generated from build.sbt */
             |object CudfVersions:
             |  val version: String = "${CUDF_VERSION}"
             |  val sha256: Map[String, String] = Map(
             |${entries}
             |  )
             |""".stripMargin
          )
          Seq(targetFile)
        }
        .taskValue,
    Test / javaOptions ++=
      Seq(
        "--enable-native-access=ALL-UNNAMED",
        // TestingTrinoServer (Trino 477+) uses the Vector API for block encoding
        "--add-modules=jdk.incubator.vector"
      ),
    libraryDependencies ++=
      Seq(
        // SQLite-backed flow run store (cross-process cancellation and concurrency claims)
        "org.xerial" % "sqlite-jdbc" % "3.55.0.0",
        // Optional connector drivers: DuckDB is the conformance oracle of the tests
        "org.duckdb"    % "duckdb_jdbc"    % DUCKDB_JDBC_VERSION    % Test,
        "net.snowflake" % "snowflake-jdbc" % SNOWFLAKE_JDBC_VERSION % Test,
        // Postgres-backed flow run store (shared across machines: concurrency claims,
        // scheduler catch-up, and the web UI observe runs from any process)
        "org.postgresql" % "postgresql" % "42.7.15",
        // In-process real PostgreSQL for run-store tests (no Docker needed), mirroring the
        // TestingTrinoServer pattern below. Binaries are resolved as jar dependencies per
        // platform, so tests run offline after the first sbt update
        "io.zonky.test"          % "embedded-postgres"                         % "2.2.3"  % Test,
        "io.zonky.test.postgres" % "embedded-postgres-binaries-darwin-arm64v8" % "19.0.0" % Test,
        "io.zonky.test.postgres" % "embedded-postgres-binaries-linux-amd64"    % "19.0.0" % Test,
        // trino-jdbc removed in PR-D: TrinoConnector now talks the Trino REST protocol via uni's
        // HttpSyncClient (see wvlet-lang's TrinoSqlConnector). trino-testing stays in test scope
        // for the in-process TestingTrinoServer — that artifact doesn't pull in trino-jdbc.
        // exclude() and jar() are necessary to avoid https://github.com/sbt/sbt/issues/7407
        // tpc-h connector neesd to download GB's of jar, so excluding it
        (
          "io.trino" % "trino-testing" % TRINO_VERSION % Test
        ).exclude("io.trino" % "trino-tpch").exclude("io.trino" % "trino-exchange-filesystem"),
        (
          "io.trino" % "trino-exchange-filesystem" % TRINO_VERSION % Test
        ).jar(),
        (
          "io.trino" % "trino-memory" % TRINO_VERSION % Test
        ).exclude("io.trino" % "trino-tpch").jar(),
        // Reads L-Store Iceberg exports in LogIcebergExportTrinoTest
        (
          "io.trino" % "trino-iceberg" % TRINO_VERSION % Test
        ).exclude("io.trino" % "trino-hive").jar(),
        (
          "io.trino" % "trino-hive" % TRINO_VERSION % Test
        ).jar()
        //        // Add Spark as a reference impl (Scala 2)
        //        "org.apache.spark" %% "spark-sql" % "3.5.1" % Test excludeAll (
        //          // exclude sbt-parser-combinators as it conflicts with Scala 3
        //          ExclusionRule(organization = "org.scala-lang.modules", name = "scala-parser-combinators_2.13")
        //        ) cross (CrossVersion.for3Use2_13)
      )
  )
  // `client` provides the RPC client for the remote wvlet-server backend (WvletServerClient)
  .dependsOn(lang, engine, client)
  // The DuckDB and Snowflake connectors are optional at runtime; tests use DuckDB as the
  // conformance oracle
  .jvmConfigure(_.dependsOn(connector, testUtil % Test, oltp.jvm % "test->test"))

lazy val spec = project
  .in(file("wvlet-spec"))
  .settings(
    buildSettings,
    specRunnerSettings,
    noPublish,
    name                               := "wvlet-spec",
    libraryDependencies += "org.duckdb" % "duckdb_jdbc" % DUCKDB_JDBC_VERSION % Test
  )
  .dependsOn(runner.jvm, testUtil % Test)

// Benchmark commands (`bench/pack` writes wvlet-bench/target/pack/bin/): `cdp-bench`
// (spec/cdp-bench: the data generator, the benchmark driver; DuckDB is the oracle of the checks and
// a variant of the graph benchmark) and `engine-bench` (the engine against DuckDB on TPC-H and
// TPC-DS, website/docs/development/benchmark.md)
lazy val bench = project
  .in(file("wvlet-bench"))
  .enablePlugins(PackPlugin)
  .settings(
    buildSettings,
    specRunnerSettings,
    noPublish,
    ideSkipProject                     := false,
    name                               := "wvlet-bench",
    libraryDependencies += "org.duckdb" % "duckdb_jdbc" % DUCKDB_JDBC_VERSION,
    Test / javaOptions += "--enable-native-access=ALL-UNNAMED",
    // engine-bench starts the JVMs it measures from its own class path, so `run` forks too
    Compile / run / fork          := true,
    Compile / run / baseDirectory := (
      ThisBuild / baseDirectory
    ).value,
    Compile / run / javaOptions += "--enable-native-access=ALL-UNNAMED",
    packMain :=
      Map(
        "cdp-bench"    -> "wvlet.lang.cdpbench.CdpBenchMain",
        "engine-bench" -> "wvlet.lang.engine.bench.EngineBenchMain"
      ),
    packJvmVersionSpecificOpts := benchJvmOpts(Seq("cdp-bench", "engine-bench"))
  )
  .dependsOn(runner.jvm, testUtil % Test)

def benchJvmOpts(programs: Seq[String]): Map[String, Map[Int, Seq[String]]] =
  programs
    .map(
      _ ->
        Map(
          25 -> Seq("--sun-misc-unsafe-memory-access=allow", "--enable-native-access=ALL-UNNAMED")
        )
    )
    .toMap

// The Scala.js linker owns its output directory and deletes unknown files on every link,
// so the hand-written type declarations of the TypeScript SDK are kept in types/ and
// copied back into lib/ after each link. The .link-mode marker records whether the
// current bundle is the fast (dev) or full (optimized) output, so the npm packaging
// guard can refuse to publish a dev bundle (#1894)
def copySdkTypeDeclarations(baseDir: File, linkMode: String): Unit =
  val sdkDir = baseDir / "sdks" / "typescript"
  IO.copyFile(sdkDir / "types" / "main.d.ts", sdkDir / "lib" / "main.d.ts")
  IO.copyFile(sdkDir / "types" / "README.md", sdkDir / "lib" / "README.md")
  IO.write(sdkDir / "lib" / ".link-mode", linkMode)

// Scala.js facade of the compiler for the TypeScript SDK. Lives inside sdks/typescript so the
// whole SDK — Scala.js facade, hand-written .d.ts, TypeScript wrapper, tests, and npm packaging —
// is a single directory tree; the linked bundle lands in sdks/typescript/lib next to it.
lazy val sdkJs = project
  .in(file("sdks/typescript/scalajs"))
  .enablePlugins(ScalaJSPlugin)
  .settings(
    buildSettings,
    noPublish,
    // noPublish disables IDE import; re-enable it so WvletJS.scala stays editable in IDEs
    ideSkipProject := false,
    name           := "wvlet-sdk-js",
    // Configure Scala.js output as ES module
    scalaJSLinkerConfig ~= {
      _.withModuleKind(ModuleKind.ESModule)
    },
    // Configure output directory
    Compile / fastLinkJS / scalaJSLinkerOutputDirectory :=
      (
        ThisBuild / baseDirectory
      ).value / "sdks" / "typescript" / "lib",
    Compile / fullLinkJS / scalaJSLinkerOutputDirectory :=
      (
        ThisBuild / baseDirectory
      ).value / "sdks" / "typescript" / "lib",
    Compile / fastLinkJS :=
      Def.uncached {
        val report =
          (
            Compile / fastLinkJS
          ).value
        copySdkTypeDeclarations(
          (
            ThisBuild / baseDirectory
          ).value,
          linkMode = "fast"
        )
        report
      },
    Compile / fullLinkJS :=
      Def.uncached {
        val report =
          (
            Compile / fullLinkJS
          ).value
        copySdkTypeDeclarations(
          (
            ThisBuild / baseDirectory
          ).value,
          linkMode = "full"
        )
        report
      }
  )
  .dependsOn(lang.js)

// The VS Code extension's query runner: the in-process engine in a worker, linked apart from sdkJs
// so that the language server doesn't load the engine
lazy val vscodeRunner = project
  .in(file("vscode-wvlet/scalajs"))
  .enablePlugins(ScalaJSPlugin)
  .settings(
    buildSettings,
    noPublish,
    ideSkipProject := false,
    name           := "wvlet-vscode-runner",
    libraryDependencies += scalajsJavaSecureRandom,
    scalaJSLinkerConfig ~= {
      _.withModuleKind(ModuleKind.ESModule)
    },
    Compile / fastLinkJS / scalaJSLinkerOutputDirectory :=
      (
        ThisBuild / baseDirectory
      ).value / "vscode-wvlet" / "lib",
    Compile / fullLinkJS / scalaJSLinkerOutputDirectory :=
      (
        ThisBuild / baseDirectory
      ).value / "vscode-wvlet" / "lib"
  )
  .dependsOn(runner.js)

// Cross-platform wvlet CLI surface. Same `version` / `compile` / `to_wvlet` / `run` commands
// across JVM, Node.js, and Scala Native. Depends on wvlet-runner's SHARED sources only
// (SqlConnector-based execution) — the JVM-only runtime (wvlet-server, flows, JDBC connectors)
// stays out of the JS/Native bundles. The full-featured `wvlet` JVM command (run / ui / REPL)
// is still produced by wvlet-cli, which can layer on top of this.
lazy val cliCore = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("wvlet-cli-core"))
  .settings(buildSettings, noPublish, name := "wvlet-cli-core")
  // REPL hooks shared by the JVM and Native, which both have threads
  .jvmSettings(jvmNativeSharedSources)
  .nativeSettings(jvmNativeSharedSources)
  .jsSettings(
    libraryDependencies += scalajsJavaSecureRandom,
    scalaJSUseMainModuleInitializer := true,
    Compile / mainClass             := Some("wvlet.lang.cli.WvletCliMain"),
    scalaJSLinkerConfig ~= {
      // The repo package.json sets "type": "module", so the linked .js must be an ES module.
      _.withModuleKind(ModuleKind.ESModule)
    },
    // Link directly into the npm package layout. `bin/wvlet.js` imports `lib/main.js`, so
    // `pnpm run build` (which calls `./sbt cliCoreJS/fullLinkJS`) drops the bundle straight
    // into the publishable folder.
    Compile / fastLinkJS / scalaJSLinkerOutputDirectory :=
      (
        ThisBuild / baseDirectory
      ).value / "sdks" / "cli-node" / "lib",
    Compile / fullLinkJS / scalaJSLinkerOutputDirectory :=
      (
        ThisBuild / baseDirectory
      ).value / "sdks" / "cli-node" / "lib"
  )
  .nativeSettings(
    // uni-native's resources (`uni_curl_shim.c`) are unconditionally compiled and linked into
    // every downstream Native binary, so their `curl_easy_*` references need `-lcurl` at the final
    // link step even when the `@link("curl")` extern object is unreachable. (libduckdb is not
    // linked: wvlet-lang loads it at runtime, see `wvlet_duckdb_loader.c`.)
    uniNativeCurlLinking
  )
  .dependsOn(lang, runner)

// JVM-only host for HTTP server bits that wvlet maintains. Hosts the few pieces uni doesn't
// ship (e.g. StaticContent).
lazy val httpServer = project
  .in(file("wvlet-http-server"))
  .settings(
    buildSettings,
    skipPublish,
    name                                   := "wvlet-http-server",
    libraryDependencies += "org.wvlet.uni" %% "uni" % UNI_VERSION
  )

lazy val server = project
  .in(file("wvlet-server"))
  .settings(
    buildSettings,
    skipPublish,
    name := "wvlet-server",
    // Route SLF4J calls (e.g. from JDBC drivers) into java.util.logging so they share the
    // same handler as wvlet.uni.log.
    libraryDependencies ++=
      Seq(
        "org.slf4j"  % "slf4j-jdk14" % "2.0.20",
        "org.duckdb" % "duckdb_jdbc" % DUCKDB_JDBC_VERSION % Test
      ),
    uniRestart / baseDirectory := (
      ThisBuild / baseDirectory
    ).value
  )
  .dependsOn(api.jvm, client.jvm, runner.jvm, oltp.jvm, httpServer, testUtil % Test, jdbc % Test)

// JDBC driver of the embedded engine: jdbc:wvlet:<folder>. `jdbc/allInOneJar` builds the single jar
// that DBeaver, DataGrip, and other tools load as a driver
lazy val jdbc = project
  .in(file("wvlet-jdbc"))
  .settings(
    buildSettings,
    name        := "wvlet-jdbc",
    description := "JDBC driver that runs the Wvlet engine in the application's process",
    allInOneJar :=
      Def.uncached {
        val conv = fileConverter.value
        val cp   =
          (
            Runtime / fullClasspath
          ).value.map(a => conv.toPath(a.data).toFile)
        AllInOneJar.write(
          cp,
          target.value / s"wvlet-jdbc-${version.value}-all.jar",
          streams.value.log
        )
      }
  )
  .dependsOn(runner.jvm)

// Hand-written uni-RPC clients live in wvlet-client/src/main/scala. The FrontendRPC shim
// aggregates the per-service clients so consumers see a single surface. Cross-builds for all
// three platforms so the runner's remote wvlet-server backend works from wvc and the Node CLI.
lazy val client = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("wvlet-client"))
  .settings(buildSettings, name := "wvlet-client")
  .jsSettings(libraryDependencies += scalajsJavaSecureRandom)
  .nativeSettings(uniNativeCurlLinking)
  .dependsOn(api)

import org.scalajs.linker.interface.OutputPatterns
import org.scalajs.linker.interface.StandardConfig
import org.scalajs.linker.interface.ModuleKind
import org.scalajs.linker.interface.ModuleSplitStyle

lazy val ui = project
  .enablePlugins(ScalaJSPlugin)
  .in(file("wvlet-ui"))
  .settings(
    buildSettings,
    skipPublish,
    rxHtmlSettings,
    name        := "wvlet-ui",
    description := "The server web UI's pages and shared UI components, tested in Chromium",
    // Run UI tests in headless Chromium via Playwright — gives real DOM APIs plus ES-module
    // support, unlike jsdom. Def.uncached wraps the JSEnv because it isn't JSON-serializable
    // and sbt 2 caches setting values by default.
    Test / jsEnv :=
      Def.uncached(
        new wvlet.uni.jsenv.playwright.PlaywrightJSEnv(browserName = "chromium", headless = true)
      ),
    libraryDependencies ++=
      Seq(
        "org.wvlet.uni" %% "uni"         % UNI_VERSION,
        "org.scala-js"  %% "scalajs-dom" % SCALAJS_DOM_VERSION
      )
  )
  .dependsOn(api.js, client.js)

// The web UI app `wvlet server` serves from web/ (see the cli pack settings)
lazy val uiMain = project
  // UniPlugin copies uni-ui.css out of the uni jar to uniUiCssFile after every compile
  .enablePlugins(ScalaJSPlugin, UniPlugin)
  .in(file("wvlet-ui-main"))
  .settings(
    buildSettings,
    skipPublish,
    uiSettings,
    name        := "wvlet-ui-main",
    description := "The web UI app of wvlet server"
  )
  .dependsOn(ui)

lazy val playground = project
  // UniPlugin copies uni-ui.css out of the uni jar to uniUiCssFile after every compile
  .enablePlugins(ScalaJSPlugin, UniPlugin)
  .in(file("wvlet-ui-playground"))
  .settings(
    buildSettings,
    skipPublish,
    uiSettings,
    name           := "wvlet-ui-playground",
    description    := "Online playground for wvlet",
    sampleQueryGen := {
      val libDir     = baseDirectory.value / "src/main/wvlet/Examples"
      val targetFile =
        (
          Compile / sourceManaged
        ).value /
          "wvlet/lang/ui/playground/SampleQuery.scala"
      val body = generateWvletLib(
        libDir,
        "wvlet.lang.ui.playground",
        "SampleQuery",
        Seq("wv", "sql")
      )
      state.value.log.debug(s"Generating SampleQuery.scala:\n${body}")
      IO.write(targetFile, body)
      Seq(targetFile)
    },
    Compile / sourceGenerators += sampleQueryGen.taskValue
  )
  // Queries run on the in-process columnar engine, in the browser
  .dependsOn(ui, lang.js, engine.js, runner.js)

// The engine-only module the docs site loads when a reader runs an example; see
// website/src/theme/CodeBlock
lazy val docsRunner = project
  .enablePlugins(ScalaJSPlugin)
  .in(file("wvlet-ui-docs-runner"))
  .settings(
    buildSettings,
    skipPublish,
    name           := "wvlet-ui-docs-runner",
    description    := "Runs the runnable examples of the docs site on the in-browser engine",
    Test / jsEnv   := Def.uncached(new org.scalajs.jsenv.nodejs.NodeJSEnv()),
    docExamplesGen := {
      val docsDir =
        (
          ThisBuild / baseDirectory
        ).value / "website" / "docs"
      val targetFile =
        (
          Test / sourceManaged
        ).value / "wvlet/lang/ui/docs/DocExamples.scala"
      IO.write(targetFile, generateDocExamples(docsDir))
      Seq(targetFile)
    },
    Test / sourceGenerators += docExamplesGen.taskValue,
    scalaJSLinkerConfig ~= {
      _.withCheckIR(true).withModuleKind(ModuleKind.ESModule)
    }
  )
  .dependsOn(playground)

// uni's rx-html embeds plain strings and DOM nodes as element children through `given
// Conversion`s (wvlet.uni.dom.all.stringToDomNode etc.), which Scala 3 gates behind the
// implicitConversions language feature. Enable it for the UI modules here rather than importing
// scala.language.implicitConversions in every component file.
val rxHtmlSettings: Seq[Setting[?]] = Seq(scalacOptions += "-language:implicitConversions")

def uiSettings: Seq[Setting[?]] =
  rxHtmlSettings ++
    Seq(
      Test / jsEnv                    := Def.uncached(new org.scalajs.jsenv.nodejs.NodeJSEnv()),
      scalaJSUseMainModuleInitializer := true,
      // main.js of the Vite apps imports this path
      uniUiCssFile := baseDirectory.value / "target" / "uni-ui.css",
      scalaJSLinkerConfig ~= {
        linkerConfig(_)
      }
    )

def linkerConfig(config: StandardConfig): StandardConfig = config
  // Check IR works properly since Scala.js 1.23.0 https://github.com/scala-js/scala-js/pull/4867
  .withCheckIR(true)
  .withSourceMap(true)
  .withModuleKind(ModuleKind.ESModule)
  .withModuleSplitStyle(ModuleSplitStyle.SmallModulesFor(List("wvlet.lang.ui")))

// For experimental projects
lazy val labs = project
  .in(file("wvlet-labs"))
  .settings(
    buildSettings,
    noPublish,
    // Override noPublish setting to allow IDEA import
    ideSkipProject := false,
    name           := "wvlet-labs",
    libraryDependencies ++=
      Seq(
        "org.duckdb" % "duckdb_jdbc" % DUCKDB_JDBC_VERSION,
        // Baseline for ParserBench; kept in this unpublished module so it never reaches lang
        "io.trino" % "trino-parser" % TRINO_VERSION
      ),
    Compile / run / fork := true,
    Compile / run / javaOptions ++= Seq("-Xms4g", "-Xmx4g")
  )
  .dependsOn(lang.jvm)
