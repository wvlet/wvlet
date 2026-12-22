import sbt.*

/**
  * In-process real PostgreSQL for run-store tests (no Docker needed). Its binaries are resolved as
  * jar dependencies per platform, so tests run offline after the first sbt update
  */
object EmbeddedPostgres:
  private val platforms = Seq("darwin-arm64v8", "linux-amd64", "linux-arm64v8")

  val testLibraries: Seq[ModuleID] =
    ("io.zonky.test" % "embedded-postgres" % "2.2.3" % Test) +:
      platforms.map(p =>
        "io.zonky.test.postgres" % s"embedded-postgres-binaries-${p}" % "19.0.0" % Test
      )
