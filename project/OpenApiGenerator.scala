import sbt.*
import sbt.Keys.*

/**
  * OpenAPI Generator for tests that generate a client. It is one jar with everything in it, so it
  * stays off the test classpath: tests run it as a program, from the path in the resource
  * `openapi-generator.path`
  */
object OpenApiGenerator:
  private val Tool = config("openapi-generator").hide

  val settings: Seq[Setting[?]] = Seq(
    ivyConfigurations += Tool,
    libraryDependencies += "org.openapitools" % "openapi-generator-cli" % "7.29.0" % Tool,
    Test / resourceGenerators +=
      Def
        .task {
          val jar  = update.value.select(configurationFilter(Tool.name)).head
          val file = (Test / resourceManaged).value / "openapi-generator.path"
          IO.write(file, jar.getAbsolutePath)
          Seq(file)
        }
        .taskValue
  )
