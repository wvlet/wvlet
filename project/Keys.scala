import sbt.*

// Task keys placed in the meta-build (project/) so `@transient` is honored by the sbt macro;
// sbt 2's cached-task detector otherwise rejects Seq[File] outputs on keys declared inside
// build.sbt itself.
object WvletBuildKeys:

  @transient
  lazy val stdlibGen = taskKey[Seq[File]]("Generate stdlib.scala from wvlet-stdlib .wv files")

  @transient
  lazy val skillGen = taskKey[Seq[File]](
    "Generate BundledSkill.scala from the AI-agent skill in plugins/wvlet/skills/wvlet"
  )

  @transient
  lazy val sampleQueryGen = taskKey[Seq[File]]("Generate SampleQuery.scala for the playground")

  @transient
  lazy val docExamplesGen = taskKey[Seq[File]](
    "Generate DocExamples.scala from the runnable examples of the docs site"
  )

  @transient
  lazy val packGpuPlugin = taskKey[Seq[File]](
    "The GPU accelerator jar for the CLI package's plugins/gpu, when CUDF_JAR is set"
  )

  @transient
  lazy val packUiAssets = taskKey[Unit](
    "Install pnpm deps, link uiMain via fullLinkJS, and run Vite build-ui"
  )

  @transient
  lazy val allInOneJar = taskKey[File](
    "One jar holding the project and its runtime dependencies, for tools that take one driver jar"
  )

end WvletBuildKeys
