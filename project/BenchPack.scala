import sbt.*
import sbt.Keys.*
import sjsonnew.BasicJsonProtocol.*
import xerial.sbt.pack.PackPlugin.autoImport.*

/**
  * Packaging of the benchmark commands. `bench/pack` writes `cdp-bench` and `engine-bench`, and
  * `engineGpu/pack` writes `engine-bench` with cudf on its class path, for `--gpu`.
  */
object BenchPack:
  private val jvmOpts = Map(
    25 -> Seq("--sun-misc-unsafe-memory-access=allow", "--enable-native-access=ALL-UNNAMED")
  )

  private val engineBench = "engine-bench" -> "wvlet.lang.engine.bench.EngineBenchMain"

  /**
    * wvlet-bench: engine-bench starts the JVMs it measures from its own class path, so `run` forks
    */
  val settings: Seq[Setting[?]] = Seq(
    packMain := Map("cdp-bench" -> "wvlet.lang.cdpbench.CdpBenchMain", engineBench),
    packJvmVersionSpecificOpts := Map("cdp-bench" -> jvmOpts, "engine-bench" -> jvmOpts),
    run / fork                 := true,
    run / baseDirectory        := (ThisBuild / baseDirectory).value,
    run / javaOptions += "--enable-native-access=ALL-UNNAMED"
  )

  /**
    * wvlet-engine-gpu: wvlet-bench is a runtime-only dependency, so the GPU plugin jar
    * (packGpuPlugin) doesn't change
    */
  val gpuSettings: Seq[Setting[?]] = Seq(
    packMain                   := Map(engineBench),
    packJvmVersionSpecificOpts := Map("engine-bench" -> jvmOpts),
    packIncludedProjectScopes  := Seq("compile->", "runtime->")
  )

end BenchPack
