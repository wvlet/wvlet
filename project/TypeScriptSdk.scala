import org.scalajs.linker.interface.ModuleKind
import org.scalajs.sbtplugin.ScalaJSPlugin.autoImport.*
import sbt.*
import sbt.Keys.*

/** Links the Scala.js bundles of the TypeScript SDK (sdks/typescript) */
object TypeScriptSdk:

  /**
    * Link an ES module into the folder `dir` of the SDK, and copy hand-written files of its types/
    * folder there, as (source -> target) names. The linker owns the folder and deletes unknown
    * files on every link, so they can't live in it. The .link-mode marker records whether the
    * bundle is the fast (dev) or full (optimized) output, so that the npm packaging guard refuses a
    * dev bundle (#1894)
    */
  def linkInto(dir: String, copies: (String, String)*): Seq[Setting[?]] =
    def copyTypes(baseDir: File, linkMode: String): Unit =
      val sdkDir = baseDir / "sdks" / "typescript"
      copies.foreach { case (from, to) =>
        IO.copyFile(sdkDir / "types" / from, sdkDir / dir / to)
      }
      IO.write(sdkDir / dir / ".link-mode", linkMode)

    Seq(
      scalaJSLinkerConfig ~= {
        _.withModuleKind(ModuleKind.ESModule)
      },
      Compile / fastLinkJS / scalaJSLinkerOutputDirectory :=
        (ThisBuild / baseDirectory).value / "sdks" / "typescript" / dir,
      Compile / fullLinkJS / scalaJSLinkerOutputDirectory :=
        (ThisBuild / baseDirectory).value / "sdks" / "typescript" / dir,
      Compile / fastLinkJS :=
        Def.uncached {
          val report = (Compile / fastLinkJS).value
          copyTypes((ThisBuild / baseDirectory).value, "fast")
          report
        },
      Compile / fullLinkJS :=
        Def.uncached {
          val report = (Compile / fullLinkJS).value
          copyTypes((ThisBuild / baseDirectory).value, "full")
          report
        }
    )

end TypeScriptSdk
