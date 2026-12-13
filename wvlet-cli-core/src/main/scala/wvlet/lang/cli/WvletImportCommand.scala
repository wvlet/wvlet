package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.dbt.DbtImporter
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

/**
  * The `wvlet import` group, shared by the JVM, npm, and Native CLIs: converts projects of other
  * tools into Wvlet. `wvlet import dbt <project> -o <folder>` writes a folder of Wvlet models.
  */
class WvletImportCommand(opts: WvletCliGlobalOption):

  @command(description = "Show the usage of import commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet import dbt <dbt project folder> -o <output folder> [--force]"
  )

  @command(description =
    "Convert a dbt project into a folder of Wvlet models, seeds, and data tests, with a report of what needs a manual fix"
  )
  def dbt(
      @argument(description = "The dbt project folder, which has dbt_project.yml")
      project: String,
      @option(prefix = "-o,--output", description = "The folder to write the Wvlet project to")
      output: Option[String] = None,
      @option(prefix = "--force", description = "Overwrite files in a non-empty output folder")
      force: Boolean = false
  ): Unit =
    val out = output
      .filter(_.nonEmpty)
      .getOrElse(
        throw StatusCode.INVALID_ARGUMENT.newException("Give the output folder with -o <folder>")
      )
    val result = DbtImporter.importProject(project)
    DbtImporter.write(result, out, force)
    println(result.summary(out.stripSuffix("/")))

end WvletImportCommand
