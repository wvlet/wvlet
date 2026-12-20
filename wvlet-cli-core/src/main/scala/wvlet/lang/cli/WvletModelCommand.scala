package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.fusion.ExtractionReport
import wvlet.lang.compiler.fusion.FusedModel
import wvlet.lang.compiler.fusion.FusedQuery
import wvlet.lang.compiler.fusion.ModelExtractor
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

/**
  * The `wvlet model` group, shared by the JVM, npm, and Native CLIs. `wvlet model extract` reads
  * query files and proposes shared models for the work they repeat, with each query rewritten to
  * read its model ([[ModelExtractor]]).
  */
class WvletModelCommand(opts: WvletCliGlobalOption):

  @command(description = "Show the usage of model commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet model extract <.wv or .sql files and folders> [-o <output folder>] [--verify]"
  )

  @command(description =
    "Propose shared models for the scans, joins, and aggregations that several queries repeat, with the queries rewritten to read them"
  )
  def extract(
      @argument(description = "Query files (.wv, .sql) and folders to read")
      paths: Seq[String] = Nil,
      @option(prefix = "-o,--output", description = "Write the models and rewritten queries here")
      output: Option[String] = None,
      @option(prefix = "--force", description = "Overwrite files in a non-empty output folder")
      force: Boolean = false,
      @option(
        prefix = "--verify",
        description =
          "Run each query and its rewrite on the profile (-p, -t; DuckDB by default) and compare their rows"
      )
      verify: Boolean = false,
      @option(prefix = "-p,--profile", description = "Profile name to verify on")
      profile: Option[String] = None,
      @option(prefix = "-t,--target", description = "Engine to verify on: duckdb, trino, ...")
      target: Option[String] = None
  ): Unit =
    if paths.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("Give the query files or folders to read")
    val report = ModelExtractor.extract(ModelExtractor.readInputs(paths))
    println(report.render)
    output
      .filter(_.nonEmpty)
      .foreach { out =>
        val written = ModelExtractor.write(report, out, force)
        println(s"-- Wrote ${written.size} files to ${out.stripSuffix("/")}")
      }
    if verify then
      val p = WvletCliCompileOption(profile = profile, targetDBType = target).resolveProfile(
        Profile.defaultDuckDBProfile
      )
      val failed = WvletModelCommand.verify(report, WvletCli(opts), p)
      if failed > 0 then
        throw StatusCode
          .TEST_FAILED
          .newException(s"${failed} rewritten queries returned other rows than the original")

  end extract

end WvletModelCommand

object WvletModelCommand:
  /**
    * Run each fused query and its rewrite on `profile` and print whether they return the same rows,
    * as multisets; returns the number that don't
    */
  def verify(report: ExtractionReport, cli: WvletCli, profile: Profile): Int =
    val gen    = WvletGenerator()
    var failed = 0
    for
      m <- report.models
      q <- m.queries
    do
      val original =
        q.block.source.file match
          case Some(f) =>
            WvletCliCompileOption().withFile(f)
          case None =>
            WvletCliCompileOption().withQuery(gen.print(q.block.source.query))
      val rewritten = WvletCliCompileOption().withQuery(
        s"${gen.print(m.modelDef)}\n\n${gen.print(q.rewritten)}"
      )
      val expected = rowsOf(cli.runAllRows(original, profile))
      val actual   = rowsOf(cli.runAllRows(rewritten, profile))
      if expected == actual then
        println(s"-- Verified ${q.block.source.name}: the same ${expected.size} rows")
      else
        failed += 1
        println(
          s"-- MISMATCH ${q.block.source.name}: ${expected.size} rows, but ${actual.size} " +
            s"rows reading ${m.name}"
        )
    failed

  /** The rows of the last table of a result, as sorted text */
  private def rowsOf(r: wvlet.lang.runner.QueryResult): List[String] =
    WvletCliCommands.throwFirstError(r)
    WvletCliCommands
      .lastTableRows(r)
      .map { t =>
        t.positionalRows
          .getOrElse(t.rows.map(_.values.toIndexedSeq))
          .map(_.map(v => String.valueOf(v)).mkString("\u0001"))
          .toList
          .sorted
      }
      .getOrElse(Nil)

end WvletModelCommand
