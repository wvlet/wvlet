/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine
package bench

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.distributed.HttpCluster
import wvlet.lang.model.plan.Relation
import wvlet.uni.log.LogSupport

import java.io.File
import java.nio.file.Files
import java.nio.file.StandardOpenOption

/**
  * `engine-bench dist --write-to`: a `save to` of one query's rows to new tables of an L-Store
  * database, written by the workers and, unless skipped, by this process alone. After each write,
  * the table must have the query's rows by count and by per-column aggregates.
  */
private[bench] object DistributedWriteBench extends LogSupport:
  private val Header = "writer\trun\tms\trows\tfiles\tbytes\tmb_per_s\tmatched"

  def run(
      opts: DistBenchOption,
      cluster: HttpCluster,
      local: WvletEngine,
      dist: WvletEngine,
      outDir: File
  ): Unit =
    val (query, context) = compile(opts.writeQuery)
    val s3               =
      opts
        .s3Endpoint
        .fold(S3Settings.default)(S3Settings.default.withPathStyle(true).withEndpoint(_))
    val warehouse = LogWarehouse(opts.writeTo, s3 = s3)
    val writer    = TableWriter(local, _ => Some(warehouse))
    val out       = File(outDir, "write.tsv").toPath
    Files.writeString(out, Header + "\n")
    val source = summary(local, opts.writeQuery)
    // Of this run of the bench, so that another run can use the database again
    val prefix  = s"w${System.currentTimeMillis()}"
    val writers =
      if opts.skipLocal then
        Seq("cluster" -> dist)
      else
        Seq("cluster" -> dist, "local" -> local)
    // Run 0 warms up
    for
      run            <- 0 to opts.runs
      (name, engine) <- writers
    do
      opts.runBeforeQuery(name)
      val table    = s"${prefix}_${name}_${run}"
      val queries  = cluster.stats.queries.get()
      val returned = cluster.stats.resultRows.get()
      val start    = System.nanoTime()
      writer.saveTo(table, query, writeEngine = engine)(using context)
      val ms = (System.nanoTime() - start) / 1_000_000
      if engine eq dist then
        if cluster.stats.queries.get() == queries then
          throw BenchFailed(
            s"${table} was written without the workers. Try --disable distributed_mode_selection"
          )
        if cluster.stats.resultRows.get() != returned then
          throw BenchFailed(s"The workers didn't write ${table}: its rows came to this process")
        if cluster.stats.lostWorkers.get() != 0L then
          throw BenchFailed(s"${cluster.stats.lostWorkers.get()} workers were lost")
      val view    = warehouse.catalog.latest
      val files   = view.files(view.tableNamed(table, None).get._1).map(_._2.file)
      val bytes   = files.map(_.bytes).sum
      val matched = summary(local, s"from ${table}") == source
      val line    =
        s"${name}\t${run}\t${ms}\t${files.map(_.rows).sum}\t${files.size}\t${bytes}\t" +
          f"${bytes / 1e3 / ms.max(1)}%.0f\t${matched}"
      info(line)
      Files.writeString(out, line + "\n", StandardOpenOption.APPEND)
      if !matched then
        throw BenchFailed(s"${table} doesn't have the rows of ${opts.writeQuery}")
    end for
    info(s"Wrote ${out}")

  end run

  private def compile(query: String): (Relation, Context) =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
      .compileSingleUnit(unit)
    if r.hasFailures then
      throw BenchFailed(s"--write-query: ${r.failureReport.values.mkString("\n")}")
    val q = BenchmarkQueries
      .queryOf(unit)
      .getOrElse(throw BenchFailed(s"--write-query is not a query: ${query}"))
    (GenSQL.expand(q, r.context), r.context)

  // The number of rows, and each column's count and extremes, and sum if that doesn't
  // depend on the order of the rows, as a sum of doubles does
  private def summary(engine: WvletEngine, query: String): Seq[String] =
    val (none, context) = compile(s"${query}\nlimit 0")
    val columns         = engine.execute(none)(using context).schema.fields
    val aggregates      = columns
      .zipWithIndex
      .flatMap { (f, i) =>
        val sum = Option.when(f.ptype.isIntegral || f.ptype.isDecimal)("sum" -> "s")
        (Seq("count" -> "c", "min" -> "l", "max" -> "h") ++ sum).map((fn, k) =>
          s"`${f.name}`.${fn} as ${k}${i}"
        )
      }
    val (q, ctx) = compile(s"${query}\nagg _.count as n, ${aggregates.mkString(", ")}")
    engine.execute(q)(using ctx).toExternalRows().map(_.mkString("|"))

end DistributedWriteBench
