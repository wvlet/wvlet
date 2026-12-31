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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.nio.charset.StandardCharsets

/**
  * Workspace operations at 10^3–10^5 files and with a long history, locally or on an object store.
  * Runs only with the marker file `target/lstore-workspace-bench`, whose `key=value` lines choose:
  *   - `store`: `local` (default) or `s3://bucket/prefix`, with `profile` and `region`
  *   - `sizes`: workspace sizes in files (default `1000,10000,100000`)
  *   - `commits`: commits of the history run (default 10000), over `history_files` files (1000)
  *   - `steps`: the steps to run, any of `size,history` (default both)
  *   - `working_copy=false`: leave out the working-copy steps of the size runs
  *
  * Writes the numbers to `target/lstore-workspace-bench.txt`
  */
class WorkspaceScaleBenchTest extends UniTest:
  private val marker = IOPath.parse("target/lstore-workspace-bench")

  private def timed[A](body: => A): (A, Double) =
    val start = System.nanoTime()
    val a     = body
    (a, (System.nanoTime() - start) / 1e6)

  private def heapMB(): Double =
    val r = Runtime.getRuntime
    for _ <- 0 until 3 do
      System.gc()
      Thread.sleep(50)
    (r.totalMemory() - r.freeMemory()) / 1e6

  private def text(i: Int, rev: Int): Array[Byte] =
    val lines = (0 until 8).map(l =>
      if l == (rev % 8) then
        s"line ${l} of file ${i} at revision ${rev}"
      else
        s"line ${l} of file ${i}"
    )
    (lines.mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8)

  private def pathOf(i: Int): String = f"d${i / 100}%04d/f${i}%06d.md"

  test("should report workspace operation times at scale") {
    if !FileSystem.exists(marker) then
      skip("Create target/lstore-workspace-bench to run")
    val conf =
      String(FileSystem.readBytes(marker), "UTF-8")
        .linesIterator
        .map(_.trim)
        .filter(l => l.nonEmpty && !l.startsWith("#") && l.contains('='))
        .map(l => l.substring(0, l.indexOf('=')).trim -> l.substring(l.indexOf('=') + 1).trim)
        .toMap
    def ints(key: String, default: String) =
      conf.getOrElse(key, default).split(",").map(_.trim.toInt).toSeq
    val sizes        = ints("sizes", "1000,10000,100000")
    val commits      = ints("commits", "10000").head
    val historyFiles = ints("history_files", "1000").head
    val steps        = conf.getOrElse("steps", "size,history").split(",").map(_.trim).toSet
    val run          = ULID.newULIDString.toLowerCase
    val store        = conf.getOrElse("store", "local")
    val local        = store == "local"
    val base         =
      if local then
        s"${FileSystem.currentDirectory}/target/lstore-workspace-bench-db/${run}"
      else
        s"${store.stripSuffix("/")}/${run}"
    val opts: DatabaseStoreOptions =
      if local then
        DatabaseStoreOptions.default
      else
        DatabaseStoreOptions(profile = conf.get("profile"), region = conf.get("region"))
    val wcBase = FileSystem.currentDirectory / s"target/lstore-workspace-bench-wc/${run}"

    val out = StringBuilder()
    out ++= s"store: ${store} (run ${run})\n"
    def line(s: String): Unit =
      info(s)
      out ++= s + "\n"
    def warehouse(root: String): LogWarehouse =
      new LogWarehouse(root, LogWarehouse.openOrCreate(root, opts))
    def flush(): Unit = FileSystem.writeString(
      IOPath.parse("target/lstore-workspace-bench.txt"),
      out.toString
    )

    try
      if steps.contains("size") then
        for n <- sizes do
          val root = s"${base}/n${n}"
          val w    = warehouse(root)
          w.createWorkspace("ws", Map.empty, ifNotExists = false)
          val files                = (0 until n).map(i => Upload(pathOf(i), text(i, 0)))
          val (_, importMs)        = timed(w.putFiles("ws", files, Some("import")))
          val importSeq            = w.catalog.head
          val (root0, rootMs)      = timed(w.compactNow())
          val storage              = LogDatabases.storage(root, opts)
          val heap0                = heapMB()
          val (opened, openMs)     = timed(LogWarehouse.open(root, opts))
          val heap1                = heapMB()
          val (replayed, replayMs) = timed(LogCatalog.open(storage, maxRootSeq = 0L))
          val other                = new LogWarehouse(root, opened)
          val (_, prefixMs)        = timed(
            other.workspaceFiles("ws", other.catalog.head, Some("d0007/**"), "t")
          )
          // Another folder, after the first listing warmed up the reads
          val (_, prefix2Ms) = timed(
            other.workspaceFiles("ws", other.catalog.head, Some("d0003/**"), "t")
          )
          val (_, lsAllMs) = timed(other.workspaceFiles("ws", other.catalog.head, None, "t"))
          val (_, readMs)  = timed(other.readFile("ws", pathOf(n / 2), other.catalog.head))
          val puts         = 10
          val (_, putMs)   = timed(
            (0 until puts).foreach(k =>
              w.putFiles("ws", Seq(Upload(pathOf(k * 7), text(k * 7, 1))), None)
            )
          )
          val (_, removeMs)  = timed(w.removeFiles("ws", Seq(pathOf(n - 1)), None))
          val (_, catchUpMs) = timed(opened.head)
          line(
            f"n=${n}%7d import ${importMs}%9.1f ms, root ${rootMs}%9.1f ms, open ${openMs}%8.1f ms " +
              f"(heap +${heap1 -
                  heap0}%.1f MB), replay ${replayMs}%8.1f ms, ls prefix ${prefixMs}%7.1f ms (another ${prefix2Ms}%7.1f), " +
              f"ls all ${lsAllMs}%8.1f ms, read ${readMs}%6.1f ms, put1 ${putMs / puts}%7.1f ms, " +
              f"rm1 ${removeMs}%7.1f ms, catch-up(12) ${catchUpMs}%7.1f ms"
          )
          flush()
          // A working copy, unless `working_copy=false`
          if conf.get("working_copy").forall(_ != "false") then
            val dir           = wcBase / s"n${n}"
            val (wc, cloneMs) = timed(
              WorkingCopy.clone(root, "ws", dir, profile = opts.profile, options = _ => opts)
            )
            val (_, statusMs)  = timed(wc.status())
            val (_, status2Ms) = timed(wc.status())
            FileSystem.writeBytes(dir / pathOf(3), text(3, 5))
            val (_, statusEditMs) = timed(wc.status())
            val (_, wcDiffMs)     = timed(wc.diff())
            val (_, commitMs)     = timed(wc.commit(Some("edit")))
            w.putFiles("ws", Seq(Upload(pathOf(11), text(11, 6))), None)
            val (_, pullMs) = timed(wc.pull())
            line(
              f"         clone ${cloneMs}%9.1f ms, status ${statusMs}%8.1f ms (again ${status2Ms}%8.1f), " +
                f"status 1 edit ${statusEditMs}%8.1f ms, wc diff ${wcDiffMs}%7.1f ms, commit ${commitMs}%8.1f ms, " +
                f"pull ${pullMs}%8.1f ms"
            )
            flush()
          // Diffs, merges, blame, log, expiry
          val head         = w.catalog.head
          val (_, diff1Ms) = timed(w.workspaceChanges("ws", head - 1, head, net = true, "d"))
          val (_, diffAMs) = timed(w.workspaceChanges("ws", importSeq - 1, head, net = true, "d"))
          w.catalog.createBranch("dev")
          val dev = warehouse(root)
          dev.useBranch("dev")
          dev.putFiles("ws", Seq(Upload(pathOf(21), text(21, 7))), None)
          w.putFiles("ws", Seq(Upload(pathOf(22), text(22, 7))), None)
          val (_, mergeMs) = timed(w.mergeBranch("dev", None, Some("merge")))
          val (_, blameMs) = timed(
            w.workspaceFiles("ws", w.catalog.head, Some(pathOf(3)), "b", Some("blame"))
          )
          val (_, logMs)    = timed(w.workspaceLog("ws", "l", Some(pathOf(3))))
          val (_, root2Ms)  = timed(w.compactNow())
          val (_, hashMs)   = timed(CatalogStateHash.of(w.catalog.latest))
          val (_, expireMs) = timed(w.expireNow())
          line(
            f"         diff 1 commit ${diff1Ms}%7.1f ms, diff all ${diffAMs}%8.1f ms, merge 1+1 ${mergeMs}%8.1f ms, " +
              f"blame 1 file ${blameMs}%7.1f ms, log 1 path ${logMs}%7.1f ms, root again ${root2Ms}%8.1f ms, " +
              f"state hash ${hashMs}%7.1f ms, expire ${expireMs}%8.1f ms"
          )
          flush()
        end for
      end if

      if steps.contains("history") then
        val root = s"${base}/history"
        val w    = warehouse(root)
        w.createWorkspace("ws", Map.empty, ifNotExists = false)
        w.putFiles(
          "ws",
          (0 until historyFiles).map(i => Upload(pathOf(i), text(i, 0))),
          Some("import")
        )
        val start       = w.catalog.head
        val (_, histMs) = timed(
          (1 to commits).foreach(k =>
            val i = k % historyFiles
            w.putFiles("ws", Seq(Upload(pathOf(i), text(i, k))), Some(s"c${k}"))
          )
        )
        val storage       = LogDatabases.storage(root, opts)
        val heap0         = heapMB()
        val (_, replayMs) = timed(LogCatalog.open(storage, maxRootSeq = 0L))
        val heap1         = heapMB()
        val (_, rootMs)   = timed(w.compactNow())
        val (_, openMs)   = timed(LogWarehouse.open(root, opts))
        val (_, logMs)    = timed(w.workspaceLog("ws", "l", Some(pathOf(3))))
        val (_, logAllMs) = timed(w.workspaceLog("ws", "l", None))
        val (_, blameMs)  = timed(
          w.workspaceFiles("ws", w.catalog.head, Some(pathOf(3)), "b", Some("blame"))
        )
        val (_, diffMs)   = timed(w.workspaceChanges("ws", start, w.catalog.head, net = true, "d"))
        val (_, expireMs) = timed(w.expireNow())
        line(
          f"history ${commits}%6d commits over ${historyFiles} files: ${histMs /
              commits}%6.2f ms/commit, " +
            f"replay ${replayMs}%8.1f ms (heap +${heap1 -
                heap0}%.1f MB), root ${rootMs}%8.1f ms, " +
            f"open ${openMs}%8.1f ms, log 1 path ${logMs}%8.1f ms, log all ${logAllMs}%8.1f ms, " +
            f"blame 1 file ${blameMs}%8.1f ms, diff all ${diffMs}%8.1f ms, expire ${expireMs}%8.1f ms"
        )
        flush()
      end if
    finally
      if local then
        FileSystem.deleteRecursively(IOPath.parse(base))
        FileSystem.deleteRecursively(wcBase)
      else
        val all = LogDatabases.storage(base, opts)
        all.deleteAll(all.list("", limit = Int.MaxValue))
    end try
    flush()
  }

end WorkspaceScaleBenchTest
