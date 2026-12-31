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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.LogWorkspaces
import wvlet.lang.engine.catalog.lstore.StagedMerges
import wvlet.lang.engine.catalog.lstore.WorkingCopy
import wvlet.lang.engine.catalog.lstore.WorkspaceMerge
import wvlet.lang.engine.catalog.lstore.WorkspaceMount
import wvlet.lang.engine.catalog.lstore.WorkspaceRebase
import wvlet.lang.engine.catalog.lstore.git.GitSync
import wvlet.lang.engine.catalog.lstore.git.GitSyncLoop
import wvlet.lang.runner.compat.Sleep
import wvlet.lang.lstore.LogBranches
import wvlet.lang.runner.engine.EngineTableRows
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.skill.SkillEnv
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON

/**
  * `wvlet workspace ls|get|put|rm|log|diff <database> <workspace>`: the files of an L-Store
  * workspace from a shell, one command per read or commit; and `clone`, `status`, `diff`, `commit`,
  * `pull`, `checkout`, and `resolve` for a local folder synced with a workspace branch
  * ([[WorkingCopy]]). Shared by the JVM, npm, and Native CLIs
  */
class WvletWorkspaceCommand(opts: WvletCliGlobalOption):
  import WvletWorkspaceCommand.*

  @command(description = "Show the usage of workspace commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet workspace (ls|get|put|rm|log|diff|blame|repack) <database path> <workspace> ... " +
      "[--aws-profile <name>]\n" +
      "       wvlet workspace create <database path> <workspace> [--template source|cache]\n" +
      "       wvlet workspace merge <database path> <branch> [--into <branch>] [-m <message>] " +
      "[--resolver <command>]\n" +
      "       wvlet workspace merge-conflicts <database path> [--into <branch>]\n" +
      "       wvlet workspace merge-resolve <database path> <workspace> <path> " +
      "(--ours|--theirs|--base|--file <file>) [--into <branch>] [--merge <id>]\n" +
      "       wvlet workspace merge-resolve <database path> --resolver <command> [--into <branch>]\n" +
      "       wvlet workspace merge-abort <database path> [<id>] [--into <branch>]\n" +
      "       wvlet workspace revert <database path> <version>[.<tx>] [--into <branch>]\n" +
      "       wvlet workspace cherry-pick <database path> <version>[.<tx>] [--from <branch>] " +
      "[--into <branch>]\n" +
      "       wvlet workspace rebase <database path> <branch> [--onto <branch>] [--as <branch>]\n" +
      "       wvlet workspace sync <database path> <workspace> --remote <git url> " +
      "[--branch <git branch>] [--via git|api] [--allow-unrelated] [--every 1m] [--follow]\n" +
      "       wvlet workspace clone <database path> <workspace> [<folder>] [--branch b] [--lazy]\n" +
      "       wvlet workspace fetch [<glob>...] [--dir <folder>]\n" +
      "       wvlet workspace mount <database path> <workspace> <folder> [--branch b|--fork b|" +
      "--at v|--snapshot s] [--read-only] [--lazy] [--checkpoint 30s|manual] [--resolver <command>]\n" +
      "       wvlet workspace (checkpoint [-m <message>]|unmount) [--dir <folder>]\n" +
      "       wvlet workspace (status|diff|commit -m <message>|pull|checkout <branch>|" +
      "branch <name>|merge <branch>|log [<path>]|blame [<glob>]|resolve <path>... [--theirs]) [--dir <folder>]"
  )

  @command(description = "Copy a workspace branch into a local folder to edit and commit")
  def clone(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @argument(description =
        "The folder to create (missing or empty); default: the workspace name"
      )
      dir: Option[String] = None,
      @option(prefix = "--branch", description = "The branch to follow (default: main)")
      branch: Option[String] = None,
      @option(prefix = "--at", description = "The version to start from (default: the latest)")
      at: Option[Long] = None,
      @option(
        prefix = "--lazy",
        description = "Leave files of 256 KB or more out until fetched (wvlet workspace fetch)"
      )
      lazyFiles: Boolean = false,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val folder = dir.getOrElse(workspace.substring(workspace.lastIndexOf('.') + 1))
    val wc     = WorkingCopy.clone(
      database,
      workspace,
      IOPath.parse(folder),
      branch.getOrElse(LogBranches.Main),
      at,
      profile,
      WvletCatalogCompactCommand.options,
      lazyFiles
    )
    println(s"Cloned ${workspace} (branch ${wc.branch}, version ${wc.base}) into ${folder}")

  end clone

  @command(description =
    "Mount a workspace into a folder and commit its edits as checkpoints until unmounted"
  )
  def mount(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @argument(description =
        "The folder: missing or empty to clone into, or a folder this workspace was mounted in"
      )
      dir: String,
      @option(prefix = "--branch", description = "The branch to follow (default: main)")
      branch: Option[String] = None,
      @option(prefix = "--fork", description = "Create this branch from --branch and follow it")
      fork: Option[String] = None,
      @option(prefix = "--at", description = "Mount this version, read-only")
      at: Option[Long] = None,
      @option(prefix = "--snapshot", description = "Mount this snapshot's version, read-only")
      snapshot: Option[String] = None,
      @option(prefix = "--read-only", description = "Follow the branch without committing")
      readOnly: Boolean = false,
      @option(
        prefix = "--lazy",
        description = "Leave files of 256 KB or more out until fetched (wvlet workspace fetch)"
      )
      lazyFiles: Boolean = false,
      @option(
        prefix = "--checkpoint",
        description =
          "Quiet time before a checkpoint commit: 500ms, 30s, 5m, or manual (default: 30s)"
      )
      checkpoint: Option[String] = None,
      @option(
        prefix = "--resolver",
        description = "Settle conflicting checkpoints with this command (a merge resolver)"
      )
      resolver: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    if !WvletMountCompat.supported then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException("wvlet workspace mount needs the JVM or native CLI")
    val options = WorkspaceMount.Options(
      checkpointMillis = checkpoint.fold(Some(30000L))(parseInterval),
      resolver = resolver
    )
    val m = WorkspaceMount.open(
      WorkspaceMount.Spec(
        database,
        workspace,
        IOPath.parse(dir),
        branch,
        at,
        snapshot,
        fork,
        readOnly,
        lazyFiles,
        profile
      ),
      options,
      WvletCatalogCompactCommand.options
    )
    m.start().foreach(c => printCheckpoint("Committed the edits left from before as", c))
    println(
      s"Mounted ${workspace} (branch ${m.copy.branch}, version ${m.copy.base}, ${m
          .mode}) at ${dir}: " + "stop with wvlet workspace unmount or Ctrl-C"
    )
    WvletMountCompat.run(m, c => printCheckpoint("Checkpoint", c))
    println(s"Unmounted ${dir}")

  end mount

  @command(description = "Commit a mounted folder's edits now, as a checkpoint")
  def checkpoint(
      @option(prefix = "-m,--message", description = "The commit message")
      message: Option[String] = None,
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val folder = IOPath.parse(dir.getOrElse("."))
    WorkspaceMount.request(folder, "checkpoint", message) match
      case Some(answer) =>
        printAnswer(answer, "Committed")
      case None =>
        printCheckpoint("Checkpoint", workingCopy(dir, profile).checkpoint(message))

  @command(description = "Ask the mount of a folder to commit its last edits and stop")
  def unmount(
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None
  ): Unit =
    val folder = IOPath.parse(dir.getOrElse("."))
    WorkspaceMount.request(folder, "unmount") match
      case Some(answer) =>
        printAnswer(answer, "Unmounted")
      case None =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"No mount runs at ${folder}")

  @command(description = "Download the files a lazy clone left out (all, or those matching globs)")
  def fetch(
      @argument(description = "Globs of the paths to fetch: * and ? in a folder, ** across")
      globs: Seq[String] = Nil,
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val fetched = workingCopy(dir, profile).fetch(globs)
    println(
      if fetched.isEmpty then
        "Nothing to fetch"
      else
        s"Fetched ${fetched.size} files"
    )

  @command(description = "Show a workspace folder's changes against its version, and conflicts")
  def status(
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val st = workingCopy(dir, profile).status()
    println(s"On branch ${st.branch}, version ${st.base}")
    val conflicted = st.conflicts.map(_.path).toSet
    st.changes
      .filterNot(c => conflicted(c.path))
      .foreach(c => println(s"${c.kind.toString.take(1)} ${c.path}"))
    st.conflicts
      .foreach { c =>
        c.branch match
          case Some(b) =>
            println(s"C ${c.path} (parked on branch ${b}: merge it or resolve)")
          case None =>
            println(s"C ${c.path} (${c.reason.toString.toLowerCase} conflict)")
      }
    if st.changes.isEmpty && st.conflicts.isEmpty then
      println("No local changes")
    if st.unfetched.nonEmpty then
      println(s"${st.unfetched.size} files not fetched yet (wvlet workspace fetch)")

  @command(description = "Commit a workspace folder's changes to its branch, as one push")
  def commit(
      @option(prefix = "-m,--message", description = "The commit message")
      message: Option[String] = None,
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val r = workingCopy(dir, profile).commit(message)
    r.version match
      case None =>
        println("Nothing to commit")
      case Some(v) =>
        println(s"Committed version ${v}: ${r.committed.size} changed")
        if r.updated.nonEmpty then
          println(
            s"Updated ${r.updated.size} paths that others changed: ${r.updated.mkString(", ")}"
          )
        if r.merged.nonEmpty then
          println(s"Merged ${r.merged.mkString(", ")}, edited while the commit ran")
        printConflicts(r.conflicts)

  @command(description = "Bring a branch's new commits into a workspace folder, merging text")
  def pull(
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = printUpdate("Pulled", workingCopy(dir, profile).pull())

  @command(description = "Switch a workspace folder to another branch")
  def checkout(
      @argument(description = "The branch")
      branch: String,
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = printUpdate(
    s"Switched to branch ${branch} at",
    workingCopy(dir, profile).checkout(branch)
  )

  @command(description = "Mark conflicts a pull left as resolved")
  def resolve(
      @argument(description = "The paths in conflict, relative to the folder's root")
      paths: Seq[String] = Nil,
      @option(prefix = "--theirs", description = "Take the branch's version of each path")
      theirs: Boolean = false,
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    if paths.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("wvlet workspace resolve needs a path")
    val wc = workingCopy(dir, profile)
    wc.resolve(paths, theirs)
    println(
      if wc.conflicted.isEmpty then
        "No conflicts left: commit to finish"
      else
        s"Conflicts left: ${wc.conflicted.map(_.path).mkString(", ")}"
    )

  @command(description =
    "Merge a branch's workspaces into another branch as one commit; in a workspace folder, " +
      "merge into its branch and pull the result"
  )
  def merge(
      @argument(description =
        "The L-Store database folder, or its s3://, gs://, or az:// URI (in a workspace " +
          "folder: the branch to merge)"
      )
      database: String,
      @argument(description = "The branch to merge")
      branch: Option[String] = None,
      @option(prefix = "--into", description = "The branch that takes the changes (default: main)")
      into: Option[String] = None,
      @option(prefix = "-m,--message", description = "The commit message")
      message: Option[String] = None,
      @option(
        prefix = "--resolver",
        description = "A command that settles conflicts: JSON lines in, JSON lines out"
      )
      resolver: Option[String] = None,
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    branch match
      case Some(b) =>
        val w = open(database, profile)
        val o =
          w.mergeBranch(b, into, message) match
            case c: StagedMerges.Outcome.Conflicts if resolver.isDefined =>
              w.resolveWith(resolver.get, into, Some(c.id))
            case o =>
              o
        printMerge(o, into)
      case None if resolver.isDefined =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException("--resolver merges on a database: wvlet workspace merge <db> <branch>")
      case None =>
        if into.isDefined then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("In a workspace folder, merge takes the folder's branch: drop --into")
        val wc = workingCopy(dir, profile)
        wc.merge(database, message) match
          case (_, Some(r)) =>
            printUpdate(s"Merged ${database} into branch ${wc.branch}; pulled", r)
          case (o, None) =>
            printMerge(o, Some(wc.branch))

  @command(description =
    "Start a branch at a workspace folder's version and switch the folder to it"
  )
  def branch(
      @argument(description = "The new branch")
      name: String,
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val wc = workingCopy(dir, profile)
    wc.startBranch(name)
    println(s"Switched to new branch ${name} at version ${wc.base}")

  @command(description = "Undo a changeset of a branch's workspaces as a new commit on it")
  def revert(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description =
        "The changeset: a version, or <version>.<tx ordinal> for one transaction"
      )
      changeset: String,
      @option(prefix = "--into", description = "The branch of the changeset (default: main)")
      into: Option[String] = None,
      @option(prefix = "-m,--message", description = "The commit message")
      message: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = pick(database, WorkspaceMerge.PickOp.Revert, changeset, None, into, message, profile)

  @command(description = "Apply a changeset of another branch's workspaces as a new commit")
  def `cherry-pick`(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description =
        "The changeset: a version, or <version>.<tx ordinal> for one transaction"
      )
      changeset: String,
      @option(prefix = "--from", description = "The branch of the changeset (default: the target)")
      from: Option[String] = None,
      @option(prefix = "--into", description = "The branch that takes the changes (default: main)")
      into: Option[String] = None,
      @option(prefix = "-m,--message", description = "The commit message")
      message: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = pick(
    database,
    WorkspaceMerge.PickOp.CherryPick,
    changeset,
    from,
    into,
    message,
    profile
  )

  @command(description = "Replay a branch's changesets onto another branch's head")
  def rebase(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The branch to rebase")
      branch: String,
      @option(prefix = "--onto", description = "The branch to replay onto (default: main)")
      onto: String = LogBranches.Main,
      @option(
        prefix = "--as",
        description = "A new branch for the result (default: re-create the branch)"
      )
      as: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    open(database, profile).rebaseBranch(branch, onto, as) match
      case WorkspaceRebase.Outcome.Rebased(b, n) =>
        println(s"Rebased onto ${onto} as branch ${b}: ${n} changesets replayed")
      case x: WorkspaceRebase.Outcome.Conflicts =>
        throw StagedMerges.conflictError(
          x.conflicts,
          s"Rebasing stopped at version ${x.version} of ${branch}, staged on branch ${x.branch}: " +
            s"settle each with wvlet workspace merge-resolve --into ${x.branch}, then run the " +
            "rebase again to go on"
        )

  private def pick(
      database: String,
      op: WorkspaceMerge.PickOp,
      changeset: String,
      from: Option[String],
      into: Option[String],
      message: Option[String],
      profile: Option[String]
  ): Unit =
    val number = """(\d{1,18})(?:\.(\d{1,9}))?""".r
    changeset match
      case number(v, o) =>
        printMerge(
          open(database, profile).pickChangeset(
            op,
            v.toLong,
            Option(o).map(_.toInt),
            from,
            into,
            message
          ),
          into,
          op.label
        )
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"A changeset is <version> or <version>.<tx ordinal>, not ${changeset}")

  @command(description =
    "Sync a workspace with a git branch both ways, one round: import new git commits, merge " +
      "them into main, and export main's new changesets as commits"
  )
  def sync(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @option(prefix = "--remote", description = "The git repository: any URL git can push to")
      remote: Option[String] = None,
      @option(prefix = "--branch", description = "The git branch (default: main)")
      branch: Option[String] = None,
      @option(
        prefix = "--allow-unrelated",
        description = "Merge a workspace and a repository that both have unrelated history"
      )
      allowUnrelated: Boolean = false,
      @option(
        prefix = "--every",
        description =
          "Keep running a round this often: 30s, 5m, 1h (with --follow, how often to check " +
            "the remote; default 1m)"
      )
      every: Option[String] = None,
      @option(
        prefix = "--follow",
        description = "Keep running, with a round as soon as the workspace changes"
      )
      follow: Boolean = false,
      @option(
        prefix = "--via",
        description =
          "git (a local mirror, through the git command) or api (GitHub's Git Database API, " +
            "with GITHUB_TOKEN). Default: git when it is installed, else api"
      )
      via: Option[String] = None,
      @option(
        prefix = "--api-url",
        description =
          "The GitHub API base URL (default: https://api.github.com for github.com, " +
            "https://<host>/api/v3 for GitHub Enterprise)"
      )
      apiUrl: Option[String] = None,
      @option(
        prefix = "--lfs-threshold",
        description =
          "Export larger files as Git LFS pointers when .gitattributes tracks them (default: 50MB)"
      )
      lfsThreshold: Option[String] = None,
      @option(
        prefix = "--lfs-url",
        description = "The Git LFS server (default: <remote>.git/info/lfs for an HTTPS remote)"
      )
      lfsUrl: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    // Parse --every before touching the database or the remote
    val everyMillis = every.map(GitSyncLoop.parseEvery)
    val url         = GitSyncTransport.normalize(
      remote.getOrElse(
        throw StatusCode.INVALID_ARGUMENT.newException("wvlet workspace sync needs --remote <url>")
      )
    )
    val token = SkillEnv.get("GITHUB_TOKEN")
    val git   = GitSyncTransport.remote(
      url,
      GitSyncTransport.viaOf(via, GitProcessCompat.isAvailable, url, apiUrl),
      apiUrl,
      token,
      IOPath.parse(s"${WorkEnv.homeDirectory}/.cache/wvlet/git")
    )
    val options = GitSync
      .Options()
      .withBranch(branch.getOrElse("main"))
      .withAllowUnrelated(allowUnrelated)
    val withLfs =
      lfsThreshold.fold(options)(s => options.withLfsThreshold(GitSyncTransport.parseSize(s)))
    val lfs  = GitSyncTransport.lfs(url, lfsUrl, token, GitSyncTransport.isGitHub(url, via, apiUrl))
    val w    = open(database, profile)
    val sync = GitSync(w, workspace, git, withLfs, lfs)
    if everyMillis.isEmpty && !follow then
      printSync(sync.round(), git.url)
    else
      val loop = loopOptions(everyMillis, follow)
      GitSyncLoop(w, workspace, sync, loop, Sleep.sleepMillis).run { r =>
        // A round that changed nothing prints nothing
        if r.imported.nonEmpty || r.exported.nonEmpty || r.skipped.nonEmpty || r.conflicts.isDefined
        then
          printSync(r, git.url)
          Console.out.flush()
      }

  end sync

  @command(description = "List the conflicts of staged merges as JSON lines")
  def `merge-conflicts`(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @option(prefix = "--into", description = "The branch the merges go to (default: main)")
      into: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val c = open(database, profile).catalog
    printLines(StagedMerges.conflictTable(into.fold(c)(c.onBranch), "merge_conflicts"))

  @command(description = "Settle a conflict of a staged merge; the last one commits the merge")
  def `merge-resolve`(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: Option[String] = None,
      @argument(description = "The path in conflict")
      path: Option[String] = None,
      @option(
        prefix = "--resolver",
        description = "Settle every open conflict with this command instead"
      )
      resolver: Option[String] = None,
      @option(prefix = "--ours", description = "Keep the version of the branch merged into")
      ours: Boolean = false,
      @option(prefix = "--theirs", description = "Take the version of the merged branch")
      theirs: Boolean = false,
      @option(prefix = "--base", description = "Go back to the version both started from")
      base: Boolean = false,
      @option(prefix = "--file", description = "Take this local file")
      file: Option[String] = None,
      @option(prefix = "--into", description = "The branch the merge goes to (default: main)")
      into: Option[String] = None,
      @option(prefix = "--merge", description = "The merge's id, when several have the path")
      merge: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    import LogWarehouse.ResolveUsing
    def report(o: StagedMerges.Outcome): Unit =
      o match
        case c: StagedMerges.Outcome.Conflicts if !c.changed =>
          println(s"Conflicts left: ${c.conflicts.map(x => s"${x.name}/${x.path}").mkString(", ")}")
        case o =>
          printMerge(o, into)
    (workspace, path, resolver) match
      case (None, None, Some(cmd)) =>
        return report(open(database, profile).resolveWith(cmd, into, merge))
      case (Some(_), Some(_), None) =>
        ()
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            "wvlet workspace merge-resolve takes a workspace and a path, or --resolver alone"
          )
    val choices =
      Seq(
        Option.when(ours)(ResolveUsing.Ours),
        Option.when(theirs)(ResolveUsing.Theirs),
        Option.when(base)(ResolveUsing.Base)
      ).flatten
    if choices.size + file.size != 1 then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "wvlet workspace merge-resolve needs one of --ours, --theirs, --base, and --file"
        )
    val using = file.fold(choices.head)(f => ResolveUsing.File(LogWorkspaces.localFile(f)))
    report(open(database, profile).resolveConflict(workspace.get, path.get, using, into, merge))

  end `merge-resolve`

  @command(description = "Drop a staged merge")
  def `merge-abort`(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The merge's id (default: the only one)")
      merge: Option[String] = None,
      @option(prefix = "--into", description = "The branch the merge goes to (default: main)")
      into: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = println(s"Aborted merge ${open(database, profile).abortMerge(merge, into)}")

  @command(description =
    "Move the live files of mostly dead pack objects, and lone small files, into new packs"
  )
  def repack(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val r = open(database, profile).repack(workspace)
    println(
      r.version
        .fold("Nothing to repack")(v =>
          s"Committed version ${v}: ${r.entries} files from ${r.objects} objects " +
            s"(${r.bytesBefore} bytes) into ${r.bytesAfter} bytes of packs"
        )
    )

  @command(description = "List a workspace's files as JSON lines")
  def ls(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @argument(description = "Only paths that match: * and ? in a folder, ** across, a trailing /")
      glob: Option[String] = None,
      @option(prefix = "--at", description = "The version to list (default: the latest)")
      at: Option[Long] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val w = open(database, profile)
    printLines(w.workspaceFiles(workspace, at.getOrElse(w.pinnedSeq), glob, "ls"))

  @command(description = "Write a workspace file's bytes to standard output or a file")
  def get(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @argument(description = "The file's path in the workspace")
      path: String,
      @option(prefix = "-o,--output", description = "Write to this local file")
      output: Option[String] = None,
      @option(prefix = "--at", description = "The version to read (default: the latest)")
      at: Option[Long] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val w          = open(database, profile)
    val (_, bytes) = w.readFile(workspace, path, at.getOrElse(w.pinnedSeq))
    output match
      case Some(o) =>
        FileSystem.writeBytes(IOPath.parse(o), bytes)
      case None =>
        Console.out.flush()
        WvletWorkspaceCompat.writeStdout(bytes)

  @command(description = "Upload a local file, folder, or glob as one commit")
  def put(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @argument(description = "A local file, folder, or glob such as 'out/**/*.json'")
      source: String,
      @option(prefix = "--to", description = "The workspace path or folder (ending in /)")
      to: Option[String] = None,
      @option(prefix = "-m,--message", description = "The commit message")
      message: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val w = open(database, profile)
    val r = w.putFiles(workspace, LogWorkspaces.localUploads(source, to.getOrElse("")), message)
    w.compactAfterWrite()
    println(
      r.version
        .fold("No file changed")(v =>
          s"Committed version ${v}: ${r.written.size} " + s"written, ${r.unchanged.size} unchanged"
        )
    )

  @command(description =
    "Create a workspace; --template source keeps history forever, cache only the latest version"
  )
  def create(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @option(
        prefix = "--template",
        description =
          "source: main takes merges only, and every version is kept (retention.days = inf); " +
            "cache: only the latest version is kept (a cache drive)"
      )
      template: Option[String] = None,
      @option(prefix = "--if-not-exists", description = "Do nothing when the workspace exists")
      ifNotExists: Boolean = false,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val w      = open(database, profile)
    val exists = ifNotExists && w.workspaceIdAt(workspace, w.pinnedSeq).isDefined
    w.createWorkspace(workspace, template.map(LogWorkspaces.TemplateOption -> _).toMap, ifNotExists)
    if exists then
      println(s"Workspace ${workspace} exists; left unchanged")
    else
      println(s"Created workspace ${workspace}${template.fold("")(t => s" (template ${t})")}")

  @command(description = "Remove files and folders (ending in /) as one commit")
  def rm(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @argument(description = "The paths and folders to remove")
      paths: Seq[String] = Nil,
      @option(prefix = "-m,--message", description = "The commit message")
      message: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    if paths.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("wvlet workspace rm needs a path")
    val w = open(database, profile)
    val v = w.removeFiles(workspace, paths, message)
    w.compactAfterWrite()
    println(v.fold("Nothing removed")(v => s"Committed version ${v}"))

  @command(description =
    "List the commits that changed a workspace as JSON lines, newest first; in a workspace " +
      "folder, those of its branch, or of one path"
  )
  def log(
      @argument(description =
        "The L-Store database folder, or its s3://, gs://, or az:// URI (in a workspace " +
          "folder: a path or folder to show the commits of)"
      )
      database: Option[String] = None,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: Option[String] = None,
      @option(prefix = "--path", description = "Only the commits that changed this path or folder")
      path: Option[String] = None,
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    workspace match
      case Some(ws) =>
        printLines(open(database.get, profile).workspaceLog(ws, "log", path))
      case None =>
        if database.isDefined && path.isDefined then
          throw StatusCode.INVALID_ARGUMENT.newException("Give a path or --path, not both")
        if database.exists(_.contains("://")) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"wvlet workspace log ${database.get} needs a workspace")
        printLines(workingCopy(dir, profile).log(database.orElse(path)))

  @command(description =
    "List each line of a workspace's text files with the commit that last changed it, as JSON " +
      "lines; in a workspace folder, those of its branch"
  )
  def blame(
      @argument(description =
        "The L-Store database folder, or its s3://, gs://, or az:// URI (in a workspace " +
          "folder: a path or glob)"
      )
      database: Option[String] = None,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: Option[String] = None,
      @argument(description = "A path or glob of the files (default: every text file)")
      glob: Option[String] = None,
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    workspace match
      case Some(ws) =>
        val w = open(database.get, profile)
        printLines(w.workspaceFiles(ws, w.pinnedSeq, glob, "blame", Some("blame")))
      case None =>
        if database.exists(_.contains("://")) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"wvlet workspace blame ${database.get} needs a workspace")
        printLines(workingCopy(dir, profile).blame(database))

  @command(description =
    "Diff a workspace folder against its version, or write the net path changes between two " +
      "versions of a workspace as JSON lines"
  )
  def diff(
      @argument(description = "The L-Store database folder (none: diff the workspace folder)")
      database: Option[String] = None,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: Option[String] = None,
      @option(prefix = "--from", description = "The version to compare from")
      from: Option[Long] = None,
      @option(prefix = "--to", description = "The version to compare to (default: the latest)")
      to: Option[Long] = None,
      @option(prefix = "--dir", description = "The workspace folder (default: the current one)")
      dir: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    (database, workspace) match
      case (Some(db), Some(ws)) =>
        val start = from.getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("wvlet workspace diff needs --from <version>: find one with log")
        )
        val w = open(db, profile)
        printLines(w.workspaceChanges(ws, start, to.getOrElse(w.pinnedSeq), net = true, "diff"))
      case (Some(_), None) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException("wvlet workspace diff takes a database and a workspace, or neither")
      case _ =>
        if from.isDefined || to.isDefined then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("wvlet workspace diff --from needs a database and a workspace")
        print(workingCopy(dir, profile).diff())

end WvletWorkspaceCommand

object WvletWorkspaceCommand:
  /** `500ms`, `30s`, `5m`, or a number of seconds, as millis; `manual` as None */
  def parseInterval(s: String): Option[Long] =
    val t   = s.trim.toLowerCase
    def bad = StatusCode
      .INVALID_ARGUMENT
      .newException(s"Not an interval: ${s} (use 500ms, 30s, 5m, or manual)")
    if t == "manual" then
      None
    else
      val (num, unit) = t.span(c => c.isDigit || c == '.')
      val n           = num.toDoubleOption.filter(_ > 0).getOrElse(throw bad)
      val ms          =
        unit match
          case "ms" =>
            n
          case "" | "s" =>
            n * 1000
          case "m" =>
            n * 60000
          case _ =>
            throw bad
      Some(math.max(1L, ms.toLong))

  /** Opens the L-Store database at `database` (a folder or an object store URI) */
  private[cli] def openDatabase(database: String): LogWarehouse = open(database, None)

  private def open(database: String, profile: Option[String]): LogWarehouse =
    val root = database.stripSuffix("/")
    new LogWarehouse(root, LogWarehouse.open(root, WvletCatalogCompactCommand.options(profile)))

  private def workingCopy(dir: Option[String], profile: Option[String]): WorkingCopy = WorkingCopy
    .open(IOPath.parse(dir.getOrElse(".")), profile, WvletCatalogCompactCommand.options)

  // Conflicts are an error, so the command's exit code tells a script the merge isn't done
  private def printMerge(
      o: StagedMerges.Outcome,
      into: Option[String],
      what: String = "merge"
  ): Unit =
    val opt = into.fold("")(b => s" --into ${b}")
    o match
      case StagedMerges.Outcome.UpToDate =>
        println("Already up to date")
      case StagedMerges.Outcome.Merged(v, _) =>
        if what == "merge" then
          println(s"Merged as version ${v}")
        else
          println(s"Committed version ${v}")
      case c: StagedMerges.Outcome.Conflicts =>
        throw StagedMerges.conflictError(
          c,
          s"List them with wvlet workspace merge-conflicts${opt}, settle each with " +
            s"merge-resolve${opt} (the last one commits the ${what}), or drop the ${what} with " +
            s"merge-abort${opt}"
        )

  private def loopOptions(everyMillis: Option[Long], follow: Boolean): GitSyncLoop.Options =
    GitSyncLoop
      .Options()
      .withEveryMillis(everyMillis.getOrElse(GitSyncLoop.DefaultEveryMillis))
      .withFollow(follow)

  private def printSync(r: GitSync.Result, url: String): Unit =
    println(s"Imported ${r.imported.size} commits from ${url}")
    r.skipped.foreach(s => println(s"Skipped ${s}"))
    r.merged.foreach(v => println(s"Merged into main as version ${v}"))
    r.conflicts match
      case Some(c) =>
        throw StagedMerges.conflictError(
          c,
          "Settle each with wvlet workspace merge-resolve (the last one commits the merge), " +
            "then sync again to export it"
        )
      case None =>
        println(s"Exported ${r.exported.size} commits to ${url}")

  private def printCheckpoint(what: String, c: WorkingCopy.Checkpoint): Unit =
    c.commit
      .version
      .foreach(v => println(s"${what} version ${v}: ${c.commit.committed.size} changed"))
    c.parked
      .groupBy(_.branch)
      .foreach((b, cs) =>
        println(
          s"Parked ${cs.map(_.path).mkString(", ")} on branch ${b.getOrElse("?")}: another " +
            "writer changed them (merge that branch, or resolve)"
        )
      )
    if c.settled.nonEmpty then
      println(s"The resolver settled ${c.settled.mkString(", ")}")

  private def printAnswer(answer: Map[String, JSON.JSONValue], done: String): Unit =
    answer.get("error") match
      case Some(JSON.JSONString(e)) =>
        val code = answer
          .get("code")
          .collect { case JSON.JSONString(c) =>
            c
          }
          .flatMap(c => StatusCode.values.find(_.name == c))
          .getOrElse(StatusCode.UNEXPECTED_STATE)
        throw code.newException(e)
      case _ =>
        answer.get("version") match
          case Some(JSON.JSONLong(v)) =>
            println(s"${done}: checkpoint version ${v}")
          case _ =>
            println(s"${done}: nothing to commit")
        answer
          .get("parked")
          .foreach {
            case JSON.JSONArray(ps) if ps.nonEmpty =>
              println(
                s"Parked ${ps
                    .collect { case JSON.JSONString(p) =>
                      p
                    }
                    .mkString(", ")}"
              )
            case _ =>
          }

  private def printUpdate(what: String, r: WorkingCopy.UpdateResult): Unit =
    println(
      s"${what} version ${r.version}: ${r.updated.size} updated, ${r.merged.size} merged by lines"
    )
    printConflicts(r.conflicts)

  private def printConflicts(conflicts: Seq[WorkingCopy.Conflict]): Unit =
    conflicts.foreach(c => println(s"CONFLICT (${c.reason.toString.toLowerCase}): ${c.path}"))
    if conflicts.nonEmpty then
      println(
        "Fix the files, then run wvlet workspace resolve <path> (or resolve --theirs <path>) and commit"
      )

  private def printLines(t: MemTable): Unit =
    val rows = EngineTableRows.of(EngineResult(t.schema, t.scan(ScanSpec()).toSeq), Int.MaxValue)
    if rows.rows.nonEmpty then
      println(rows.toJsonLines)

end WvletWorkspaceCommand
