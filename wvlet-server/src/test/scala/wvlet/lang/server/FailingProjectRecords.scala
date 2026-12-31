package wvlet.lang.server

import wvlet.lang.runner.FlowRunStore
import wvlet.uni.io.IOPath

import java.io.IOException
import java.util.concurrent.atomic.AtomicInteger

/** The project records in the folder `dir`, of which the next calls can be made to fail */
class FailingProjectRecords(dir: String) extends ProjectRecords:
  private val records = FileProjectRecords(dir)

  val listsToFail: AtomicInteger   = AtomicInteger()
  val foldersToFail: AtomicInteger = AtomicInteger()
  val addsToFail: AtomicInteger    = AtomicInteger()
  val activesToFail: AtomicInteger = AtomicInteger()

  private def fail(n: AtomicInteger): Unit =
    if n.getAndUpdate(x => (x - 1).max(0)) > 0 then
      throw IOException("the storage is away")

  override def projects: List[String] =
    fail(listsToFail)
    records.projects

  override def folder(project: String, revision: Int): IOPath =
    fail(foldersToFail)
    records.folder(project, revision)

  override def add(revision: StoredRevision, staged: IOPath): Unit =
    fail(addsToFail)
    records.add(revision, staged)

  override def revisions(project: String): List[Int]                    = records.revisions(project)
  override def summary(project: String, revision: Int): RevisionSummary = records.summary(
    project,
    revision
  )

  override def active(project: String): Option[ActiveRevision] =
    fail(activesToFail)
    records.active(project)

  override def activate(project: String, revision: ActiveRevision): Unit = records.activate(
    project,
    revision
  )

  override def openRuns(): FlowRunStore = records.openRuns()

end FailingProjectRecords
