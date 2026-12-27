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
package wvlet.lang.server.job

import scala.collection.mutable

/**
  * The settings of a queue.
  *
  * @param maxRunning
  *   jobs of the queue and the queues below it running at once; None for no limit of its own
  * @param maxQueued
  *   jobs waiting in the queue and the queues below it; None for no limit of its own
  * @param weight
  *   the queue's share of its parent's slots against siblings of the same priority
  * @param priority
  *   siblings of a higher priority are served first
  */
case class QueueLimits(
    maxRunning: Option[Int] = None,
    maxQueued: Option[Int] = None,
    weight: Int = 1,
    priority: Int = 0
):
  require(maxRunning.forall(_ >= 0), s"maxRunning must be >= 0: ${maxRunning}")
  require(maxQueued.forall(_ >= 0), s"maxQueued must be >= 0: ${maxQueued}")
  // A queue without weight would never be compared fairly with its siblings
  require(weight >= 1, s"weight must be >= 1: ${weight}")

  def withMaxRunning(n: Int): QueueLimits = copy(maxRunning = Some(n))
  def noMaxRunning(): QueueLimits         = copy(maxRunning = None)
  def withMaxQueued(n: Int): QueueLimits  = copy(maxQueued = Some(n))
  def noMaxQueued(): QueueLimits          = copy(maxQueued = None)
  def withWeight(n: Int): QueueLimits     = copy(weight = n)
  def withPriority(n: Int): QueueLimits   = copy(priority = n)

/** A queue in the tree: its names below the root, which is the empty path */
case class QueuePath(names: List[String]):
  def isRoot: Boolean            = names.isEmpty
  def /(name: String): QueuePath = QueuePath(names :+ name)
  override def toString: String  = names.mkString("/")

object QueuePath:
  val root: QueuePath = QueuePath(Nil)

  /** The queue of jobs no rule sends elsewhere */
  val default: QueuePath = QueuePath(List("default"))

  /** The path of `batch/etl`; empty for the root */
  def parse(path: String): QueuePath = QueuePath(path.split('/').filter(_.nonEmpty).toList)

/** Settings that replace those of a queue; None keeps the queue's own */
case class QueueOverride(
    maxRunning: Option[Int] = None,
    maxQueued: Option[Int] = None,
    weight: Option[Int] = None,
    priority: Option[Int] = None
):
  def isEmpty: Boolean = this == QueueOverride()

  /** These settings, with those of `other` where it has any */
  def updated(other: QueueOverride): QueueOverride = QueueOverride(
    other.maxRunning.orElse(maxRunning),
    other.maxQueued.orElse(maxQueued),
    other.weight.orElse(weight),
    other.priority.orElse(priority)
  )

  def applyTo(l: QueueLimits): QueueLimits = QueueLimits(
    maxRunning.orElse(l.maxRunning),
    maxQueued.orElse(l.maxQueued),
    weight.getOrElse(l.weight),
    priority.getOrElse(l.priority)
  )

/** What keeps a waiting job from running */
enum JobWait:
  /** A queue on its path runs as many jobs as it may */
  case QueueAtLimit(queue: QueuePath, running: Int, maxRunning: Int)

  /** Another job of its session runs */
  case SessionBusy

  /** Its engine runs as many jobs as it may */
  case EngineAtLimit(engine: JobEngine, running: Int, maxRunning: Int)

  /** Its engine lacks this. All but [[JobResource.Workers]] is what running jobs will free */
  case Lacks(resource: JobResource)

  /** It could run now, and starts with the next dispatch */
  case Turn

/** The queue on a job's path that had no room for one more waiting job */
case class QueueFull(queue: QueuePath, queued: Int)

/**
  * Decides which waiting job runs next, over a tree of queues. Jobs wait in leaf queues and count
  * against every queue up to the root.
  *
  *   - A job starts only when every queue on its path has a free slot, its session runs nothing,
  *     and its engine has room ([[EngineCapacity]]).
  *   - From the root down, the queue with a job to start that has the highest priority is served,
  *     then the one with the smallest `running / weight`, then the one whose job waited longest.
  *     Within a leaf the oldest job goes first.
  *
  * The rules are modeled in `formal/WvletFormal/JobQueue`: change the model first. This class only
  * decides, and isn't thread-safe: the caller holds its own lock and runs the jobs.
  *
  * @param limitsOf
  *   the settings of each queue, read when a job first enters it while it is empty, and again by
  *   [[JobQueues.reloadLimits]]
  */
class JobQueues(limitsOf: QueuePath => QueueLimits):
  private class Entry(
      val jobId: String,
      val seq: Long,
      val session: Any,
      val leaf: Node,
      val engine: JobEngine
  ):
    var ready = false

  private class Node(val path: QueuePath, val parent: Option[Node], var limits: QueueLimits):
    val children = mutable.LinkedHashMap.empty[String, Node]
    // The jobs waiting in this leaf, oldest first
    val waiting = mutable.LinkedHashMap.empty[String, Entry]
    var queued  = 0
    var running = 0

    def hasSlot: Boolean      = limits.maxRunning.forall(running < _)
    def hasQueueRoom: Boolean = limits.maxQueued.forall(queued < _)

    /** This queue and those above it */
    def upward: Iterator[Node] =
      Iterator.iterate(Option(this))(_.flatMap(_.parent)).takeWhile(_.isDefined).flatten

    def servedBefore(other: Node): Boolean =
      limits.priority > other.limits.priority || (
        limits.priority == other.limits.priority &&
          running.toLong * other.limits.weight < other.running.toLong * limits.weight
      )

  private val root         = Node(QueuePath.root, None, limitsOf(QueuePath.root))
  private val waitingJobs  = mutable.HashMap.empty[String, Entry]
  private val runningJobs  = mutable.HashMap.empty[String, Entry]
  private val busySessions = mutable.HashSet.empty[Any]
  private val byEngine     = mutable.HashMap.empty[JobEngine, Int]
  private var nextSeq      = 0L

  /** Jobs running now */
  def running: Int = root.running

  /** Whether any job waits */
  def hasWaiting: Boolean = waitingJobs.nonEmpty

  /** Jobs running now on `engine` */
  def runningOn(engine: JobEngine): Int = byEngine.getOrElse(engine, 0)

  private def loadOf(engine: JobEngine, capacity: EngineCapacity): Int =
    capacity.othersOn(engine) + runningOn(engine)

  // What only running jobs release never holds back the first one
  private def engineWait(engine: JobEngine, capacity: EngineCapacity): Option[JobWait] =
    def load = loadOf(engine, capacity)
    capacity
      .limitOf(engine)
      .filter(load >= _)
      .map(JobWait.EngineAtLimit(engine, load, _))
      .orElse(
        engine match
          case JobEngine.Local =>
            memoryWait(capacity).orElse(lacking(JobResource.Cpu, capacity, load > 0))
          case JobEngine.Cluster =>
            lacking(JobResource.Workers, capacity, true)
              .orElse(memoryWait(capacity))
              .orElse(lacking(JobResource.WorkerMemory, capacity, load > 0))
          case _ =>
            None
      )

  // Jobs of the server and of its cluster hold the memory of this process
  private def memoryWait(capacity: EngineCapacity): Option[JobWait] = lacking(
    JobResource.Memory,
    capacity,
    loadOf(JobEngine.Local, capacity) + loadOf(JobEngine.Cluster, capacity) > 0
  )

  private def lacking(
      resource: JobResource,
      capacity: EngineCapacity,
      isNeeded: Boolean
  ): Option[JobWait] =
    Option.when(isNeeded && capacity.lacks.contains(resource))(JobWait.Lacks(resource))

  /** The running and waiting jobs of every queue that holds any, those below it included */
  def usage: Map[QueuePath, (Int, Int)] =
    val counts               = Map.newBuilder[QueuePath, (Int, Int)]
    def visit(n: Node): Unit =
      counts += n.path -> (n.running, n.queued)
      n.children.valuesIterator.foreach(visit)
    visit(root)
    counts.result()

  /** What keeps job `jobId` from running; None unless it waits and is [[ready]] */
  def waitOf(jobId: String, capacity: EngineCapacity): Option[JobWait] = waitingJobs
    .get(jobId)
    .filter(_.ready)
    .map { e =>
      e.leaf
        .upward
        .collectFirst {
          case n if !n.hasSlot =>
            JobWait.QueueAtLimit(n.path, n.running, n.limits.maxRunning.getOrElse(0))
        }
        .getOrElse {
          if busySessions.contains(e.session) then
            JobWait.SessionBusy
          else
            engineWait(e.engine, capacity).getOrElse(JobWait.Turn)
        }
    }

  /**
    * The jobs that could run side by side, within the limits of their queues and one per session,
    * if their engine didn't lack a resource, by what it lacks
    */
  def heldBackBy(capacity: EngineCapacity): Map[JobResource, Int] =
    // By the resource too: a job that waits for one doesn't hold back those that wait for another
    val taken    = mutable.HashMap.empty[(JobResource, Node), Int].withDefaultValue(0)
    val sessions = mutable.HashSet.empty[(JobResource, Any)]
    val counts   = mutable.HashMap.empty[JobResource, Int].withDefaultValue(0)
    waitingJobs
      .valuesIterator
      .toSeq
      .sortBy(_.seq)
      .foreach { e =>
        waitOf(e.jobId, capacity) match
          case Some(JobWait.Lacks(r))
              if !sessions.contains(r -> e.session) &&
                e.leaf
                  .upward
                  .forall(n => n.limits.maxRunning.forall(n.running + taken(r -> n) < _)) =>
            sessions += r -> e.session
            e.leaf.upward.foreach(n => taken(r -> n) += 1)
            counts(r) += 1
          case _ =>
      }
    counts.toMap

  /** The [[ready]] job that has waited longest in each queue, those below it included */
  def longestWaiting: Map[QueuePath, String] =
    waitingJobs
      .valuesIterator
      .filter(_.ready)
      .toSeq
      .sortBy(-_.seq)
      .flatMap(e => e.leaf.upward.map(_.path -> e.jobId))
      .toMap

  /**
    * Takes over changed settings. A queue over its new limit keeps its jobs, and starts or accepts
    * the next one once it is below it
    */
  def reloadLimits(): Unit =
    def visit(n: Node): Unit =
      n.limits = limitsOf(n.path)
      n.children.valuesIterator.foreach(visit)
    visit(root)

  /**
    * Puts a job at the end of the leaf queue `path`, or returns the queue that is full. The job
    * holds its place but doesn't start before [[ready]]. Jobs with the same `session` run one at a
    * time
    */
  def submit(
      jobId: String,
      path: QueuePath,
      session: Any,
      engine: JobEngine = JobEngine.Local
  ): Option[QueueFull] =
    require(!waitingJobs.contains(jobId) && !runningJobs.contains(jobId), s"Known job: ${jobId}")
    val leaf =
      path
        .names
        .foldLeft(root)((n, name) =>
          n.children.getOrElseUpdate(name, Node(n.path / name, Some(n), limitsOf(n.path / name)))
        )
    // The choice descends to a queue without children, so a job in another one would never be reached
    if path.isRoot || leaf.children.nonEmpty || leaf.upward.drop(1).exists(_.waiting.nonEmpty) then
      dropIfEmpty(leaf)
      throw IllegalArgumentException(s"Not a leaf queue: ${path}")
    leaf.upward.find(!_.hasQueueRoom) match
      case Some(full) =>
        dropIfEmpty(leaf)
        Some(QueueFull(full.path, full.queued))
      case None =>
        val e = Entry(jobId, nextSeq, session, leaf, engine)
        nextSeq += 1
        leaf.waiting += jobId -> e
        waitingJobs += jobId  -> e
        leaf.upward.foreach(_.queued += 1)
        None

  /** Lets a submitted job start */
  def ready(jobId: String): Unit = waitingJobs.get(jobId).filter(!_.ready).foreach(_.ready = true)

  /** Moves the next job to running and returns it, or None when no job can start */
  def startNext(capacity: EngineCapacity): Option[String] = nextEntry(capacity).map { e =>
    removeWaiting(e)
    runningJobs += e.jobId -> e
    busySessions += e.session
    byEngine(e.engine) = runningOn(e.engine) + 1
    e.leaf.upward.foreach(_.running += 1)
    e.jobId
  }

  /** Drops a waiting job that is [[ready]]; false for any other job */
  def cancel(jobId: String): Boolean =
    waitingJobs.get(jobId).filter(_.ready) match
      case Some(e) =>
        removeWaiting(e)
        dropIfEmpty(e.leaf)
        true
      case None =>
        false

  /** Frees the slots and the session of a running job */
  def finish(jobId: String): Unit = runningJobs
    .remove(jobId)
    .foreach { e =>
      busySessions -= e.session
      byEngine(e.engine) = runningOn(e.engine) - 1
      e.leaf.upward.foreach(_.running -= 1)
      dropIfEmpty(e.leaf)
    }

  private def removeWaiting(e: Entry): Unit =
    e.leaf.waiting -= e.jobId
    waitingJobs -= e.jobId
    e.leaf.upward.foreach(_.queued -= 1)

  // Queues appear with their first job, so per-user queues don't pile up
  private def dropIfEmpty(leaf: Node): Unit = leaf
    .upward
    .foreach { n =>
      if n.queued == 0 && n.running == 0 then
        n.parent.foreach(_.children -= n.path.names.last)
    }

  // The oldest job at or below `n` that can start
  private def oldestStartable(n: Node, hasRoom: JobEngine => Boolean): Option[Entry] =
    if n.queued == 0 || !n.hasSlot then
      None
    else
      n.waiting
        .valuesIterator
        .find(e => e.ready && !busySessions.contains(e.session) && hasRoom(e.engine))
        .orElse(n.children.valuesIterator.flatMap(oldestStartable(_, hasRoom)).minByOption(_.seq))

  private def nextEntry(capacity: EngineCapacity): Option[Entry] =
    // Asked for every waiting job, and the same for all jobs of an engine
    val rooms                      = mutable.HashMap.empty[JobEngine, Boolean]
    def hasRoom(engine: JobEngine) = rooms.getOrElseUpdate(
      engine,
      engineWait(engine, capacity).isEmpty
    )
    var found = oldestStartable(root, hasRoom)
    var at    = root
    while found.isDefined && at.children.nonEmpty do
      val (queue, entry) = at
        .children
        .valuesIterator
        .flatMap(c => oldestStartable(c, hasRoom).map(c -> _))
        .reduceLeft { (a, b) =>
          if b._1.servedBefore(a._1) || (!a._1.servedBefore(b._1) && b._2.seq < a._2.seq) then
            b
          else
            a
        }
      at = queue
      found = Some(entry)
    found

end JobQueues
