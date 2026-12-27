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
  * What the tasks of a machine may use together
  *
  * @param benchCores
  *   of the CPUs, how many a benchmark can have for itself while others use the rest; 0 for none
  * @param queriers
  *   for a pool, how many tasks it may run at a time, each in a querier with these CPUs and memory
  *   of its own; 0 for a machine, whose tasks share them
  */
case class MachineCapacity(cpus: Int, memoryBytes: Long, benchCores: Int = 0, queriers: Int = 0):
  def isPool: Boolean = queriers > 0

/**
  * What a task asks for.
  *
  * @param alone
  *   whether it needs its machine alone
  * @param bench
  *   whether it runs on the benchmark cores. It gets all of them, however few CPUs it asks for
  */
case class TaskNeeds(cpus: Int, memoryBytes: Long, alone: Boolean = false, bench: Boolean = false):
  /** The CPUs it takes on a machine */
  def cpusOn(c: MachineCapacity): Int =
    if bench then
      c.benchCores
    else
      cpus

  def fitsIn(c: MachineCapacity): Boolean =
    cpusOn(c) <= c.cpus && memoryBytes <= c.memoryBytes &&
      (!bench || c.benchCores > 0 && cpus <= c.benchCores) &&
      !(c.isPool && alone)

/** What keeps a waiting task from starting */
enum TaskWait:
  /** None of its machines has a runner that answers */
  case NoRunner

  /** An older waiting task holds each of its machines */
  case Behind(machine: String)

  /** `machine` runs `tasks` others, and this one needs it alone */
  case NotAlone(machine: String, tasks: Int)

  /** A task that needs `machine` alone runs there */
  case Reserved(machine: String)

  /** Another task has the benchmark cores of `machine` */
  case BenchCores(machine: String)
  case Cpus(machine: String, free: Int)
  case Memory(machine: String, freeBytes: Long)

  /** The pool has as many queriers as it may */
  case PoolFull(pool: String, queriers: Int)

  /** It starts with the next dispatch */
  case Turn

/**
  * Decides which task starts next, and on which machine. Tasks wait in one line, oldest first.
  *
  *   - A task starts on the least busy of its machines that has room.
  *   - One that can't start holds the least busy of its machines: no younger task starts there, so
  *     the machine drains until the task fits.
  *   - A pool isn't shared: each task gets a querier as large as the pool says, and only their
  *     number is limited.
  *   - At most one task has a machine's benchmark cores, and the others share the rest of its CPUs.
  *   - A task that needs its machine alone lets others pass for `passMillis`, from the first one
  *     on, so that they run together before it: those that share, once such a task has each of
  *     their machines.
  *
  * The rules are modeled in `formal/WvletFormal/JobQueue/Placement.lean`: change the model first.
  * This class only decides, and isn't thread-safe.
  *
  * @param machines
  *   the capacity of each machine
  * @param passMillis
  *   how long a task that needs its machine alone lets others pass; 0 for never
  */
class TaskPlacement(
    machines: Map[String, MachineCapacity],
    passMillis: Long = 0L,
    clock: () => Long = () => System.currentTimeMillis()
):
  private case class Entry(taskId: String, seq: Long, needs: TaskNeeds)

  private var nextSeq = 0L
  private val waiting = mutable.TreeMap.empty[Long, Entry]
  private val seqs    = mutable.HashMap.empty[String, Long]
  private val placed  = mutable.LinkedHashMap.empty[String, (Entry, String)]
  // When another task first passed this one
  private val passedAt = mutable.HashMap.empty[String, Long]

  /** Puts a task at the end of the line */
  def submit(taskId: String, needs: TaskNeeds): Unit =
    require(!seqs.contains(taskId) && !placed.contains(taskId), s"${taskId} is here already")
    val e = Entry(taskId, nextSeq, needs)
    nextSeq += 1
    waiting += e.seq -> e
    seqs += taskId   -> e.seq

  /** Takes up a task that `machine` has already */
  def adopt(taskId: String, needs: TaskNeeds, machine: String): Unit =
    placed += taskId -> (Entry(taskId, nextSeq, needs), machine)
    nextSeq += 1

  /** The machine a task was given to */
  def machineOf(taskId: String): Option[String] = placed.get(taskId).map(_._2)

  def waitingCount: Int = waiting.size

  /** What the tasks on `machine` have, and how many they are */
  def usageOf(machine: String): (MachineCapacity, Int) =
    val here = on(machine)
    (
      MachineCapacity(here.map(_.cpusOn(machines(machine))).sum, here.map(_.memoryBytes).sum),
      here.size
    )

  private def on(machine: String): Seq[TaskNeeds] =
    placed
      .valuesIterator
      .collect {
        case (e, m) if m == machine =>
          e.needs
      }
      .toSeq

  // What keeps a task from starting on a machine that no older task holds
  private def blocker(needs: TaskNeeds, machine: String): Option[TaskWait] =
    val capacity   = machines(machine)
    val here       = on(machine)
    val freeCpus   = capacity.cpus - here.map(_.cpusOn(capacity)).sum
    val freeMemory = capacity.memoryBytes - here.map(_.memoryBytes).sum
    if capacity.isPool then
      Option.when(here.size >= capacity.queriers)(TaskWait.PoolFull(machine, here.size))
    else if here.exists(_.alone) then
      Some(TaskWait.Reserved(machine))
    else if needs.alone && here.nonEmpty then
      Some(TaskWait.NotAlone(machine, here.size))
    else if needs.bench && here.exists(_.bench) then
      Some(TaskWait.BenchCores(machine))
    else if needs.cpusOn(capacity) > freeCpus then
      Some(TaskWait.Cpus(machine, freeCpus))
    else if needs.memoryBytes > freeMemory then
      Some(TaskWait.Memory(machine, freeMemory))
    else
      None

  // The first one on a tie
  private def leastBusy(names: Seq[String]): Option[String] = names.minByOption(on(_).size)

  // Whether others may pass a task that waits
  private def yields(e: Entry, now: Long): Boolean =
    e.needs.alone && passMillis > 0 && passedAt.get(e.taskId).forall(now < _ + passMillis)

  /** A task to start, and those that it passes */
  private case class Start(entry: Entry, machine: String, passed: Seq[String] = Nil)

  /**
    * Walks the line, oldest first, until a task can start or older ones hold all of `live`, and
    * tells `visit` why each task before that waits
    *
    * @param allowed
    *   the machines a task may use now, preferred ones first: those with a runner, by the rules of
    *   the caller
    * @param first
    *   a task that lets no one pass this time
    */
  private def walk(
      allowed: String => Seq[String],
      live: Option[Set[String]] = None,
      first: Option[String] = None
  )(visit: (String, TaskWait) => Unit): Option[Start] =
    val now  = clock()
    val held = mutable.HashSet.empty[String]
    // Those that let others pass, by the machine they wait for
    val over = mutable.HashMap.empty[String, Vector[String]]
    // Where a task that needs its machine alone runs, or waits and lets no one pass
    val taken = mutable.HashSet.from(machines.keysIterator.filter(on(_).exists(_.alone)))
    var start = Option.empty[Start]
    // The first that could start but lets others pass. It starts if no other one does
    var later = Option.empty[Start]
    val line  = waiting.valuesIterator
    while start.isEmpty && line.hasNext && !live.exists(_.forall(held.contains)) do
      val e      = line.next()
      val usable = allowed(e.taskId).filter(m => machines.get(m).exists(e.needs.fitsIn))
      val open   = usable.filterNot(held.contains)
      val free   =
        if !e.needs.alone && usable.forall(m => over.contains(m) || taken.contains(m)) then
          open
        else
          open.filterNot(over.contains)
      val best     = leastBusy(free.filter(blocker(e.needs, _).isEmpty))
      val letsPass = yields(e, now) && !first.contains(e.taskId)
      if best.isDefined && !letsPass then
        start = best.map(m => Start(e, m, over.getOrElse(m, Vector.empty)))
      else
        val hold = best.orElse(
          leastBusy(
            if e.needs.alone then
              open
            else
              free
          )
        )
        if letsPass then
          hold.foreach(m => over(m) = over.getOrElse(m, Vector.empty) :+ e.taskId)
          later = later.orElse(best.map(Start(e, _)))
        else
          held ++= hold
          if e.needs.alone then
            taken ++= hold
        val why =
          if best.isDefined then
            TaskWait.Turn
          else
            hold
              .flatMap(blocker(e.needs, _))
              .orElse(usable.headOption.map(TaskWait.Behind(_)))
              .getOrElse(TaskWait.NoRunner)
        visit(e.taskId, why)
    end while
    start.orElse(later)

  end walk

  /**
    * Gives the next task to a machine; None when no waiting task can start
    *
    * @param live
    *   the machines that `allowed` names at most. The search ends once older tasks hold all of them
    */
  def startNext(
      allowed: String => Seq[String],
      live: Set[String] = machines.keySet
  ): Option[(String, String)] = walk(allowed, Some(live))((_, _) => ()).map { s =>
    val e = s.entry
    waiting -= e.seq
    seqs -= e.taskId
    placed += e.taskId -> (e, s.machine)
    val now = clock()
    s.passed.foreach(passedAt.getOrElseUpdate(_, now))
    (e.taskId, s.machine)
  }

  /** Why each waiting task doesn't start, once no other one can */
  def waits(allowed: String => Seq[String]): Map[String, TaskWait] =
    val out   = Map.newBuilder[String, TaskWait]
    val start = walk(allowed)((id, why) => out += id -> why)
    val known = out.result()
    // Those behind a task that starts with the next dispatch aren't decided yet
    if start.isEmpty then
      known
    else
      known ++
        waiting.valuesIterator.map(_.taskId).filterNot(known.contains).map(_ -> TaskWait.Turn)

  /** Drops a waiting task, or frees the machine of one that ended; false for an unknown one */
  def remove(taskId: String): Boolean =
    passedAt -= taskId
    seqs.remove(taskId) match
      case Some(seq) =>
        waiting -= seq
        true
      case None =>
        placed.remove(taskId).isDefined

  /** Puts a task that didn't start back in its place in the line */
  def giveBack(taskId: String): Unit = placed
    .remove(taskId)
    .foreach { (e, _) =>
      waiting += e.seq -> e
      seqs += e.taskId -> e.seq
    }

  /**
    * Gives a task that didn't start to another machine, if it can start there now by the rules of
    * [[startNext]]; else it stays where it is
    */
  def move(taskId: String, allowed: String => Seq[String]): Option[String] = placed
    .get(taskId)
    .flatMap { (e, from) =>
      giveBack(taskId)
      val to = walk(allowed, first = Some(taskId))((_, _) => ()).collect {
        case s if s.entry.taskId == taskId && s.machine != from =>
          s.machine
      }
      waiting -= e.seq
      seqs -= taskId
      placed += taskId -> (e, to.getOrElse(from))
      to
    }

  /**
    * Puts a task that needs its machine alone, and didn't start, back in the line if another one
    * can then start there; else it stays where it is, and the result is false
    */
  def letPass(taskId: String, allowed: String => Seq[String]): Boolean = placed
    .get(taskId)
    .filter(_._1.needs.alone)
    .exists { (e, from) =>
      giveBack(taskId)
      val passes = walk(allowed)((_, _) => ()).exists(s =>
        s.machine == from && s.entry.taskId != taskId
      )
      if !passes then
        waiting -= e.seq
        seqs -= taskId
        placed += taskId -> (e, from)
      passes
    }

end TaskPlacement
