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
package wvlet.lang.cdpbench

import wvlet.lang.BuildInfo
import wvlet.lang.api.StatusCode

import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.InputStream
import java.io.ObjectInputStream
import java.io.ObjectOutputStream
import java.io.ObjectStreamClass
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.StandardCopyOption
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

/**
  * What a [[CdpBenchArm]] keeps in memory between two epochs, besides its database: its
  * measurements, the rules and streams, the replay clock, and the bookkeeping of the output tables
  */
case class CdpArmState(
    metrics: Seq[CdpStepMetric],
    flowMetrics: Seq[CdpFlowMetric],
    modelMetrics: Seq[CdpModelMetric],
    stateMetrics: Seq[CdpStateMetric],
    freshness: Seq[CdpFreshness],
    maintenance: Seq[CdpMaintenance],
    segmentCosts: Seq[CdpSegmentCost],
    probeRows: Seq[CdpProbeRow],
    initialRules: Seq[CdpAudienceRule],
    audienceRules: Seq[CdpAudienceRule],
    ruleStream: Seq[CdpRuleChange],
    ruleEpochs: Seq[(Int, CdpRuleEpoch)],
    probeStream: Seq[CdpProbe],
    queuedProbes: Option[(String, CdpEpoch, Seq[CdpProbe])],
    builtAudiences: Map[Int, Seq[String]],
    lastCommitSec: Double,
    lastJourneyEpoch: Int,
    idsFile: Option[String],
    tableStates: Map[String, CdpTableState],
    tableVersions: Map[String, Set[Long]]
)

/**
  * The smallest piece of a sweep cell a process finishes before it may stop: one strategy's init
  * (epoch 0) or epoch, or with no strategy, the check of every strategy after an epoch
  */
case class CdpSweepUnit(epoch: Int, strategy: Option[String])

object CdpSweepUnit:
  /** The units of a cell in the order they run */
  def all(strategies: Seq[String], epochs: Int): Seq[CdpSweepUnit] =
    strategies.map(s => CdpSweepUnit(0, Some(s))) ++
      (1 to epochs).flatMap(e =>
        strategies.map(s => CdpSweepUnit(e, Some(s))) :+ CdpSweepUnit(e, None)
      )

  /**
    * The first epoch that a process which continues with the `remaining` units runs for a strategy,
    * whose times include JIT compilation. Strategies differ when the last process stopped within an
    * epoch
    */
  def restartEpoch(remaining: Seq[CdpSweepUnit], strategy: String): Option[Int] = remaining
    .find(_.strategy.contains(strategy))
    .map(_.epoch)

/** The units a cell finished, in order, with the seconds each took */
case class CdpCellProgress(done: Seq[(CdpSweepUnit, Double)] = Nil):
  def wallSec: Double                                       = done.map(_._2).sum
  def add(unit: CdpSweepUnit, sec: Double): CdpCellProgress = copy(done = done :+ (unit -> sec))

  /** The last epoch `strategy` finished (0 is its init); None before its init */
  def lastEpoch(strategy: String): Option[Int] =
    done
      .collect { case (CdpSweepUnit(e, Some(`strategy`)), _) =>
        e
      }
      .lastOption

  /** Whether the check of `epoch` is finished */
  def checked(epoch: Int): Boolean = done.exists(_._1 == CdpSweepUnit(epoch, None))

  /**
    * The seconds of the last epoch of the same strategy (or check) as `unit`, or for an init, of
    * the longest init; None when none is done
    */
  def estimateSec(unit: CdpSweepUnit): Option[Double] =
    if unit.epoch == 0 then
      done.filter(_._1.epoch == 0).map(_._2).maxOption
    else
      done.findLast((u, _) => u.epoch > 0 && u.strategy == unit.strategy).map(_._2)

  /** The seconds of `strategy`'s init */
  def initSec(strategy: String): Option[Double] = done
    .find(_._1 == CdpSweepUnit(0, Some(strategy)))
    .map(_._2)

end CdpCellProgress

/**
  * The time a sweep process may take: `limitSec` (None: no limit) against `elapsedSec`, the seconds
  * since it started
  */
class CdpSweepBudget(limitSec: Option[Double], elapsedSec: () => Double):
  private var worked = false

  /** Record that the process finished a unit */
  def finishedUnit(): Unit = worked = true

  /**
    * Whether to start the first of the `remaining` units, whose times are expected from `progress`,
    * then from the previous cell's (`prior`). An epoch starts only when all of it is expected to
    * fit, so the strategies stop on the same epoch, unless a whole epoch exceeds the limit. The
    * first unit of a process always starts, so every process gets further
    */
  def allows(
      remaining: Seq[CdpSweepUnit],
      progress: CdpCellProgress,
      prior: CdpCellProgress = CdpCellProgress()
  ): Boolean =
    def estimate(u: CdpSweepUnit): Double = progress
      .estimateSec(u)
      .orElse(prior.estimateSec(u))
      // A first epoch builds about as much as the init
      .orElse(u.strategy.flatMap(progress.initSec))
      .getOrElse(0.0)
    limitSec.forall { limit =>
      val unit       = remaining.head
      val startsNext = !progress.done.lastOption.exists(_._1.epoch == unit.epoch)
      val epochSec   = remaining.takeWhile(_.epoch == unit.epoch).map(estimate).sum
      val needed     =
        if unit.epoch > 0 && startsNext && epochSec <= limit then
          epochSec
        else
          estimate(unit)
      !worked || elapsedSec() + needed <= limit
    }

end CdpSweepBudget

object CdpSweepBudget:
  /** No limit */
  def unlimited: CdpSweepBudget = CdpSweepBudget(None, () => 0.0)

  /** A budget of `limitSec` that starts now */
  def startingNow(limitSec: Option[Double]): CdpSweepBudget =
    val t0 = System.nanoTime()
    CdpSweepBudget(limitSec, () => (System.nanoTime() - t0) / 1e9)

/**
  * What a cell's stored files belong to: the build, a hash of the Flow and model files, which are
  * read when the process starts, the run parameters, and the strategies. A cell continues only with
  * the same one: measurements of two builds or parameter sets don't mix
  */
case class CdpCellIdentity(build: String, flows: Int, run: CdpRun, strategies: Seq[String])

object CdpCellIdentity:
  def of(run: CdpRun, strategies: Seq[CdpStrategy]): CdpCellIdentity = CdpCellIdentity(
    BuildInfo.version,
    (CdpBenchArm.flowSources ++ CdpAutoModels.sources).hashCode,
    run,
    strategies.map(_.name)
  )

/**
  * The stored state of one sweep cell in its folder `dir`: while it runs, `checkpoint/progress.bin`
  * with the finished units and `checkpoint/<strategy>/<epoch>/` with the state and the database of
  * each strategy after its last unit, and once it is finished, `cell.bin` with its measurements.
  *
  * The databases are hard links to the data files, which L-Store never changes, and copies of the
  * other files. A process that continues the cell starts from these copies, so the units a killed
  * process left unfinished run again from the same state
  */
class CdpCellStore(dir: Path, identity: CdpCellIdentity):
  import CdpCellStore.*

  private val checkpoint   = dir.resolve("checkpoint")
  private val progressFile = checkpoint.resolve("progress.bin")
  private val cellFile     = dir.resolve("cell.bin")

  /** The measurements of the cell when it is finished */
  def finished: Option[CdpSweepCell] = readFor[CdpSweepCell](cellFile)

  /** The units finished so far */
  def progress: CdpCellProgress = readFor[CdpCellProgress](progressFile).getOrElse(
    CdpCellProgress()
  )

  /** Store the state and the database of `arm` after `epoch` */
  def saveArm(arm: CdpBenchArm, epoch: Int): Unit =
    val to = armFolder(arm.arm, epoch)
    deleteTree(to)
    copyParts(arm.dbPath, to.resolve("db").toString)
    write(to.resolve("state.bin"), arm.state)

  /**
    * Store the state of `arm` after the check of `epoch`, beside the one before it: until the check
    * is recorded as finished, a process that continues must start from the state before
    */
  def saveCheckedState(arm: CdpBenchArm, epoch: Int): Unit = write(
    armFolder(arm.arm, epoch).resolve(CheckedState),
    arm.state
  )

  /** Record the finished units, and drop the copies of `strategy` they supersede */
  def saveProgress(progress: CdpCellProgress): Unit =
    write(progressFile, (identity, progress))
    identity
      .strategies
      .foreach { s =>
        progress
          .lastEpoch(s)
          .foreach { last =>
            children(checkpoint.resolve(s)).filterNot(_ == armFolder(s, last)).foreach(deleteTree)
          }
      }

  /** Replace the database at `dbPath` by the copy of `strategy` after `epoch`; returns its state */
  def restoreArm(strategy: String, epoch: Int, dbPath: String): CdpArmState =
    val from = armFolder(strategy, epoch)
    deleteArm(dbPath)
    copyParts(from.resolve("db").toString, dbPath)
    val checked = from.resolve(CheckedState)
    read[CdpArmState](
      if progress.checked(epoch) && Files.exists(checked) then
        checked
      else
        from.resolve("state.bin")
    )

  /** Store the finished cell and drop its checkpoint */
  def finish(cell: CdpSweepCell): Unit =
    write(cellFile, (identity, cell))
    dropCheckpoint()

  /** Delete the stored state of the running cell */
  def dropCheckpoint(): Unit = deleteTree(checkpoint)

  private def armFolder(strategy: String, epoch: Int): Path = checkpoint
    .resolve(strategy)
    .resolve(epoch.toString)

  private def readFor[A](file: Path): Option[A] =
    Option.when(Files.exists(file)) {
      val (stored, value) = read[(CdpCellIdentity, A)](file)
      if stored != identity then
        val differs = Seq(
          "build"          -> (stored.build != identity.build),
          "flow files"     -> (stored.flows != identity.flows),
          "run parameters" -> (stored.run != identity.run),
          "strategies"     -> (stored.strategies != identity.strategies)
        ).filter(_._2).map(_._1)
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${dir} was measured with another ${differs.mkString(", ")}: use another --name, or " +
              s"delete the folder (its build: ${stored.build}, this one: ${identity.build})"
          )
      value
    }

end CdpCellStore

object CdpCellStore:
  /** The file with a strategy's state after the check of its epoch, if the check changes it */
  private[cdpbench] val CheckedState = "state-checked.bin"

  /** The suffixes of an arm's `dbPath` that hold its state on disk */
  private val stateParts = Seq("", "-ids")

  /** The suffixes of an arm's `dbPath` of everything it writes */
  private val allParts =
    stateParts ++ Seq("-warehouse", "-work", "-probe-work", "-models", "-clock.csv")

  /** Delete an arm's database and its other files */
  def deleteArm(dbPath: String): Unit = allParts.foreach(s =>
    deleteTree(Paths.get(s"${dbPath}${s}"))
  )

  private def copyParts(from: String, to: String): Unit = stateParts.foreach { s =>
    copyTree(Paths.get(s"${from}${s}"), Paths.get(s"${to}${s}"))
  }

  /** Copy a folder, with hard links to its Parquet files; nothing when it doesn't exist */
  private def copyTree(from: Path, to: Path): Unit =
    if Files.exists(from) then
      Using.resource(Files.walk(from)) { files =>
        files
          .iterator()
          .asScala
          .foreach { f =>
            val target = to.resolve(from.relativize(f).toString)
            if Files.isDirectory(f) then
              Files.createDirectories(target)
            else if f.toString.endsWith(".parquet") then
              Files.createLink(target, f)
            else
              Files.copy(f, target)
          }
      }

  private def children(dir: Path): Seq[Path] =
    if Files.exists(dir) then
      Using.resource(Files.list(dir))(_.iterator().asScala.toList)
    else
      Nil

  private def deleteTree(path: Path): Unit =
    if Files.exists(path) then
      Using.resource(Files.walk(path)) { files =>
        files.sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete(_))
      }

  // Moved into place, so a killed process leaves the old file or the new one
  private def write(file: Path, value: Any): Unit =
    Files.createDirectories(file.getParent)
    val tmp = file.resolveSibling(s"${file.getFileName}.tmp")
    Using.resource(ObjectOutputStream(BufferedOutputStream(Files.newOutputStream(tmp))))(
      _.writeObject(value)
    )
    Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)

  private def read[A](file: Path): A =
    try
      Using.resource(Input(BufferedInputStream(Files.newInputStream(file))))(
        _.readObject().asInstanceOf[A]
      )
    catch
      case NonFatal(e) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"can't read ${file} (${e}): if another build wrote it, use another --name or delete " +
              "the sweep's folder"
          )

  // Finds the bench's classes also under sbt, whose class loader of the Scala library, which reads
  // the elements of collections, doesn't see them
  private class Input(in: InputStream) extends ObjectInputStream(in):
    override def resolveClass(desc: ObjectStreamClass): Class[?] =
      try
        Class.forName(desc.getName, false, classOf[CdpCellStore].getClassLoader)
      catch
        case _: ClassNotFoundException =>
          super.resolveClass(desc)

end CdpCellStore
