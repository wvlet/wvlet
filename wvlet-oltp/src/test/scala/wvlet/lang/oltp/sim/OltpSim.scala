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
package wvlet.lang.oltp.sim

import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.TxnRecord
import wvlet.lang.oltp.Write

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
  * What a run drives the log with: made-up records appended densely (`records`), or clients'
  * transactions through sequencers and replicas (`txns`)
  */
enum SimWorkload:
  case Records,
    Txns

  def label: String = toString.toLowerCase

object SimWorkload:
  def parse(s: String): SimWorkload = values
    .find(_.label == s.trim.toLowerCase)
    .getOrElse(throw IllegalArgumentException(s"Unknown workload ${s}: records or txns"))

/**
  * What a run did, so that a test can tell it from one that did nothing: the epochs started, the
  * longest acknowledged log, the crashes injected in file calls, and the transactions whose clients
  * heard that they committed or were rejected
  */
case class SimCounts(
    epochs: Long = 0,
    ackedLength: Long = 0,
    crashes: Long = 0,
    committed: Long = 0,
    rejected: Long = 0
):
  def +(o: SimCounts): SimCounts = SimCounts(
    epochs + o.epochs,
    ackedLength + o.ackedLength,
    crashes + o.crashes,
    committed + o.committed,
    rejected + o.rejected
  )

/**
  * The outcome of one seeded run: the history digest, a summary, and the violation if an invariant
  * broke, with the last events before it
  */
case class SimResult(
    seed: Long,
    workload: SimWorkload,
    digest: Long,
    events: Long,
    summary: String,
    counts: SimCounts,
    violation: Option[String],
    trace: Seq[String]
):
  def ok: Boolean = violation.isEmpty

  /** The command that replays this seed */
  def reproduce: String = OltpSim.reproduce(seed, workload)

  def report: String =
    violation match
      case None =>
        s"seed ${seed} (${workload.label}): ok, ${events} events, ${summary}"
      case Some(v) =>
        (
          Seq(
            s"seed ${seed} (${workload.label}) FAILED: ${v}",
            s"  ${summary}",
            s"  reproduce: ${reproduce}"
          ) ++ trace.takeRight(60).map("  | " + _)
        ).mkString("\n")

/**
  * Seeded runs of the OLTP simulation (`plans/2026-12-13-oltp-m6-simulation.md`). A run draws its
  * fault rates from its seed, runs clients' transactions with faults for a while, heals every
  * fault, starts a last writer, and checks that it recovers with every acknowledged prefix and that
  * the history in its log is serializable ([[TxnSim]]).
  *
  * `main` sweeps seeds: `./sbt "oltpJVM/Test/runMain wvlet.lang.oltp.sim.OltpSim 0 10000"` runs
  * seeds 0 to 9999 (add `--records` for that workload) and prints each failure with the command
  * that replays it.
  */
object OltpSim:
  /** The environment variable [[OltpSimulationTest]] reads seeds from */
  val seedsEnv = "OLTP_SIM_SEEDS"

  /** The environment variable [[OltpSimulationTest]] reads the workload of those seeds from */
  val workloadEnv = "OLTP_SIM_WORKLOAD"

  def reproduce(seed: Long, workload: SimWorkload): String =
    s"""${workloadEnv}=${workload
        .label} ${seedsEnv}=${seed} ./sbt "oltpJVM/testOnly *OltpSimulationTest""""

  /** Runs seed `seed` of `workload` with faults for `faultMicros` of simulated time */
  def run(
      seed: Long,
      workload: SimWorkload = SimWorkload.Txns,
      faultMicros: Long = 1000000L
  ): SimResult =
    val loop      = SimLoop(seed)
    val net       = SimNet(loop)
    var tier      = Option.empty[LogTierSim]
    var txns      = Option.empty[TxnSim]
    val violation =
      try
        val faults = LogFaults.draw(loop.rng)
        loop.note(s"faults ${faults}")
        net.dropRate = faults.dropRate
        net.maxDelayMicros = faults.maxDelayMicros
        val t = LogTierSim(loop, net, faults)
        tier = Some(t)
        if workload == SimWorkload.Txns then
          txns = Some(TxnSim(loop, net, t))
        drive(loop, net, t, txns, faultMicros)
        None
      catch
        case e: SimViolation =>
          Some(e.getMessage)
        case e: Throwable =>
          Some(s"${e.getClass.getName}: ${e.getMessage}")
    SimResult(
      seed,
      workload,
      loop.digest,
      loop.eventCount,
      (tier.map(_.summary) ++ txns.map(_.summary)).mkString(", "),
      SimCounts(
        tier.fold(0L)(_.epochs),
        tier.fold(0L)(_.ackedLength),
        tier.fold(0L)(_.crashes),
        txns.fold(0L)(_.committed),
        txns.fold(0L)(_.rejected)
      ),
      violation,
      loop.recentTrace
    )

  end run

  /** Runs `f` at random intervals of `mean` on average, while `active` holds */
  private def every(loop: SimLoop, mean: Long, what: String, active: => Boolean)(f: => Unit): Unit =
    def next(): Unit =
      loop.after(1 + loop.rng.nextLong(2 * mean), what) {
        if active then
          f
          next()
      }
    next()

  private def drive(
      loop: SimLoop,
      net: SimNet,
      t: LogTierSim,
      txns: Option[TxnSim],
      faultMicros: Long
  ): Unit =
    val rng       = loop.rng
    var faulty    = true
    var appending = true
    t.current.start()

    txns match
      case Some(x) =>
        x.start()
      case None =>
        def appendLoop(): Unit =
          loop.after(1000 + rng.nextLong(4000), "append") {
            if appending then
              t.writers
                .filterNot(_.isStopped)
                .foreach(w => w.append(madeUp(w.name, w.writer.length, 1 + rng.nextInt(3))))
              appendLoop()
          }
        appendLoop()
    def archiveLoop(): Unit =
      loop.after(30000 + rng.nextLong(60000), "archive") {
        if appending then
          t.current.archiveAcked()
          archiveLoop()
      }
    archiveLoop()
    every(loop, t.faults.nodeCrashEvery, "power loss", faulty) {
      t.nodes(rng.nextInt(t.nodes.size)).powerLoss()
    }
    every(loop, t.faults.wipeEvery, "lost disk", faulty) {
      if t.canWipe then
        t.nodes(rng.nextInt(t.nodes.size)).wipe()
    }
    txns.foreach(x =>
      every(loop, t.faults.nodeCrashEvery, "replica crash", faulty)(x.crashReplica())
    )
    every(loop, t.faults.failoverEvery, "failover", faulty) {
      t.failover(zombie = rng.nextDouble() < t.faults.zombieRate)
    }
    every(loop, t.faults.partitionEvery, "partition", faulty) {
      val names = t.nodes.map(_.name) :+ t.current.name
      val name  = names(rng.nextInt(names.size))
      net.isolate(name)
      loop.note(s"isolate ${name}")
      loop.after(5000 + rng.nextLong(100000), s"heal ${name}")(net.heal(name))
    }
    loop.runUntil(faultMicros)

    // Heal every fault; a last writer must then recover with every acknowledged prefix
    faulty = false
    t.faultsOn = false
    net.dropRate = 0
    net.healAll()
    t.nodes
      .foreach { nd =>
        nd.fs.armed = false
        nd.restart()
      }
    val last = t.failover(zombie = false)
    loop.runUntil(faultMicros + 5000000L, last.isServing)
    txns.foreach(_.stopClients())
    appending = false
    // Answers to the last commits arrive, and the writer acknowledges what it appended
    loop.runUntil(loop.now + 200000L)
    t.finalCheck()
    val w = t.current
    SimCheck.expect(
      w.writer.acknowledged == w.writer.length,
      s"${w.name} acknowledged ${w.writer.acknowledged} of ${w.writer.length}"
    )
    txns.foreach(_.finalCheck(t.records(w, 1, w.writer.length)))

  end drive

  /** `n` records after version `v0`, each writing a key that names its writer */
  private def madeUp(writer: String, v0: Long, n: Int): IndexedSeq[TxnRecord] = (1 to n).map { k =>
    TxnRecord(v0 + k, IndexedSeq(Write(Bytes(s"${writer}-${v0 + k}"), Some(Bytes("v")))))
  }

  /**
    * Sweeps seeds `from` until `to` (arguments), printing failures, or every run with `-v`; exits 1
    * if any failed
    */
  def main(args: Array[String]): Unit =
    val from     = args.headOption.flatMap(_.toLongOption).getOrElse(0L)
    val to       = args.lift(1).flatMap(_.toLongOption).getOrElse(from + 1000)
    val verbose  = args.contains("-v")
    val workload =
      if args.contains("--records") then
        SimWorkload.Records
      else
        SimWorkload.Txns
    val failed = AtomicInteger()
    val next   = AtomicLong(from)
    // Runs share nothing, so each core takes the next seed
    val threads = (1 to Runtime.getRuntime.availableProcessors().min((to - from).toInt)).map { i =>
      val t = Thread(
        () =>
          var s = next.getAndIncrement()
          while s < to do
            val r = run(s, workload)
            if !r.ok then
              failed.incrementAndGet()
            if !r.ok || verbose then
              println(r.report)
            s = next.getAndIncrement()
        ,
        s"sim-${i}"
      )
      t.start()
      t
    }
    threads.foreach(_.join())
    println(s"Ran seeds ${from} until ${to}: ${failed.get} failed")
    if failed.get > 0 then
      sys.exit(1)

  end main

end OltpSim
