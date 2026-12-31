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
package wvlet.lang.lstore

import wvlet.lang.lstore.CommitResult.*
import wvlet.lang.lstore.KeyValueLog.*
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.*
import scala.util.Random

/**
  * Four committers, each with several clients, commit to one log through fault-injecting storage:
  * dropped acks, delayed and duplicated puts, failed calls, and crashes, after which the committer
  * restarts from the log. Every transaction must be committed exactly once at the seq it was told,
  * rejected and absent, or unknown and in the log at most once.
  */
class LogCommitFaultTest extends UniTest:
  private val committers      = 4
  private val clientsPerNode  = 4
  private val txsPerClient    = 60
  private val counters        = (0 until 4).map(i => s"counter${i}")
  private val restartsPerNode = 5

  test("should commit every transaction once or report it rejected or unknown") {
    val stats = (1 to 3).map(runRound)
    // The runs must have hit every fault, so the test can't pass vacuously
    val faults = stats.flatMap(_.faults).groupMapReduce(_._1)(_._2)(_ + _)
    StorageFault
      .values
      .filterNot(_ == StorageFault.CrashTorn)
      .foreach(f => faults.getOrElse(f, 0) > 0 shouldBe true)
    stats.map(_.restarts).sum > 0 shouldBe true
    stats.map(_.lostRaces).sum > 0 shouldBe true
    stats.map(_.unknown).sum > 0 shouldBe true
    stats.map(_.conflicts).sum > 0 shouldBe true
    stats.map(_.groupedBatches).sum > 0 shouldBe true
  }

  /** The faults of `plan`, but the `n`th put lands and then the process dies */
  private def crashAfterPut(n: Int, plan: FaultPlan): FaultPlan =
    val puts = AtomicInteger(0)
    (call, path) =>
      if call == StorageCall.PutIfAbsent && puts.incrementAndGet() == n then
        Some(StorageFault.CrashAfter)
      else
        plan.next(call, path)

  private case class RoundStats(
      faults: Map[StorageFault, Int],
      restarts: Int,
      lostRaces: Int,
      unknown: Int,
      conflicts: Int,
      groupedBatches: Int
  )

  private def runRound(round: Int): RoundStats =
    val mem      = MemoryLogStorage()
    val storages = ConcurrentLinkedQueue[FaultyLogStorage]()
    val restarts = AtomicInteger(0)
    val races    = AtomicInteger(0)

    def newNode(id: Int, generation: Int): (Node, FaultyLogStorage) =
      val random = FaultPlan.random(
        seed = round * 1000L + id * 100L + generation,
        writeRate = 0.25,
        readFailureRate = 0.05,
        // Later generations don't crash, so every node finishes
        crashRate =
          if generation > 0 && generation < restartsPerNode then
            0.01
          else
            0.0
      )
      // Random crashes rarely hit a write, so every node's first generation crashes after one
      val plan =
        if generation == 0 then
          crashAfterPut(5, random)
        else
          random
      val faulty = FaultyLogStorage(mem, plan)
      storages.add(faulty)
      (Node(faulty, s"node${id}-${generation}", maxBatch = 8), faulty)

    val nodes = (0 until committers).map(id => AtomicReference(newNode(id, 0)._1))
    val gens  = (0 until committers).map(_ => AtomicInteger(0))

    // A crashed committer is replaced once, by whichever of its clients sees the crash first
    def restart(id: Int, crashed: Node): Unit = nodes(id).synchronized {
      if nodes(id).get() eq crashed then
        races.addAndGet(crashed.committer.lostRaces.toInt)
        restarts.incrementAndGet()
        nodes(id).set(newNode(id, gens(id).incrementAndGet())._1)
    }

    val results = ConcurrentLinkedQueue[(LogTransaction, CommitResult)]()
    val pool    = Executors.newFixedThreadPool(committers * clientsPerNode)
    try
      val clients =
        for
          id <- 0 until committers;
          c  <- 0 until clientsPerNode
        yield pool.submit[Unit] { () =>
          val rand = Random(round * 31L + id * 7L + c)
          for i <- 0 until txsPerClient do
            val node  = nodes(id).get()
            val txId  = s"r${round}-n${id}-c${c}-${i}"
            val blind = rand.nextBoolean()
            val t     =
              if blind then
                tx(txId, Seq(put(s"key-${txId}", i.toLong)))
              else
                val k = counters(rand.nextInt(counters.size))
                // Read at whatever this node has applied; it may be stale, then the commit conflicts
                val v = node.relation.at(node.state.appliedSeq).lookup(k)
                tx(txId, Seq(put(k, v.getOrElse(0L) + 1)), Seq(expect(k, v)))
            val r = node.committer.submit(t)
            results.add(t -> r)
            if node.committer.stoppedBy.isDefined then
              restart(id, node)
        }
      clients.foreach(_.get(5, TimeUnit.MINUTES))
    finally
      pool.shutdownNow()

    // Requests still in flight eventually land
    storages.asScala.foreach(_.releaseHeld())
    nodes.foreach(n => races.addAndGet(n.get().committer.lostRaces.toInt))

    val log    = readLog(mem)
    val states = naiveStates(log)
    val placed = log.flatMap((seq, batch) => batch.transactions.map(_.txId -> seq))
    placed.map(_._1).distinct.size shouldBe placed.size
    val seqOf = placed.toMap

    val all = results.asScala.toSeq
    all.size shouldBe committers * clientsPerNode * txsPerClient
    var unknownLanded = 0
    for (t, r) <- all do
      r match
        case Committed(seq) =>
          seqOf.get(t.txId) shouldBe Some(seq)
        case Conflict(_) =>
          seqOf.get(t.txId) shouldBe None
        case Unknown(_, _) =>
          if seqOf.contains(t.txId) then
            unknownLanded += 1
    seqOf.keySet.subsetOf(all.map(_._1.txId).toSet) shouldBe true

    val replayed = Node(mem, "replay")
    replayed.follower.catchUp() shouldBe log.size.toLong
    replayed.at(log.size.toLong) shouldBe states.last

    val faults  = storages.asScala.toSeq.flatMap(_.injectedCounts).groupMapReduce(_._1)(_._2)(_ + _)
    val counts  = all.groupMapReduce(_._2.getClass.getSimpleName)(_ => 1)(_ + _)
    val grouped = log.count(_._2.transactions.size > 1)
    info(
      s"round ${round}: ${log
          .size} batches (${grouped} with several transactions), results ${counts}, " +
        s"unknown that landed ${unknownLanded}, lost races ${races.get()}, restarts ${restarts
            .get()}, " + s"faults ${faults}"
    )
    RoundStats(
      faults,
      restarts.get(),
      races.get(),
      counts.getOrElse("Unknown", 0),
      counts.getOrElse("Conflict", 0),
      grouped
    )

  end runRound

end LogCommitFaultTest
