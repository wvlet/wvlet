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
package wvlet.lang.engine.distributed

import wvlet.lang.lstore.ObjectLogStorage
import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.log.LogSupport

import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable

/**
  * When an [[ExchangeCleaner]] works: a running query says it is alive every `aliveMillis`, an
  * ended query's folder is deleted again after `lateMillis` for what its workers wrote late, and
  * every `sweepMillis` the folders of queries without a new object for `keptMillis` are deleted
  */
final case class CleanerOptions(
    aliveMillis: Long = 10L * 60 * 1000,
    lateMillis: Long = 10L * 60 * 1000,
    sweepMillis: Long = 60L * 60 * 1000,
    keptMillis: Long = 24L * 60 * 60 * 1000,
    deleteThreads: Int = 8
):
  def withAliveMillis(ms: Long): CleanerOptions = copy(aliveMillis = ms)
  def withLateMillis(ms: Long): CleanerOptions  = copy(lateMillis = ms)
  def withSweepMillis(ms: Long): CleanerOptions = copy(sweepMillis = ms)
  def withKeptMillis(ms: Long): CleanerOptions  = copy(keptMillis = ms)
  def withDeleteThreads(n: Int): CleanerOptions = copy(deleteThreads = n)

/**
  * Deletes the exchange objects of durable queries from `store`, on a thread of its own: of each
  * query that ended, and of queries that a coordinator left behind when it died
  * (`design/distributed.md`, Durability levels). `running` gives the durable queries that run here
  * now. Coordinators may share a location: each keeps the others' running queries, as they say they
  * are alive. Only folders with the name of a query are touched
  */
class ExchangeCleaner(
    store: ExchangeStore,
    running: () => Set[String],
    options: CleanerOptions = CleanerOptions()
) extends AutoCloseable
    with LogSupport:
  private val lock = Object()
  // Queries to delete, each with the time it is due. Guarded by `lock`
  private val due = mutable.ArrayBuffer.empty[(String, Long)]
  @volatile
  private var closed = false

  private var lastAlive = 0L
  private var lastSweep = 0L

  private val thread = Thread(() => loop(), "wvlet-exchange-cleaner")
  thread.setDaemon(true)

  def start(): Unit = thread.start()

  /** Delete the objects of `query`, which this coordinator no longer runs */
  def queryEnded(query: String): Unit = lock.synchronized {
    val now = System.currentTimeMillis()
    due += query -> now
    due += query -> (now + options.lateMillis)
    lock.notifyAll()
  }

  /** Stop; what is left is deleted by a later cleaner of the location */
  def close(): Unit =
    closed = true
    lock.synchronized(lock.notifyAll())
    thread.interrupt()

  private def loop(): Unit =
    try
      while !closed do
        val now = System.currentTimeMillis()
        if now - lastAlive >= options.aliveMillis then
          lastAlive = now
          running().foreach(q => attempt(s"renew query ${q}")(store.journal(q).markAlive()))
        val ended = lock.synchronized {
          val (ready, later) = due.partition(_._2 <= now)
          due.clear()
          due ++= later
          ready.map(_._1).distinct.toSeq
        }
        ended.foreach(q => attempt(s"delete the exchange objects of query ${q}")(purge(q)))
        if now - lastSweep >= options.sweepMillis then
          lastSweep = now
          attempt(s"look for leftovers under ${store.root}")(sweep(now))
        lock.synchronized {
          val next = (
            due.iterator.map(_._2) ++
              Iterator(lastAlive + options.aliveMillis, lastSweep + options.sweepMillis)
          ).min
          val wait = next - System.currentTimeMillis()
          if !closed && wait > 0 then
            lock.wait(wait)
        }
    catch
      case _: InterruptedException =>
        ()

  // A store that fails now is asked again later
  private def attempt(what: String)(f: => Unit): Unit =
    if !closed then
      try
        f
      catch
        case e: Exception if !e.isInstanceOf[InterruptedException] && !closed =>
          warn(s"Failed to ${what}: ${e}")
        case _: Exception if closed =>
          ()

  /**
    * Delete the folders of queries that nothing has written to since `now` minus the time they are
    * kept. Returns the queries deleted
    */
  def sweep(now: Long): Seq[String] =
    val old = now - options.keptMillis
    // An object whose time can't be read keeps its query
    def isOld(o: ObjectInfo): Boolean = o
      .lastModified
      .flatMap(ObjectLogStorage.parseTime)
      .exists(_ < old)
    val folders = store
      .io
      .list(
        store
          .root
          .copy(key =
            if store.root.key.isEmpty then
              ""
            else
              s"${store.root.key}/"
          ),
        recursive = false
      )
      .filter(_.isDirectory)
      .map(_.uri.key.stripSuffix("/").split('/').last)
      .filter(ExchangeCleaner.isQuery)
    val live      = running()
    val abandoned = folders.filter { q =>
      !live.contains(q) && {
        val objects = store.journal(q).objects()
        objects.nonEmpty && objects.forall(isOld)
      }
    }
    abandoned.foreach { q =>
      info(s"Deleting the exchange objects of query ${q}, which a stopped server left behind")
      purge(q)
    }
    abandoned

  end sweep

  private def purge(query: String): Unit =
    val objects = store.journal(query).objects()
    val next    = AtomicInteger()
    val failure = java.util.concurrent.atomic.AtomicReference[Exception](null)
    val threads =
      IndexedSeq.tabulate(options.deleteThreads.min(objects.size)) { i =>
        val t = Thread(
          () =>
            try
              var k = next.getAndIncrement()
              while k < objects.size && !closed && failure.get() == null do
                store.io.delete(objects(k).uri)
                k = next.getAndIncrement()
            catch
              case e: Exception =>
                failure.compareAndSet(null, e)
                ()
          ,
          s"wvlet-exchange-delete-${i}"
        )
        t.setDaemon(true)
        t.start()
        t
      }
    threads.foreach(_.join())
    Option(failure.get()).foreach(e => throw e)

  end purge

end ExchangeCleaner

object ExchangeCleaner:
  // The ids a coordinator with an exchange store gives its queries
  private val QueryId = "q[0-9a-f]{1,12}-[0-9]+".r

  /** Whether `name` is the folder of a query */
  def isQuery(name: String): Boolean = QueryId.matches(name)
