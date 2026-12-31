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
package wvlet.lang.oltp.bench

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.oltp.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem

import wvlet.uni.io.IOPath
import java.sql.Connection
import java.sql.DriverManager
import java.sql.SQLException
import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable

/** The key-value operations a benchmark transaction uses */
trait KvTxn:
  def get(key: Bytes): Option[Bytes]
  def put(key: Bytes, value: Bytes): Unit
  def delete(key: Bytes): Unit
  def scanPrefix(prefix: Bytes, limit: Int): IndexedSeq[(Bytes, Bytes)]

  /** The first `limit` rows from key `from` on */
  def scan(from: Bytes, limit: Int): IndexedSeq[(Bytes, Bytes)]

/** A store the benchmark drives. [[transact]] retries a transaction that hits a conflict */
trait KvTarget extends AutoCloseable:
  def name: String
  private val retries = AtomicLong(0)

  /** Transactions retried after a conflict */
  def retryCount: Long = retries.get()

  /** Runs `body` in one transaction and commits it, retrying on a conflict */
  def transact[A](body: KvTxn => A): A =
    var result: Option[A] = None
    while result.isEmpty do
      attempt(body) match
        case Some(a) =>
          result = Some(a)
        case None =>
          retries.incrementAndGet()
    result.get

  /** Transactions of one operation, which a database may run in one round trip */
  def getOne(key: Bytes): Option[Bytes]                            = transact(_.get(key))
  def updateOne(key: Bytes, value: Bytes): Unit                    = transact(_.put(key, value))
  def scanOne(from: Bytes, limit: Int): IndexedSeq[(Bytes, Bytes)] = transact(_.scan(from, limit))

  /** Writes new rows in one transaction */
  def insertAll(rows: Seq[(Bytes, Bytes)]): Unit = transact { t =>
    rows.foreach((k, v) => t.put(k, v))
  }

  /** Called once after the initial rows are written, to finish the work that they caused */
  def finishLoad(): Unit = ()

  /** Counts a conflict of a transaction that runs again */
  protected def countRetry(): Unit = retries.incrementAndGet()

  /** One try: Some(result) when it committed, None on a conflict */
  protected def attempt[A](body: KvTxn => A): Option[A]

  /** Extra numbers to report, such as group sizes */
  def stats: Map[String, String] = Map.empty

  /**
    * The time a replica takes to reach the version committed now, in microseconds, when the target
    * has a replica
    */
  def sampleReplicaLagMicros(): Option[Long] = None

end KvTarget

/**
  * The prototype store. With `replicaOf`, the checkpoints that the store publishes, transactions
  * read on a client replica and commit through the store's HTTP server, waiting until the replica
  * has their commit (read-your-writes)
  */
class OltpTarget(val name: String, val store: OltpStore, replicaOf: Option[CheckpointStore] = None)
    extends KvTarget:
  private val server = replicaOf.map(_ => ReplicaServer.start(store))
  private val client =
    for
      checkpoints <- replicaOf
      s           <- server
    yield ReplicaClient(
      RemoteStore(s"http://127.0.0.1:${s.localPort}"),
      checkpoints,
      isolation = store.config.isolation
    )

  private val replica = client.map(_.replica)

  override protected def attempt[A](body: KvTxn => A): Option[A] =
    val t = replica.map(_.begin()).getOrElse(store.begin())
    try
      val a = body(
        new KvTxn:
          override def get(key: Bytes)                       = t.get(key)
          override def put(key: Bytes, value: Bytes)         = t.put(key, value)
          override def delete(key: Bytes)                    = t.delete(key)
          override def scanPrefix(prefix: Bytes, limit: Int) = t.scanPrefix(prefix, limit)
          override def scan(from: Bytes, limit: Int)         = t.scan(from, None, limit)
      )
      t.commit()
      Some(a)
    catch
      case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
        None
    finally
      t.rollback()

  // Merges that the load left would slow down the first runs, and closing the store abandons them
  override def finishLoad(): Unit =
    val policy             = CompactionPolicy(store.config.mergeWidth)
    def isSettled: Boolean =
      val s = store.stats.lsm
      s.frozen.isEmpty &&
      policy.pick(s.runs.map(r => CompactionPolicy.RunSize(r.bytes, r.size))).isEmpty
    while !isSettled do
      if store.hasFailed then
        throw IllegalStateException("The store failed while loading")
      Thread.sleep(100)

  override def stats: Map[String, String] =
    val s = store.stats
    Map(
      "groups"         -> s.groups.toString,
      "commits/group"  -> f"${s.commits.toDouble / s.groups.max(1)}%.1f",
      "aborts"         -> s.aborts.toString,
      "runs"           -> s.runs.toString,
      "flushedVersion" -> s.lsm.flushedVersion.toString,
      "buffer"         ->
        s"${s.buffer.usedBytes >> 20} of ${s.buffer.maxBytes >> 20} MB, hits=${s
            .buffer
            .hits} misses=${s.buffer.misses} evictions=${s.buffer.evictions}"
    )

  override def sampleReplicaLagMicros(): Option[Long] = replica.map { r =>
    val v     = store.currentVersion
    val start = System.nanoTime()
    r.waitFor(v, 60000)
    (System.nanoTime() - start) / 1000
  }

  override def close(): Unit =
    client.foreach(_.close())
    server.foreach(_.stop())
    store.close()

end OltpTarget

object OltpTarget:
  private def checkpointsFor(replica: Boolean): Option[CheckpointStore] =
    Option.when(replica)(CheckpointStore(MemoryObjectStore(), ObjectUri("bench", "checkpoints")))

  def inMemory(config: OltpConfig, replica: Boolean = false): OltpTarget =
    val checkpoints = checkpointsFor(replica)
    OltpTarget("oltp-memory", OltpStore.inMemory(config, checkpoints = checkpoints), checkpoints)

  def onDisk(dir: IOPath, config: OltpConfig, replica: Boolean = false): OltpTarget =
    val checkpoints = checkpointsFor(replica)
    OltpTarget("oltp-disk", OltpStore.open(dir, config, checkpoints = checkpoints), checkpoints)

  /**
    * The store on a log replicated on 3 [[LogNode]]s in folders `node-0..2` under a new folder in
    * `parent`, with sorted runs under `runs/`. With `overHttp`, each node runs behind a
    * [[LogNodeServer]] on localhost. The archive and epoch claims stay in memory, so each run
    * starts afresh.
    */
  def replicated(
      parent: IOPath,
      config: OltpConfig,
      overHttp: Boolean,
      replica: Boolean = false
  ): OltpTarget =
    FileSystem.createDirectoryIfNotExists(parent)
    val dir     = FileSystem.createTempDirectory("replicated", Some(parent))
    val nodes   = (0 until 3).map(i => LogNode(i, dir / s"node-${i}"))
    val servers =
      if overHttp then
        nodes.map(n => LogNodeServer.start(n))
      else
        IndexedSeq.empty
    val remotes = servers
      .zipWithIndex
      .map((sv, i) => RemoteLogNode(i, s"http://127.0.0.1:${sv.localPort}"))
    val clients: IndexedSeq[LogNodeClient] =
      if overHttp then
        remotes
      else
        nodes
    val log = ReplicatedCommitLog.open(
      clients,
      LogArchive(MemoryObjectStore(), ObjectUri("bench", "oltp")),
      "bench"
    )
    val lsm  = LsmStore.open(dir / "runs")
    val name =
      if overHttp then
        "oltp-replicated"
      else
        "oltp-replicated-local"
    val checkpoints = checkpointsFor(replica)
    new OltpTarget(name, OltpStore(config, log, lsm, checkpoints = checkpoints), checkpoints):
      override def close(): Unit =
        super.close()
        remotes.foreach(_.close())
        servers.foreach(_.stop())
        nodes.foreach(_.close())

  end replicated

end OltpTarget

/**
  * Postgres holding the same keys and values in one table `kv(k bytea primary key, v bytea)`, at
  * REPEATABLE READ (snapshot isolation, for SI) or SERIALIZABLE (for SSI), with one connection per
  * client thread, and another one in autocommit for transactions of one operation
  */
class PostgresTarget(
    url: String,
    user: String,
    password: String,
    isolation: Isolation = Isolation.SI
) extends KvTarget:
  override def name: String = "postgres"

  private val all    = mutable.ArrayBuffer.empty[Connection]
  private val local  = ThreadLocal.withInitial(() => connect(autoCommit = false))
  private val single = ThreadLocal.withInitial(() => connect(autoCommit = true))

  private def connect(autoCommit: Boolean): Connection =
    val p = java.util.Properties()
    p.setProperty("user", user)
    p.setProperty("password", password)
    // Sends a batch of inserts as statements of many rows
    p.setProperty("reWriteBatchedInserts", "true")
    val c = DriverManager.getConnection(url, p)
    c.setTransactionIsolation(PostgresTarget.jdbcLevel(isolation))
    c.setAutoCommit(autoCommit)
    all.synchronized(all += c)
    c

  // One statement in autocommit, so one round trip; retried when it fails to serialize
  private def statement[A](sql: String)(body: java.sql.PreparedStatement => A): A =
    var result: Option[A] = None
    while result.isEmpty do
      val ps = single.get().prepareStatement(sql)
      try
        result = Some(body(ps))
      catch
        case e: SQLException if PostgresTarget.isConflict(e) =>
          countRetry()
      finally
        ps.close()
    result.get

  private def rows(ps: java.sql.PreparedStatement): IndexedSeq[(Bytes, Bytes)] =
    val rs  = ps.executeQuery()
    val out = IndexedSeq.newBuilder[(Bytes, Bytes)]
    while rs.next() do
      out += Bytes(rs.getBytes(1)) -> Bytes(rs.getBytes(2))
    out.result()

  override def getOne(key: Bytes): Option[Bytes] =
    statement("select k, v from kv where k = ?") { ps =>
      ps.setBytes(1, key.toArray)
      rows(ps).headOption.map(_._2)
    }

  override def updateOne(key: Bytes, value: Bytes): Unit =
    val n =
      statement("update kv set v = ? where k = ?") { ps =>
        ps.setBytes(1, value.toArray)
        ps.setBytes(2, key.toArray)
        ps.executeUpdate()
      }
    if n != 1 then
      throw IllegalStateException(s"No row ${key}")

  override def scanOne(from: Bytes, limit: Int): IndexedSeq[(Bytes, Bytes)] =
    statement(PostgresTarget.scanSql) { ps =>
      ps.setBytes(1, from.toArray)
      ps.setInt(2, limit)
      rows(ps)
    }

  override def insertAll(rows: Seq[(Bytes, Bytes)]): Unit =
    val c  = local.get()
    val ps = c.prepareStatement("insert into kv (k, v) values (?, ?)")
    rows.foreach { (k, v) =>
      ps.setBytes(1, k.toArray)
      ps.setBytes(2, v.toArray)
      ps.addBatch()
    }
    ps.executeBatch()
    ps.close()
    c.commit()

  override def finishLoad(): Unit =
    val s = single.get().createStatement()
    s.execute("vacuum analyze kv")
    s.execute("checkpoint")
    s.close()

  override def stats: Map[String, String] =
    val rs = single
      .get()
      .createStatement()
      .executeQuery("select pg_table_size('kv') / 1048576, pg_indexes_size('kv') / 1048576")
    rs.next()
    Map("table" -> s"${rs.getLong(1)} MB", "index" -> s"${rs.getLong(2)} MB")

  def reset(): Unit =
    val c = local.get()
    val s = c.createStatement()
    s.execute("drop table if exists kv")
    s.execute("create table kv (k bytea primary key, v bytea not null)")
    c.commit()

  override protected def attempt[A](body: KvTxn => A): Option[A] =
    val c = local.get()
    try
      val a = body(
        new KvTxn:
          override def get(key: Bytes): Option[Bytes] =
            val ps = c.prepareStatement("select v from kv where k = ?")
            ps.setBytes(1, key.toArray)
            val rs = ps.executeQuery()
            val v  =
              if rs.next() then
                Some(Bytes(rs.getBytes(1)))
              else
                None
            ps.close()
            v

          override def put(key: Bytes, value: Bytes): Unit =
            val ps = c.prepareStatement(
              "insert into kv (k, v) values (?, ?) on conflict (k) do update set v = excluded.v"
            )
            ps.setBytes(1, key.toArray)
            ps.setBytes(2, value.toArray)
            ps.executeUpdate()
            ps.close()

          override def delete(key: Bytes): Unit =
            val ps = c.prepareStatement("delete from kv where k = ?")
            ps.setBytes(1, key.toArray)
            ps.executeUpdate()
            ps.close()

          override def scanPrefix(prefix: Bytes, limit: Int): IndexedSeq[(Bytes, Bytes)] =
            val end = Bytes.prefixEnd(prefix)
            val ps  = c.prepareStatement(
              s"select k, v from kv where k >= ?${end.map(_ => " and k < ?").getOrElse("")} " +
                "order by k limit ?"
            )
            ps.setBytes(1, prefix.toArray)
            var i = 2
            end.foreach { e =>
              ps.setBytes(i, e.toArray)
              i += 1
            }
            ps.setInt(i, limit)
            val out = rows(ps)
            ps.close()
            out

          override def scan(from: Bytes, limit: Int): IndexedSeq[(Bytes, Bytes)] =
            val ps = c.prepareStatement(PostgresTarget.scanSql)
            ps.setBytes(1, from.toArray)
            ps.setInt(2, limit)
            val out = rows(ps)
            ps.close()
            out
      )
      c.commit()
      Some(a)
    catch
      case e: SQLException if PostgresTarget.isConflict(e) =>
        c.rollback()
        None
      case e: Throwable =>
        c.rollback()
        throw e
    end try

  end attempt

  override def close(): Unit = all.synchronized(all.foreach(_.close()))

end PostgresTarget

object PostgresTarget:
  private val scanSql = "select k, v from kv where k >= ? order by k limit ?"

  private def isConflict(e: SQLException): Boolean =
    e.getSQLState == "40001" || e.getSQLState == "40P01"

  /** The Postgres level of an OLTP isolation: REPEATABLE READ is SI, SERIALIZABLE is SSI */
  def jdbcLevel(isolation: Isolation): Int =
    isolation match
      case Isolation.SI =>
        Connection.TRANSACTION_REPEATABLE_READ
      case Isolation.SSI =>
        Connection.TRANSACTION_SERIALIZABLE
