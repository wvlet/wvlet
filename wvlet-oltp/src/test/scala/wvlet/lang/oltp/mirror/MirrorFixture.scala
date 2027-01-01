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
package wvlet.lang.oltp.mirror

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.CatalogCodec
import wvlet.lang.engine.catalog.lstore.CatalogOp
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.TableIndex
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.OltpStore
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/**
  * Two mirrored tables of `(k, v)` rows: even keys under prefix `a/` as table `even`, odd keys
  * under `b/` as table `odd`; keys under `other/` aren't mirrored
  */
object MirrorFixture:
  val schema: Schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))

  private def table(name: String, prefix: String): MirrorTable = MirrorTable(
    name,
    Bytes(prefix),
    schema,
    "k",
    pk => Bytes.readLong(pk, 0),
    (pk, v) => IndexedSeq(Bytes.readLong(pk, 0), Bytes.readLong(v, 0))
  )

  val even: MirrorTable = table("even", "a/")
  val odd: MirrorTable  = table("odd", "b/")

  // Compactions run in line, so a test sees each one right after its cut
  val config: MirrorConfig = MirrorConfig("src", Seq(even, odd)).withBackgroundCompaction(false)

  /** The OLTP key of key k */
  def keyOf(k: Long): Bytes =
    (
      if k % 2 == 0 then
        even
      else
        odd
    ).prefix ++ Bytes.ofLong(k)

  /** A key no mirrored table holds */
  def otherKey(k: Long): Bytes = Bytes("other/") ++ Bytes.ofLong(k)

  /** Commits one transaction of `writes` (`None` deletes) and returns its version */
  def commit(store: OltpStore, writes: Seq[(Long, Option[Long])]): Long =
    val tx = store.begin()
    if writes.isEmpty then
      tx.put(otherKey(0), Bytes.ofLong(0))
    writes.foreach {
      case (k, Some(v)) =>
        tx.put(keyOf(k), Bytes.ofLong(v))
      case (k, None) =>
        tx.delete(keyOf(k))
    }
    tx.commit()

  def newWarehouse(prefix: String): LogWarehouse =
    val base = IOPath.of("target", "oltp-mirror-test")
    FileSystem.createDirectoryIfNotExists(base)
    val root = FileSystem.createTempDirectory(prefix, Some(base)).toString
    new LogWarehouse(root, LogWarehouse.openOrCreate(root))

  /** Runs `body` on a new store and a warehouse without tables */
  def withStore(name: String)(body: (OltpStore, LogWarehouse) => Unit): Unit =
    val store = OltpStore.inMemory()
    try body(store, newWarehouse(name))
    finally store.close()

  /** Runs `body` on a new subscriber, waits for its compactions and index builds, and closes it */
  def subscribed[A](store: OltpStore, w: LogWarehouse, c: MirrorConfig)(
      body: MirrorSubscriber => A
  ): A =
    val sub = MirrorSubscriber(store, w, c)
    try
      val r = body(sub)
      sub.awaitCompaction()
      r
    finally
      sub.close()

  /** The rows of batches of two integer columns */
  def longs(batches: Iterator[Batch]): Seq[(Long, Long)] =
    batches
      .flatMap(b =>
        (0 until b.size).map(i =>
          b.column(0).get(i).asInstanceOf[Long] -> b.column(1).get(i).asInstanceOf[Long]
        )
      )
      .toList

  /** The rows of both tables, sorted */
  def rows(w: LogWarehouse): Seq[(Long, Long)] =
    w.refresh()
    Seq(even, odd)
      .filter(t => w.catalog.latest.tableNamed(t.name).isDefined)
      .flatMap(t => longs(w.table(t.name).scan(ScanSpec())))
      .sorted

  /** The rows the store holds at `version`, sorted */
  def storeRows(store: OltpStore, version: Long): Seq[(Long, Long)] =
    val tx = store.beginAt(version)
    try
      Seq(even, odd)
        .flatMap(t =>
          tx.scanPrefix(t.prefix)
            .map((k, v) => Bytes.readLong(k, t.prefix.length) -> Bytes.readLong(v, 0))
        )
        .sorted
    finally tx.rollback()

  /** The properties of table `docs` */
  def propertiesOf(w: LogWarehouse): Map[String, String] =
    w.catalog.latest.tableNamed("docs").get._2.properties

  /** The live files of `docs` without a segment of its index of `kind` */
  def lacking(w: LogWarehouse, kind: TableIndex): Seq[String] =
    val v        = w.catalog.latest
    val (id, r)  = v.tableNamed("docs").get
    val settings = kind.declared(r.properties)
    require(settings.nonEmpty, s"No index of ${kind}")
    v.files(id)
      .map(_._2.file.path)
      .flatMap(p => settings.map(IndexFiles.pathOf(p, _).get))
      .filter(w.catalog.database.info(_).isEmpty)

  /** How many operations of the commits after `from` write the property of the index of `kind` */
  def declarationsSince(w: LogWarehouse, from: Long, kind: TableIndex): Int = w
    .catalog
    .batches(from + 1, w.catalog.head)
    .flatMap(_._2.transactions)
    .flatMap(_.operations.map(CatalogCodec.decode))
    .count {
      case CatalogOp.SetProperties(_, props) =>
        props.contains(kind.property)
      case _ =>
        false
    }

  /** The rows that an operator returns */
  def rowsOf(op: Operator): Seq[Seq[Any]] = op
    .drain()
    .flatMap(b => (0 until b.size).map(r => b.columns.map(_.get(r)).toSeq))

end MirrorFixture
