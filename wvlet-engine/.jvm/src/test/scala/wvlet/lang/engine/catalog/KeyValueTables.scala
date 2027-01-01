package wvlet.lang.engine.catalog

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.Name
import wvlet.lang.engine.distributed.PublishResult
import wvlet.lang.engine.distributed.TableTarget
import wvlet.lang.engine.vector.*
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.plan.*

/** Tables of a BIGINT key `k` and a BIGINT value `v`, and the parts of a command that writes one */
trait KeyValueTables:
  protected val schema: Schema = Schema(
    IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64))
  )

  protected def batches(rows: (Long, Long)*): Seq[Batch] = Seq(
    Batch(
      Array(
        Vec.fromValues(PType.Int64, rows.map(_._1)),
        Vec.fromValues(PType.Int64, rows.map(_._2))
      ),
      rows.size
    )
  )

  /** A read of table `name` in the plan of a command */
  protected def scan(name: String): Relation =
    val types = schema.fields.map(f => NamedType(Name.termName(f.name), f.ptype.toDataType)).toList
    TableScan(TableName(name), SchemaType(None, Name.typeName(name), types), types, NoSpan)

  /** Writes the rows as workers do, and commits them. Throws the error of a refused commit */
  protected def publish(target: TableTarget, id: String, rows: Seq[Batch]): Unit =
    target.prepare()
    try
      val files = target.sink(schema, IndexedSeq(0, 1)).write(s"${id}-0-0-", schema, rows.iterator)
      target.publish(target.version(), files) match
        case PublishResult.Committed  =>
        case PublishResult.Refused(e) =>
          throw e
        case r =>
          throw IllegalStateException(s"Unexpected ${r}")
    finally
      target.close()

end KeyValueTables
