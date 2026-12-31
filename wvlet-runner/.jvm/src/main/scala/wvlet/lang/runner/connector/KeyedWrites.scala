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
package wvlet.lang.runner.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.connector.KeyedTable
import wvlet.lang.connector.KeyedTransaction

/**
  * The writes of `append`, `update`, and `delete` statements to a table of a keyed-table store,
  * given the rows the engine computed for them. Each runs in the caller's transaction, which reads
  * its own writes, so a key written twice in one statement is seen the second time
  */
object KeyedWrites:

  /**
    * `append to t` (no `keys`) inserts the rows and fails on a key that exists; `append to t on k`
    * replaces the row with the same key. `names` are the source columns, `columns` the target
    * columns given in the statement. Plain appends match columns by position unless `columns` are
    * given; keyed ones by name, keeping the stored values of columns the source lacks. Returns the
    * number of rows written
    */
  def append(
      txn: KeyedTransaction,
      table: KeyedTable,
      names: Seq[String],
      rows: IterableOnce[IndexedSeq[Any]],
      columns: Seq[String],
      keys: Seq[String]
  ): Long =
    val target = table.columns.map(_._1)
    if keys.nonEmpty && !sameColumns(keys, table.key) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"append to ${table.name} on ${keys.mkString(", ")} must name its primary key: " +
            table.key.mkString(", ")
        )
    val sourceNames =
      if columns.nonEmpty then
        columns
      else
        names
    if sourceNames.size != names.size then
      throw StatusCode
        .SYNTAX_ERROR
        .newException(
          s"${columns.size} target columns are given but the appended rows have ${names.size}"
        )
    val sourceOf: IndexedSeq[Int] =
      if keys.isEmpty && columns.isEmpty then
        if names.size != target.size then
          throw StatusCode
            .SYNTAX_ERROR
            .newException(
              s"Table ${table.name} has ${target.size} columns but the appended rows have ${names
                  .size}"
            )
        target.indices
      else
        sourceNames
          .find(c => indexOf(target, c) < 0)
          .foreach(c =>
            throw StatusCode
              .COLUMN_NOT_FOUND
              .newException(s"Column ${c} not found in table ${table.name}")
          )
        target.map(indexOf(sourceNames, _)).toIndexedSeq
    val keyIdx = table.key.map(indexOf(target, _))
    keyIdx
      .find(sourceOf(_) < 0)
      .foreach(i =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"The appended rows have no value for key column ${target(i)}")
      )
    val partial = sourceOf.contains(-1)
    // The keys of this statement. The transaction knows them itself if it has no others, and keeps
    // those of a large load in files
    val seen  = Option.when(txn.hasWrites)(scala.collection.mutable.Set.empty[Seq[Any]])
    var count = 0L
    rows
      .iterator
      .foreach { r =>
        val row =
          Array.tabulate[Any](target.size) { i =>
            if sourceOf(i) < 0 then
              null
            else
              r(sourceOf(i))
          }
        val key = keyIdx.map(row(_))
        if keys.isEmpty then
          if txn.get(table.name, key).isDefined then
            throw duplicateKey(table, key)
        else if seen.fold(txn.hasWritten(table.name, key))(s =>
            !s.add(txn.storedKey(table.name, key))
          )
        then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Several incoming rows match one row of ${table.name} on key (${key.mkString(", ")})"
            )
        else if partial then
          txn
            .get(table.name, key)
            .foreach(old => sourceOf.indices.filter(sourceOf(_) < 0).foreach(i => row(i) = old(i)))
        txn.put(table.name, row)
        count += 1
      }
    count

  end append

  /**
    * `update`: each row holds the table's columns (named `names`, a superset of the table's) and
    * then the new values of `assigned`, in order. A row whose key changes moves to the new key,
    * which must be free. Returns the number of rows updated
    */
  def update(
      txn: KeyedTransaction,
      table: KeyedTable,
      names: Seq[String],
      rows: Seq[IndexedSeq[Any]],
      assigned: Seq[String]
  ): Int =
    val target = table.columns.map(_._1)
    val oldOf  = columnsOf(table, names)
    val setIdx = assigned.map { c =>
      val i = indexOf(target, c)
      if i < 0 then
        throw StatusCode
          .COLUMN_NOT_FOUND
          .newException(s"Column ${c} not found in table ${table.name}")
      i
    }
    val keyIdx = table.key.map(indexOf(target, _))
    val first  = names.size - assigned.size
    // (old key, new row) of each row
    val changes = rows.map { r =>
      val row = Array.tabulate[Any](target.size)(i => r(oldOf(i)))
      val old = keyIdx.map(row(_))
      setIdx.zipWithIndex.foreach((i, j) => row(i) = r(first + j))
      (old, row)
    }
    // Rows moving to a new key leave their old keys first, so rows can shift keys among
    // themselves (k = k + 1) in any order
    val (moved, kept) = changes.partition((old, row) => keyIdx.map(row(_)) != old)
    moved.foreach((old, _) => txn.delete(table.name, old))
    moved.foreach { (_, row) =>
      val key = keyIdx.map(row(_))
      // Sees the rows put before it, whose keys may be equal only as stored, such as 1.2 and 1.4
      if txn.get(table.name, key).isDefined then
        throw duplicateKey(table, key)
      txn.put(table.name, row)
    }
    kept.foreach((_, row) => txn.put(table.name, row))
    rows.size

  end update

  /**
    * `append to t on k when ...`: applies the rows of the merge query ([[MergePlan]]), named
    * `names`, in order: a delete removes the table row of its old key, an update replaces it
    * (moving it when its key changes), and an insert adds a row, failing on a key that exists. Two
    * rows for one table row fail the merge. Returns the number of rows written
    */
  def merge(
      txn: KeyedTransaction,
      table: KeyedTable,
      names: Seq[String],
      rows: Seq[IndexedSeq[Any]],
      keys: Seq[String],
      clauses: Seq[wvlet.lang.model.plan.MergeClause],
      sourceColumns: Seq[String]
  ): Int =
    import wvlet.lang.compiler.transform.MergePlan
    import wvlet.lang.model.plan.MergeAction
    if !sameColumns(keys, table.key) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"append to ${table.name} on ${keys.mkString(", ")} must name its primary key: " +
            table.key.mkString(", ")
        )
    val target    = table.columns.map(_._1)
    val clauseIdx = indexOf(names, MergePlan.ClauseColumn)
    val idIdx     = table.key.indices.map(i => indexOf(names, MergePlan.identityColumn(i)))
    val valueIdx  = target.indices.map(j => indexOf(names, MergePlan.valueColumn(j)))
    val keyIdx    = table.key.map(indexOf(target, _))
    val seen      = scala.collection.mutable.Set.empty[Seq[Any]]
    val changes   = rows.map { r =>
      val clause = clauses(r(clauseIdx).asInstanceOf[Number].intValue)
      val old    = idIdx.map(r(_))
      val row    =
        Array.tabulate[Any](target.size)(j =>
          if valueIdx(j) < 0 then
            null
          else
            r(valueIdx(j))
        )
      if !old.forall(_ == null) && !seen.add(old) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Several incoming rows match one row of ${table.name} on (${keys.mkString(", ")})"
          )
      (clause.action, old, row)
    }
    // Deletes and rows leaving their keys go first, so rows can take the keys others leave
    changes.foreach { (action, old, row) =>
      action match
        case MergeAction.Delete =>
          txn.delete(table.name, old)
        case _: MergeAction.Update if keyIdx.map(row(_)) != old =>
          txn.delete(table.name, old)
        case _ =>
    }
    changes.foreach { (action, old, row) =>
      action match
        case MergeAction.Delete                                 =>
        case _: MergeAction.Update if keyIdx.map(row(_)) == old =>
          txn.put(table.name, row)
        case _ =>
          val key = keyIdx.map(row(_))
          if txn.get(table.name, key).isDefined then
            throw duplicateKey(table, key)
          txn.put(table.name, row)
    }
    rows.size

  end merge

  /** `delete`: deletes the rows, whose columns are `names`, by key. Returns their number */
  def delete(
      txn: KeyedTransaction,
      table: KeyedTable,
      names: Seq[String],
      rows: IterableOnce[IndexedSeq[Any]]
  ): Long =
    val oldOf = columnsOf(table, names)
    val keyOf = table.key.map(k => oldOf(indexOf(table.columns.map(_._1), k)))
    var count = 0L
    rows
      .iterator
      .foreach { r =>
        txn.delete(table.name, keyOf.map(r(_)))
        count += 1
      }
    count

  // The index in `names` of each column of the table
  private def columnsOf(table: KeyedTable, names: Seq[String]): IndexedSeq[Int] =
    table
      .columns
      .map { (c, _) =>
        val i = indexOf(names, c)
        if i < 0 then
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(s"The rows of ${table.name} have no column ${c}")
        i
      }
      .toIndexedSeq

  private def indexOf(names: Seq[String], c: String): Int = names.indexWhere(_.equalsIgnoreCase(c))

  private def sameColumns(a: Seq[String], b: Seq[String]): Boolean =
    a.size == b.size && a.forall(indexOf(b, _) >= 0)

  private def duplicateKey(table: KeyedTable, key: Seq[Any]) = StatusCode
    .INVALID_ARGUMENT
    .newException(
      s"Duplicate key (${key.mkString(", ")}) in ${table.name} violates its primary key on (${table
          .key
          .mkString(", ")}); use `append to ${table.name} on ${table.key.mkString(", ")}` to " +
        "replace rows"
    )

end KeyedWrites
