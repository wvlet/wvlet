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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.lstore.CatalogOp.*

import scala.util.Random

/** Random operations on tables, snapshots, and workspaces, for tests that compare two catalogs */
object RandomCatalogOps:

  /**
    * The operations of step `n` on the latest state of `c`, which may be rejected. `file` makes a
    * data file of a name and a least id, and `entry` a workspace file at an object path. Clones and
    * snapshots reach back up to `maxBack` versions
    */
  def next(
      c: LogCatalog,
      r: Random,
      n: Int,
      file: (String, Long) => DataFile,
      entry: (String, Int) => WorkspaceEntry,
      maxBack: Int
  ): Seq[CatalogOp] =
    val v                                     = c.latest
    val tables                                = v.tables.toIndexedSeq
    def pick[A](xs: IndexedSeq[A]): Option[A] = Option.when(xs.nonEmpty)(xs(r.nextInt(xs.size)))
    val table                                 = pick(tables)
    val workspace                             = pick(v.workspaces.map(_._1).toIndexedSeq)
    def back: Long                            = (c.head - r.nextInt(maxBack + 1)).max(1L)
    r.nextInt(16) match
      case 0 | 1 =>
        Seq(CreateTable(s"t${n}", Seq(ColumnDef("id", "long"), ColumnDef("name", "string"))))
      case 2 | 3 | 4 =>
        table
          .map((id, t) =>
            AddFiles(id, t.schemaVersion, (0 to r.nextInt(3)).map(k => file(s"f${n}-${k}", n * 10)))
          )
          .toSeq
      case 5 =>
        table
          .flatMap((id, _) =>
            pick(v.files(id).map(_._1).toIndexedSeq).map(f => RetireFiles(id, Seq(f)))
          )
          .toSeq
      case 6 =>
        table.map((id, _) => RetireAll(id)).toSeq
      case 7 =>
        table.map((id, _) => DropTable(id)).toSeq
      case 8 =>
        table.map((id, _) => RenameTable(id, s"r${n}")).toSeq
      case 9 =>
        table.map((id, _) => CloneTable(s"c${n}", id, back.max(id.seq))).toSeq
      case 10 =>
        Seq(CreateSnapshot(s"s${n}", table.map(_._1), back))
      case 12 =>
        Seq(CreateWorkspace(s"w${n}", Map.empty))
      case 13 | 14 =>
        // Paths of a few chunks, so roots reuse some chunks and cut others again
        workspace
          .map(w =>
            PutFiles(
              w,
              (0 to r.nextInt(6))
                .map(_ => f"p${r.nextInt(40)}%02d")
                .distinct
                .map(p => p -> entry(s"workspaces/w/tx${n}-${p}", n))
            )
          )
          .toSeq
      case 15 =>
        workspace
          .flatMap(w => pick(v.entries(w).map(_._1).toIndexedSeq).map(p => DeleteFiles(w, Seq(p))))
          .toSeq
      case _ =>
        table
          .map((id, t) =>
            val cols = v
              .schema(id)
              .map((cid, col) => SchemaColumn(Some(cid), col.name, col.dataType))
            SetSchema(id, t.schemaVersion, cols :+ SchemaColumn(None, s"x${n}", "long"))
          )
          .toSeq ++ table.map((id, _) => SetProperties(id, Map("k" -> n.toString))).toSeq
    end match

  end next

end RandomCatalogOps
