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
package wvlet.lang.engine.fuzz

import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import java.nio.file.Files
import java.nio.file.Path

/**
  * Tells whether a plan only reads files under `folder` and computes, so that a query changed at
  * random can run. It lists what may run: a new kind of plan is refused until it is added here
  */
class ReadOnlyPlan(folder: Path):
  private val root = folder.toAbsolutePath.normalize

  // Reads or computes, and holds its inputs as child nodes, which are checked too
  private val allowed: Set[String] = Set(
    "PackageDef",
    "Query",
    "WithQuery",
    "SelectAsAlias",
    "TestRelation",
    "BracedRelation",
    "AliasedRelation",
    "NamedRelation",
    "Values",
    "TableRef",
    "TableFunctionCall",
    "TableScan",
    "FileRef",
    "FileScan",
    "ModelScan",
    "EmptyRelation",
    "Distinct",
    "Sort",
    "Limit",
    "UnresolvedLimit",
    "Offset",
    "Filter",
    "Qualify",
    "Count",
    "Project",
    "Transform",
    "PartialQueryApply",
    "AddColumnsToRelation",
    "PrependColumnsToRelation",
    "ExcludeColumnsFromRelation",
    "RenameColumnsFromRelation",
    "ShiftColumns",
    "GroupBy",
    "Agg",
    "Pivot",
    "Unpivot",
    "SQLSelect",
    "Join",
    "Concat",
    "Dedup",
    "ConnectedComponents",
    "Reachable",
    "CastAs",
    "Intersect",
    "Except",
    "Union",
    "Unnest",
    "Lateral",
    "LateralView",
    "Describe",
    "Sample",
    "ModelDef",
    "ValDef",
    "PartialQueryDef",
    "TopLevelFunctionDef",
    "TypeDef",
    "FunctionDef",
    "FieldDef"
  )

  /** The first part of `plan` that may do more than read and compute */
  def problemOf(plan: LogicalPlan): Option[String] = nodesOf(plan)
    .flatMap(problemOfNode)
    .nextOption()

  // Every node, also those in tuples and other values, which childNodes leaves out
  private def nodesOf(x: Any): Iterator[Any] =
    x match
      case _: DataType =>
        Iterator.empty
      case xs: Iterable[?] =>
        xs.iterator.flatMap(nodesOf)
      case p: Product =>
        Iterator.single(p) ++ p.productIterator.flatMap(nodesOf)
      case _ =>
        Iterator.empty

  private def problemOfNode(x: Any): Option[String] =
    x match
      case f: FileRef =>
        problemOfPath(f.filePath)
      case f: FileScan =>
        problemOfPath(f.filePath).orElse(f.written.flatMap(problemOfPath))
      case m: ModelDef if m.connector.nonEmpty =>
        Some("the connector of a model")
      case m: ModelScan if m.connector.nonEmpty =>
        Some("the connector of a model")
      case t: TableScan if t.connectorName.nonEmpty =>
        Some("the table of a connector")
      case p: LogicalPlan if !allowed.contains(p.getClass.getSimpleName) =>
        Some(p.getClass.getSimpleName)
      case i: InterpolatedString if i.prefix.fullName != "s" =>
        Some(s"${i.prefix.fullName}\"...\"")
      case n: NativeExpression if n.isUserFunction =>
        Some(s"the native function ${n.name}")
      case c: UserFunctionCall =>
        Some("a user-defined function")
      case p: TablePin =>
        Some(p.wvlet)
      case _ =>
        None

  private def problemOfPath(path: String): Option[String] =
    val isInside =
      // A glob may hold a parent folder in braces
      !path.exists(":{}".contains(_)) && !path.startsWith("~") && (
        try
          // The engine reads a backslash as a slash on every platform, and looks in the working
          // folder first, whose folders may take long to list
          val p = Path.of(path.replace('\\', '/'))
          root.resolve(p).normalize.startsWith(root) && (p.isAbsolute || !Files.isDirectory(p))
        catch
          case _: java.nio.file.InvalidPathException =>
            false
      )
    Option.when(!isInside)(s"the file '${path}'")

end ReadOnlyPlan
