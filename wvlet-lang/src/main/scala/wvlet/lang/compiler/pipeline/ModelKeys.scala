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
package wvlet.lang.compiler.pipeline

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.ModelSymbolInfo
import wvlet.lang.compiler.analyzer.TableBindings
import wvlet.lang.compiler.typer.TypeInference
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.AliasedType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.ProjectedType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.ColumnDef
import wvlet.lang.model.plan.Import
import wvlet.lang.model.plan.ModelDef

/**
  * The columns `model m extends a, b` declares, and the model's key: the `primary key` columns of
  * the declarations it extends
  */
object ModelKeys:

  /**
    * The declared columns of the model's `extends` parents, in order, each name once. An unknown
    * parent is an error
    */
  def declaredColumns(m: ModelDef)(using ctx: Context): List[ColumnDef] =
    val seen = scala.collection.mutable.Set.empty[String]
    m.parents
      .flatMap { p =>
        TableBindings
          .declaredColumnsOf(p.leafName)
          .getOrElse {
            throw StatusCode
              .TYPE_ERROR
              .newException(
                s"model ${m.name.name} extends ${p
                    .fullName}, which is not a table or type declaration",
                ctx.sourceLocationAt(p.span)
              )
          }
      }
      .filter(c => seen.add(c.columnName.leafName.toLowerCase))

  /**
    * The model's key: the names of its declared `primary key` columns, in declaration order. The
    * parents resolve as the typer resolved them, from the model's own unit and its imports
    */
  def keyOf(m: ModelDef)(using ctx: Context): List[String] =
    if m.parents.isEmpty then
      Nil
    else
      declaredColumns(m)(using definingContext(m)).filter(_.primaryKey).map(_.columnName.leafName)

  private def definingContext(m: ModelDef)(using ctx: Context): Context =
    m.symbol.symbolInfo match
      case i: ModelSymbolInfo if !i.compilationUnit.isEmpty =>
        val imports = List.newBuilder[Import]
        i.compilationUnit
          .unresolvedPlan
          .traverse { case imp: Import =>
            imports += imp
          }
        imports.result().foldLeft(ctx.withCompilationUnit(i.compilationUnit))(_.withImport(_))
      case _ =>
        ctx

  /**
    * Checks that the model's rows have every declared column, with a type that converts to the
    * declared one
    */
  def check(m: ModelDef, rows: RelationType)(using ctx: Context): Unit = columnsOf(rows).foreach {
    columns =>
      declaredColumns(m).foreach { c =>
        val name = c.columnName.leafName
        columns.find(_.name.name.equalsIgnoreCase(name)) match
          case None =>
            throw StatusCode
              .COLUMN_NOT_FOUND
              .newException(
                s"model ${m.name.name} has no column ${name}, which ${m
                    .parents
                    .map(_.fullName)
                    .mkString(", ")} declares",
                ctx.sourceLocationAt(m.span)
              )
          case Some(f) if !compatible(f.dataType, c.columnType) =>
            throw StatusCode
              .TYPE_ERROR
              .newException(
                s"model ${m.name.name}: column ${name} is ${f
                    .dataType
                    .typeName}, but it is declared as ${c.columnType.typeName}",
                ctx.sourceLocationAt(m.span)
              )
          case _ =>
      }
  }

  /** The columns of the rows, with `select *` expanded. None if some are unknown */
  private[pipeline] def columnsOf(rows: RelationType): Option[List[NamedType]] =
    rows match
      case _ if rows.hasUnknownColumns =>
        None
      case p: ProjectedType if p.fields.exists(_.name.name == "*") =>
        // The projection's own columns come first, as they replace the input's
        columnsOf(p.baseType).map(p.fields.filterNot(_.name.name == "*") ++ _)
      case a: AliasedType =>
        columnsOf(a.baseType)
      case _ =>
        Some(rows.fields)

  private def compatible(actual: DataType, declared: DataType): Boolean =
    declared == DataType.AnyType || !actual.isResolved || !declared.isResolved ||
      actual.typeName == declared.typeName || isStruct(actual) && isStruct(declared) ||
      TypeInference.canCoerce(actual, declared) || TypeInference.canCoerce(declared, actual)

  private def isStruct(t: DataType): Boolean = Set("record", "struct", "row").contains(
    t.typeName.name
  )

end ModelKeys
