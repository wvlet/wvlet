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
package wvlet.lang.compiler

import wvlet.lang.model.expr.NameExpr

/**
  * Name represents a single leaf string value of term names (e.g., function name, variable, package
  * name) or type names (int, string, or user-defined types).
  *
  * Name is used for lookup entries in the symbol table (Scope) and Name needs to be created with
  * [[Name.termName]] or [[Name.typeName]] to ensure uniqueness of the name.
  *
  * The meaning of Name can be different depending on the current Scope. To resolve the meaning of
  * Name, its corresponding Symbol needs to be looked up in the current Scope, and resolve its
  * SymbolInfo.
  *
  *   - [[Name]] (string)
  *   - Search the current [[Scope]] (= SymbolTable) for the corresponding [[Symbol]]
  *   - From the [[Symbol]], check its [[SymbolInfo]] ([[DataType]], TypeDef, etc.), which will be
  *     refined as compiler phases proceed.
  */
sealed abstract class Name(val name: String) derives CanEqual:
  override def toString: String = name
  def isTermName: Boolean
  def isTypeName: Boolean
  def isEmpty: Boolean = this eq Name.NoName

  override def hashCode: Int              = System.identityHashCode(this)
  override def equals(that: Any): Boolean = this eq that.asInstanceOf[AnyRef]
end Name

case class TermName private[compiler] (override val name: String) extends Name(name):
  private lazy val _typeName =
    val t = TypeName(name)
    t.termName = this
    t

  def toTypeName: TypeName = _typeName

  def toSQLAttributeName: String =
    if !NameExpr.requiresQuotation(name) then
      name
    else if name.startsWith("\"") && name.endsWith("\"") then
      name
    else
      s""""${name}""""

  def toWvletAttributeName: String =
    if !NameExpr.requiresQuotation(name) && !NameExpr.isWvletReserved(name) then
      name
    else if name.startsWith("\"") && name.endsWith("\"") then
      s"`${name.substring(1, name.length - 1)}`"
    else
      s"`${name}`"

  override def isTermName: Boolean = true
  override def isTypeName: Boolean = false

case class TypeName private[compiler] (override val name: String) extends Name(name):
  // Keeps the interned term name reachable while this type name is, so Name.typeName(name)
  // returns this same instance
  private[compiler] var termName: TermName = null

  override def isTermName: Boolean = false
  override def isTypeName: Boolean = true
  def toTermName: TermName         =
    if termName != null then
      termName
    else
      Name.termName(name)

object TypeName:
  def of(s: String): TypeName = Name.typeName(s)

object TermName:
  def of(s: String): TermName = Name.termName(s)

object Name:
  // One TermName per string while anything references it. Values are weak, except on Scala.js, so
  // generated names (e.g., a relation type's _t<n>) can be collected and long-running processes
  // don't keep every one
  private val nameTable   = collection.mutable.HashMap.empty[String, AnyRef]
  private var sweepAtSize = 1024

  val NoName     = termName("<NoName>")
  val NoTypeName = typeName("<NoType>")

  def termName(s: String): TermName = nameTable.synchronized {
    val r     = nameTable.getOrElse(s, null)
    val found =
      if r == null then
        null
      else
        NameRefCompat.get(r)
    if found != null then
      found
    else
      val t = TermName(s)
      nameTable.update(s, NameRefCompat.hold(t))
      if nameTable.size >= sweepAtSize then
        nameTable.filterInPlace((_, r) => NameRefCompat.get(r) != null)
        sweepAtSize = math.max(1024, nameTable.size * 2)
      t
  }

  /** Strings with an entry in the name table, including ones whose name was collected */
  private[compiler] def tableSize: Int = nameTable.synchronized(nameTable.size)

  def typeName(s: String): TypeName =
    // derive type name from term name
    termName(s).toTypeName

end Name
