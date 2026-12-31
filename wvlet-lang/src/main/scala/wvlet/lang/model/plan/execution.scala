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
package wvlet.lang.model.plan

import wvlet.lang.api.LinePosition
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.model.expr.Attribute
import wvlet.lang.model.expr.NameExpr
import wvlet.uni.util.ULID
import wvlet.lang.model.TreeNode

/**
  * Additional nodes that for organizing tasks for executing LogicalPlan nodes
  */

sealed trait ExecutionPlan extends TreeNode with Product:
  def isEmpty: Boolean = false
  def planName: String = this.getClass.getSimpleName.stripSuffix("$")

  def pp(using ctx: Context = Context.NoContext): String =
    def iter(p: ExecutionPlan, level: Int): String =
      def indent(s: String, level: Int = level): String =
        val lines = s.split("\n")
        lines.map(l => s"${("  " * level)}${l}").mkString("\n")

      val header = p.planName
      val body   =
        p match
          case t: ExecuteTasks =>
            val tasks = t.tasks.filterNot(_ eq ExecuteNothing).map(iter(_, level)).mkString("\n")
            s"- ${header}:\n${indent(tasks, level + 1)}"
          case q: ExecuteQuery =>
            s"- ${header}:\n${indent(q.plan.pp, level + 1)}"
          case s: ExecuteSave =>
            s"- ${header} to ${s.save.targetName}:\n${indent(s.queryPlan.pp, level + 1)}"
          case t: ExecuteTest =>
            s"- ${header} ${t.test.testExpr.pp}"
          case f: ExecuteFor =>
            s"- ${header} ${f.loop.variable} in ${f.loop.iterable.pp}:\n${iter(f.body, level + 1)}"
          case t: ExecuteTransaction =>
            s"- ${header}:\n${iter(t.body, level + 1)}"
          case t: ExecuteDebug =>
            s"- ${header}:\n${indent(t.debugExecutionPlan.pp, level + 1)}"
          case other =>
            s"- ${other}"

      indent(body)

    iter(this, 0)

  end pp

  def transformUp(p: PartialFunction[ExecutionPlan, ExecutionPlan]): ExecutionPlan =
    val newPlan = mapChildren { x =>
      if p.isDefinedAt(x) then
        p(x)
      else
        x
    }
    p.applyOrElse(newPlan, identity)

  def mapChildren(f: ExecutionPlan => ExecutionPlan): ExecutionPlan =
    var changed = false

    def iter(it: Any): AnyRef =
      it match
        case p: ExecutionPlan =>
          val newP = f(p)
          if !(newP eq p) then
            changed = true
          newP
        case l: List[?] =>
          l.map(iter)
        case other =>
          other.asInstanceOf[AnyRef]

    val newArgs = productIterator.map(iter).toIndexedSeq
    if changed then
      copyInstance(newArgs)
    else
      this

  protected def copyInstance(newArgs: Seq[AnyRef]): this.type =
    // Using non-JVM reflection to support Scala.js/Scala Native
    try
      val newObj = newInstance(newArgs*)
      newObj.asInstanceOf[this.type]
    catch
      case e: IllegalArgumentException =>
        throw StatusCode
          .INTERNAL_ERROR
          .newException(
            s"Failed to create ${this.getClass.getSimpleName} node with args: ${newArgs.mkString(
                ", "
              )}",
            e
          )

end ExecutionPlan

object ExecutionPlan:
  def empty: ExecutionPlan = ExecuteNothing

  /**
    * The tasks in one flat list, however deep the relations they come from are nested: the plan is
    * walked recursively
    */
  def apply(tasks: List[ExecutionPlan]): ExecutionPlan =
    val steps = tasks.flatMap {
      case ExecuteTasks(nested) =>
        nested
      case ExecuteNothing =>
        Nil
      case task =>
        List(task)
    }
    steps match
      case Nil =>
        ExecuteNothing
      case task :: Nil =>
        task
      case _ =>
        ExecuteTasks(steps)

case object ExecuteNothing extends ExecutionPlan:
  override def isEmpty: Boolean = true

case class ExecuteTasks(tasks: List[ExecutionPlan]) extends ExecutionPlan

case class ExecuteQuery(plan: LogicalPlan)                   extends ExecutionPlan
case class ExecuteSave(save: Save, queryPlan: ExecutionPlan) extends ExecutionPlan
case class ExecuteCommand(execute: Command)                  extends ExecutionPlan

/** Run a side-effecting catalog statement (create/drop schema or table, truncate) as SQL */
case class ExecuteDDL(ddl: TopLevelStatement) extends ExecutionPlan
case class ExecuteTest(test: TestRelation)    extends ExecutionPlan

case class ExecuteDebug(debug: Debug, debugExecutionPlan: ExecutionPlan) extends ExecutionPlan
case class ExecuteValDef(v: ValDef)                                      extends ExecutionPlan

/**
  * Run the body plan once per element of the loop's iterable, binding the loop variable in a new
  * child context for each iteration
  */
case class ExecuteFor(loop: ForLoop, body: ExecutionPlan) extends ExecutionPlan

/** Run the body plan as one transaction, committed at its end (see [[TransactionBlock]]) */
case class ExecuteTransaction(block: TransactionBlock, body: ExecutionPlan) extends ExecutionPlan

/**
  * Execute a flow definition by running its stages with the stage execution model (state machine
  * with triggers and retries)
  */
case class ExecuteFlow(flow: FlowDef) extends ExecutionPlan
