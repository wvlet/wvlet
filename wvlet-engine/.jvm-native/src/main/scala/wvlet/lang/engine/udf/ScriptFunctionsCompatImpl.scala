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
package wvlet.lang.engine.udf

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.*
import wvlet.lang.model.expr.UdfScript
import wvlet.uni.log.LogSupport

import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import scala.collection.mutable

/** JVM and Scala Native run script functions as child processes */
trait ScriptFunctionsCompatImpl extends ScriptFunctionsCompat:
  def newScriptFunctions(): ScriptFunctions = ScriptProcessPool()

  def checkSaveTarget(path: String): Unit = ScriptProcess.checkSaveTarget(path, UdfPolicy.current)

/**
  * The processes of a session's script functions. A caller takes an idle process of the script in
  * its scope (the statement its query runs in, [[QueryToken.scoped]]), or starts one, for one
  * batch, and gives it back after. At most `maxProcesses` of the policy run at once in the session:
  * a caller over the limit stops an idle process of another script or scope, or waits for one
  */
private[udf] class ScriptProcessPool extends ScriptFunctions with LogSupport:
  private val lock    = ReentrantLock()
  private val changed = lock.newCondition()
  private val idle    = mutable.LinkedHashMap.empty[Key, List[ScriptProcess]]
  private val busy    = mutable.Map.empty[ScriptProcess, Key]
  private var live    = 0

  // Processes of one script in one scope (null: queries run outside any scope)
  private case class Key(scope: QueryToken, path: String)

  override def function(
      name: String,
      script: UdfScript,
      returnType: String,
      columns: Seq[UserFunctionParam]
  ): UserFunction =
    val params = script.params.map(p => (p.name.name, p.dataType.typeName.name))
    val ps     = params.map((n, t) => UserFunctionParam(n, t))
    if columns.isEmpty then
      val t = UserFunctionParam(name, returnType).ptype
      UserFunction.scalar(name, params, returnType) { (args, rows) =>
        val out = call(name, script.path, ps, args, rows)
        val b   = VecBuilder(t, rows)
        out.foreach { line =>
          ScriptRows.scalarValue(name, line, t) match
            case null =>
              b.addNull()
            case v =>
              b.add(v)
        }
        b.result()
      }
    else
      val types = columns.map(_.ptype).toIndexedSeq
      UserFunction.table(name, params, columns.map(c => (c.name, c.typeName))) { (args, rows) =>
        val out       = call(name, script.path, ps, args, rows)
        val inputRows = Array.newBuilder[Int]
        val cols      = types.map(t => VecBuilder(t, rows))
        var i         = 0
        while i < out.size do
          ScriptRows
            .tableRows(name, out(i), columns)
            .foreach { row =>
              inputRows += i
              var j = 0
              while j < types.size do
                row(j) match
                  case null =>
                    cols(j).addNull()
                  case v =>
                    cols(j).add(v)
                j += 1
            }
          i += 1
        UserTableFunction.Rows(inputRows.result(), cols.map(_.result()))
      }
    end if

  end function

  private def call(
      name: String,
      path: String,
      params: Seq[UserFunctionParam],
      args: IndexedSeq[Vec],
      rows: Int
  ): IndexedSeq[String] =
    val input    = (0 until rows).map(i => ScriptRows.inputLine(params, args, i))
    val (p, key) = acquire(name, path)
    var ok       = false
    try
      val out = p.call(input)
      ok = true
      out
    finally
      release(p, key, ok)

  private def acquire(name: String, path: String): (ScriptProcess, Key) =
    val policy = UdfPolicy.current
    UdfPolicy.checkScriptsAllowed(name)
    val launch = ScriptProcess.resolve(name, path, policy)
    val token  = QueryToken.current
    val scope  = Option(token).map(_.scope).orNull
    val key    = Key(scope, launch.key)
    var found  = Option.empty[ScriptProcess]
    var start  = false
    while found.isEmpty && !start do
      lock.lock()
      try
        idle.getOrElse(key, Nil) match
          case p :: rest =>
            idle(key) = rest
            busy(p) = key
            found = Some(p)
          case Nil if live < policy.maxProcesses =>
            live += 1
            start = true
          case Nil =>
            // Stop an idle process of another script to make room, or wait for one to come back
            idle.find(_._2.nonEmpty) match
              case Some((k, p :: rest)) =>
                idle(k) = rest
                live -= 1
                p.kill()
              case _ =>
                changed.await(100, TimeUnit.MILLISECONDS)
      finally lock.unlock()
      if found.isEmpty && !start then
        QueryToken.check()
    end while
    val p = found.getOrElse {
      try
        val label = Option(token).flatMap(_.scopeLabel)
        val p     = ScriptProcess.start(launch, policy, label)
        lock.lock()
        try busy(p) = key
        finally lock.unlock()
        p
      catch
        case e: Throwable =>
          lock.lock()
          try
            live -= 1
            changed.signalAll()
          finally
            lock.unlock()
          throw e
    }
    (p, key)

  end acquire

  // A process that failed or was interrupted mid-batch may be out of step with its input: stop it
  private def release(p: ScriptProcess, key: Key, ok: Boolean): Unit =
    lock.lock()
    try
      if busy.remove(p).isDefined then
        if ok && p.isAlive then
          idle(key) = p :: idle.getOrElse(key, Nil)
        else
          live -= 1
          p.kill()
      changed.signalAll()
    finally
      lock.unlock()

  override def close(): Unit = stop(_ => true)

  override def close(scope: QueryToken): Unit = stop(_.scope eq scope)

  private def stop(matches: Key => Boolean): Unit =
    lock.lock()
    val stopped =
      try
        val idles = idle.filter((k, _) => matches(k)).toList
        idles.foreach((k, _) => idle.remove(k))
        val busies = busy.filter((_, k) => matches(k)).keys.toList
        busy --= busies
        val ps = idles.flatMap(_._2) ++ busies
        live -= ps.size
        changed.signalAll()
        ps
      finally
        lock.unlock()
    stopped.foreach(_.kill())

end ScriptProcessPool
