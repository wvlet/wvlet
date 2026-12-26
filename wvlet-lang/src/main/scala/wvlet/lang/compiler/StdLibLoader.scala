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

import wvlet.lang.compiler.analyzer.RemoveUnusedQueries
import wvlet.lang.stdlib.StdLibNames

import scala.util.control.NonFatal

/**
  * Compiles a file of the standard library when a name that it defines is looked up for the first
  * time, as most queries use few of the files. The file then goes at once through the phases that
  * the current compilation has begun, so that a lookup finds the same as when every file is
  * compiled with the query, and through the later phases together with the query.
  *
  * A lookup can come from any thread that runs a compiled plan. One thread loads files at a time,
  * and the others see a file only once it is loaded.
  *
  * @param units
  *   the files of the standard library, in the order to compile them
  */
private[compiler] class StdLibLoader(units: List[CompilationUnit], rootContext: Context):
  private class Entry(val unit: CompilationUnit):
    @volatile
    var isLoaded: Boolean = false

    // Seen only by the thread that loads files: its own lookups find what is there so far
    var isLoading: Boolean = false

    /** Whether the phases after [[RemoveUnusedQueries]] compile the file */
    def isTyped: Boolean = unit.hasDefinitions

  private val entries: List[Entry] = units.map(Entry(_))

  private val entriesByName: Map[String, List[Entry]] =
    val byFile = entries.map(e => e.unit.sourceFile.relativeFilePath -> e).toMap
    val result = scala.collection.mutable.HashMap.empty[String, List[Entry]]
    StdLibNames
      .namesOfFiles
      .foreach { (file, names) =>
        byFile
          .get(file)
          .foreach { e =>
            names.split(' ').foreach(n => result(n) = e :: result.getOrElse(n, Nil))
          }
      }
    result.toMap

  // The phases that the first compilation has begun. All of them from its end on, also while the
  // compiler compiles other queries, as threads may still run the plans of earlier ones
  private var begunPhases: List[Phase] = Nil
  private var isFirstCompile: Boolean  = true

  /** Begin a compilation, in which each phase calls [[startPhase]] */
  def startCompile(contextUnit: Option[CompilationUnit]): Unit = synchronized {
    if isFirstCompile then
      begunPhases = Nil
    entries.foreach { e =>
      // Builds and `show models` list the models without looking up their names
      if StdLibNames.filesWithModels.contains(e.unit.sourceFile.relativeFilePath) ||
        contextUnit.exists(_ eq e.unit)
      then
        e.isLoaded = true
    }
  }

  /** Begin a phase, and return the files that it has to run on */
  def startPhase(phase: Phase): List[CompilationUnit] = synchronized {
    val units = loadedUnits
    if isFirstCompile then
      begunPhases = begunPhases :+ phase
    units
  }

  /** End a compilation, and return the files that it used */
  def endCompile(): List[CompilationUnit] = synchronized {
    isFirstCompile = false
    loadedUnits
  }

  /** Load every file with the next compilation, to compare with the results of loading some */
  def loadAll(): Unit = synchronized(entries.foreach(_.isLoaded = true))

  // The files loaded so far that the phases begun so far haven't left out
  private def loadedUnits: List[CompilationUnit] =
    val leavesOut = begunPhases.exists(_.isInstanceOf[RemoveUnusedQueries])
    entries.filter(e => e.isLoaded && (!leavesOut || e.isTyped)).map(_.unit)

  /** Load the files that define the name at their top level, if there are any left to load */
  def loadDefinitionsOf(name: Name): Unit = entriesByName
    .getOrElse(name.name, Nil)
    .foreach { e =>
      if !e.isLoaded then
        load(e)
    }

  private def load(e: Entry): Unit = synchronized {
    if !e.isLoaded && !e.isLoading then
      e.isLoading = true
      try
        compile(e)
        e.isLoaded = true
      finally
        e.isLoading = false
        if !e.isLoaded then
          // E.g., the stack overflowed, as the lookup came from a deeply nested expression
          rootContext.global.symbolIndex.remove(e.unit)
          e.unit.reload()
  }

  private def compile(e: Entry): Unit =
    val (before, after)                = begunPhases.span(!_.isInstanceOf[RemoveUnusedQueries])
    def run(phases: List[Phase]): Unit = phases.foreach { p =>
      if !e.unit.isFailed && !e.unit.isFinished(p) then
        try
          p.runOnUnit(e.unit, rootContext)
        catch
          case NonFatal(error) =>
            e.unit.setFailed(error)
    }
    run(before)
    if after.nonEmpty && e.isTyped then
      run(after.tail)

end StdLibLoader
