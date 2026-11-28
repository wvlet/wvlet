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
package wvlet.lang.ui.playground

import wvlet.uni.dom.StorageCodec

/** The panels beside the editor, in the order they stack */
enum OutputTab(val label: String) derives StorageCodec:
  case Translation  extends OutputTab("SQL")
  case LogicalPlan  extends OutputTab("Plan")
  case PhysicalPlan extends OutputTab("Engine")
  case Lineage      extends OutputTab("Lineage")
  case Debug        extends OutputTab("Debug")
  case Docs         extends OutputTab("Docs")

/**
  * The open panels.
  *
  * @param picked
  *   the panels the user opened, kept across visits
  * @param autoDebug
  *   the Debug panel opened by itself, for a notebook with `debug` blocks. It is not kept, and goes
  *   away with the notebook
  */
case class OutputPanels(picked: Set[OutputTab], autoDebug: Boolean = false):
  /** Whether the panel is open, by the user or by itself */
  def isOpen(t: OutputTab): Boolean = picked(t) || (t == OutputTab.Debug && autoDebug)

  /** Open a panel for the user. A Debug panel already open by itself stays unsaved */
  def open(t: OutputTab): OutputPanels =
    if isOpen(t) then
      this
    else
      copy(picked = picked + t)

  /** Close a panel, however it opened */
  def close(t: OutputTab): OutputPanels = OutputPanels(
    picked - t,
    autoDebug && t != OutputTab.Debug
  )

  /** Open Debug by itself for a notebook that has `debug` blocks, and take it away for others */
  def withDebugBlocks(hasDebug: Boolean): OutputPanels = copy(autoDebug =
    hasDebug && !picked(OutputTab.Debug)
  )

object OutputPanels:
  /** The panels of a first visit */
  val default: Set[OutputTab] = Set(OutputTab.Translation)

  /** Stores the names of the panels, separated by commas. Unknown names are skipped */
  given codec: StorageCodec[Set[OutputTab]] with
    private val one = summon[StorageCodec[OutputTab]]

    def encode(value: Set[OutputTab]): String = OutputTab
      .values
      .filter(value)
      .map(one.encode)
      .mkString(",")

    def decode(raw: String): Option[Set[OutputTab]] =
      val names = raw.split(',').map(_.trim).filter(_.nonEmpty).toSet
      val known = names.flatMap(one.decode)
      Option.when(names.isEmpty || known.nonEmpty)(known)

  /**
    * The panels of a visitor whose layout was saved before several panels could be open: the one
    * tab they last used
    */
  def fromSavedTab(raw: Option[String]): Set[OutputTab] = raw
    .flatMap(summon[StorageCodec[OutputTab]].decode)
    .map(Set(_))
    .getOrElse(default)

end OutputPanels
