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
package wvlet.lang.ui.server

import org.scalajs.dom
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar

import scala.scalajs.js.URIUtils
import scala.util.Try

/**
  * A screen of the server UI, addressed by the URL hash so a view or a selected query can be
  * bookmarked and shared. The four jobs (Pulse, Flows, Agents, Explore) come first; Queries and
  * Runs are the raw lists they drill down to
  */
enum Page:
  /** What needs a person now: attention cards, the last hour in one sentence */
  case Pulse

  /** Flows of the work folder as lanes from sources to outputs, with run-time bands */
  case Flows

  /** Query clients (sessions) and the plan signatures of their queries */
  case Agents(selected: Option[String] = None)

  /** A notebook of Wvlet cells run on the server */
  case Explore

  /** The workload console, with the query `selected` open in its inspector */
  case Console(selected: Option[String] = None)

  /** Recorded flow runs */
  case Runs

  /**
    * What waits, runs, and just left in each job queue, or what each did over time as `history`,
    * with the job `selected` open
    */
  case Queues(selected: Option[String] = None, history: Boolean = false)

  /** What the cluster's slots did while the query `selected`, or the newest one, ran */
  case Cluster(selected: Option[String] = None)

  /** What runs, waits, and ended on the machines and in the CI that the monitor watches */
  case Machines(selected: Option[MonitorSelection] = None)

  /** Who holds which privilege on each object, with `selected` (`kind/name`) open */
  case Access(selected: Option[String] = None)

  /** Recent access decisions and grant changes */
  case Audit

  /** The hash of this screen, e.g. `#/q/<id>` */
  def hash: String =
    this match
      case Pulse =>
        "#/"
      case Flows =>
        "#/flows"
      case Agents(None) =>
        "#/agents"
      case Agents(Some(s)) =>
        s"#/agents/${URIUtils.encodeURIComponent(s)}"
      case Explore =>
        "#/explore"
      case Console(None) =>
        "#/queries"
      case Console(Some(id)) =>
        s"#/q/${URIUtils.encodeURIComponent(id)}"
      case Runs =>
        "#/runs"
      case Queues(id, history) =>
        val base =
          if history then
            "#/queues/history"
          else
            "#/queues"
        base + id.map(i => s"/${URIUtils.encodeURIComponent(i)}").getOrElse("")
      case Cluster(None) =>
        "#/cluster"
      case Cluster(Some(id)) =>
        s"#/cluster/${URIUtils.encodeURIComponent(id)}"
      case Machines(sel) =>
        "#/machines" + sel.map(s => s"/${s.path}").getOrElse("")
      case Access(None) =>
        "#/access"
      case Access(Some(key)) =>
        s"#/access/${key}"
      case Audit =>
        "#/access/audit"

end Page

object Page:

  /** A part of a hash as it was before `encodeURIComponent`. None for a damaged link */
  def decode(part: String): Option[String] = Try(URIUtils.decodeURIComponent(part)).toOption

  /**
    * The screen of a URL hash. `#/queries/<id>` links from the first UI still open the query;
    * unknown hashes show Pulse, and a damaged id opens its screen without a selection
    */
  def parse(hash: String): Page =
    hash.stripPrefix("#").stripPrefix("/").split("/").toList.filter(_.nonEmpty) match
      case ("q" | "queries") :: id :: _ =>
        Console(decode(id))
      case "queries" :: Nil =>
        Console(None)
      case "flows" :: _ =>
        Flows
      case "agents" :: s :: _ =>
        Agents(decode(s))
      case "agents" :: Nil =>
        Agents(None)
      case "explore" :: _ =>
        Explore
      case "runs" :: _ =>
        Runs
      case "queues" :: "history" :: id :: _ =>
        Queues(decode(id), history = true)
      case "queues" :: "history" :: Nil =>
        Queues(None, history = true)
      case "queues" :: id :: _ =>
        Queues(decode(id))
      case "queues" :: Nil =>
        Queues(None)
      case "cluster" :: id :: _ =>
        Cluster(decode(id))
      case "cluster" :: Nil =>
        Cluster(None)
      case "machines" :: kind :: id :: _ =>
        Machines(MonitorSelection.parse(kind, id))
      case "machines" :: _ =>
        Machines(None)
      case "access" :: "audit" :: Nil =>
        Audit
      case "access" :: kind :: name :: _ =>
        Access(Some(s"${kind}/${name}"))
      case "access" :: _ =>
        Access(None)
      case _ =>
        Pulse

  /**
    * The current screen, following the browser's hash changes. Selecting another query in the
    * console rewrites the hash without changing this, so the console stays mounted
    */
  lazy val current: RxVar[Page] =
    val v = Rx.variable(parse(dom.window.location.hash))
    dom
      .window
      .addEventListener(
        "hashchange",
        (_: dom.Event) =>
          // Console selections rewrite the hash without updating `v`, so a hash typed or pasted
          // into the address bar always reloads the screen it names
          v := parse(dom.window.location.hash)
      )
    v

  /**
    * Show another screen. Selecting a query or a client replaces the history entry, so Back leaves
    * the screen instead of stepping through every row the user looked at
    */
  def go(r: Page): Unit =
    (current.get, r) match
      case (Console(_), Console(_)) | (Agents(_), Agents(_)) | (Access(_), Access(_)) |
          (Queues(_, _), Queues(_, _)) | (Machines(_), Machines(_)) =>
        if dom.window.location.hash != r.hash then
          dom.window.history.replaceState(null, "", r.hash)
      case _ =>
        if dom.window.location.hash != r.hash then
          dom.window.location.hash = r.hash
        current := r

end Page
