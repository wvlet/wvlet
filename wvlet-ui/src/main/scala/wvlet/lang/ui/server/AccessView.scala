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
import wvlet.lang.api.v1.access.AccessApi.AccessOverview
import wvlet.lang.api.v1.access.AccessApi.AuditEvent
import wvlet.lang.api.v1.access.AccessApi.AuditEventListRequest
import wvlet.lang.api.v1.access.AccessApi.WhoAmI
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize
import wvlet.uni.ui.ButtonVariant

import java.time.Instant
import scala.scalajs.js

/**
  * Runs statements of a view, such as `grant` in the Access view, on the server like any typed
  * query, so they get the same checks and audit records
  */
class StatementRunner(conn: ServerConnection, sessionId: String):

  /** Run `statement`; `done` gets its final info or an error message */
  def run(statement: String)(done: Either[String, QueryInfo] => Unit): Unit = conn
    .rpc
    .FrontendApi
    .submitQuery(
      QueryRequest(
        query = statement,
        querySelection = QuerySelection.All,
        isDebugRun = false,
        sessionId = Some(sessionId)
      )
    )
    .map(r => poll(r.queryId, done))
    .recover { case e: Throwable =>
      done(Left(conn.errorMessage(e)))
    }
    .run()

  private def poll(queryId: String, done: Either[String, QueryInfo] => Unit): Unit = conn
    .rpc
    .FrontendApi
    .getQueryInfo(QueryInfoRequest(queryId, "0"))
    .map { info =>
      if !info.status.isFinished then
        js.timers.setTimeout(150)(poll(queryId, done))
      else if info.status.isFailed then
        done(Left(info.errors.headOption.map(_.message).getOrElse(info.status.toString)))
      else
        done(Right(info))
    }
    .recover { case e: Throwable =>
      done(Left(conn.errorMessage(e)))
    }
    .run()

end StatementRunner

/**
  * State of the Access view: the caller, the policy in their scope, the catalog listing loaded so
  * far, and the "View as" grantee. Kept for the life of the page
  */
class AccessState(conn: ServerConnection):
  val runner                                    = StatementRunner(conn, "wvlet-ui-access")
  val overview: RxVar[Option[AccessOverview]]   = Rx.variable(None)
  val listed: RxVar[Seq[AccessObject]]          = Rx.variable(Nil)
  val expanded: RxVar[Set[AccessObject]]        = Rx.variable(Set.empty)
  val selected: RxVar[Option[AccessObject]]     = Rx.variable(None)
  val viewAs: RxVar[Option[GranteeRef]]         = Rx.variable(None)
  val error: RxVar[Option[String]]              = Rx.variable(None)
  val objectEvents: RxVar[Seq[AuditEvent]]      = Rx.variable(Nil)
  private var loadedChildren: Set[AccessObject] = Set.empty
  private var catalogsLoaded                    = false
  private var listedSession                     = -1

  /** Forget what the last caller saw, once another one has signed in */
  def clearForNewCaller(): Unit =
    if conn.session.get != listedSession then
      listedSession = conn.session.get
      listed       := Nil
      expanded     := Set.empty
      overview     := None
      viewAs       := None
      objectEvents := Nil
      error        := None
      loadedChildren = Set.empty
      catalogsLoaded = false

  /** Read the caller and the policy again, e.g. after a grant */
  def reload(): Unit =
    // Another caller sees other objects: list them again
    clearForNewCaller()
    conn.loadIdentity()
    conn
      .rpc
      .AccessApi
      .getAccessOverview
      .filter(conn.isSameCaller)
      .map { o =>
        overview := Some(o)
        error    := None
      }
      .recover { case e: Throwable =>
        error := Some(conn.errorMessage(e))
      }
      .run()
    if !catalogsLoaded then
      catalogsLoaded = true
      list("show catalogs", None)
    // A deep link (or the return from sign-in) opens the tree down to the selection
    selected.get.foreach(openTo)

  end reload

  /** Open a tree node, listing its schemas or tables the first time */
  def toggle(o: AccessObject): Unit =
    val open = expanded.get
    if open.contains(o) then
      expanded := open - o
    else
      expanded := open + o
      if !loadedChildren.contains(o) then
        (o.kind, quoted(o)) match
          case ("catalog", Some(q)) =>
            loadedChildren += o
            list(s"show schemas in ${q}", Some(o))
          case ("schema", Some(q)) =>
            loadedChildren += o
            list(s"show tables in ${q}", Some(o))
          case _ =>

  def select(o: Option[AccessObject]): Unit =
    selected := o
    o.foreach(openTo)
    Page.go(Page.Access(o.map(_.key)))

  private def openTo(o: AccessObject): Unit =
    o.ancestors
      .foreach(a =>
        if !expanded.get.contains(a) then
          toggle(a)
      )
    loadEvents(o)

  def loadEvents(o: AccessObject): Unit = conn
    .rpc
    .AccessApi
    .listAuditEvents(AuditEventListRequest(limit = 8, objectName = Some(o.name)))
    .filter(conn.isSameCaller)
    .map(l => objectEvents := l.events)
    .recover { case _: Throwable =>
      objectEvents := Nil
    }
    .run()

  // None for a name that can't be back-quoted; such objects aren't listed
  private def quoted(o: AccessObject): Option[String] =
    val qs = o.parts.map(GrantStatement.quoteIdentifier)
    Option.when(qs.forall(_.isRight))(
      qs.collect { case Right(q) =>
          q
        }
        .mkString(".")
    )

  // Hidden objects are absent from listings, so the tree shows what the caller may see
  private def list(statement: String, parent: Option[AccessObject]): Unit =
    val session = conn.session.get
    runner.run(statement) {
      // A reply for the previous caller must not reach this caller's tree
      case _ if conn.session.get != session =>
      case Right(info)                      =>
        val names = info
          .result
          .toSeq
          .flatMap { r =>
            // Listings name each object in `name`, next to its catalog or schema
            val i = r.schema.indexWhere(_.name == "name").max(0)
            r.rows.flatMap(_.lift(i)).map(String.valueOf)
          }
        val objs =
          parent match
            case None =>
              names.map(n => AccessObject("catalog", List(n)))
            case Some(p) if p.kind == "catalog" =>
              names.map(n => AccessObject("schema", p.parts :+ n))
            case Some(p) =>
              names.map(n => AccessObject("table", p.parts :+ n))
        listed := (listed.get ++ objs).distinct
      case Left(_) =>
        // The tree keeps the policy's objects; opening the node again retries
        parent.foreach(p => loadedChildren -= p)
    }

end AccessState

/** Shapes and labels of grantees */
object Chips:
  def initial(g: GranteeRef): String = g.name.headOption.map(_.toUpper.toString).getOrElse("?")

  def chip(g: GranteeRef, from: Option[AccessObject], extra: RxElement*): RxElement = span(
    cls ->
      s"wv-chip wv-chip--${g.kind}${
          if from.nonEmpty then
            " wv-chip--inherited"
          else
            ""
        }",
    titleAttr -> from.map(f => s"${g} · from ${f}").getOrElse(g.toString),
    span(cls -> "wv-chip__mark", ariaHidden -> "true", initial(g)),
    span(cls -> "wv-chip__kind", g.kind),
    span(cls -> "wv-chip__name", g.name),
    from.map(f => span(cls -> "wv-chip__from", s"from ${f}")).getOrElse(span()),
    extra
  )

/**
  * Access: the reach map. The catalog tree on the left, and for the selected object one row per
  * privilege with the grantees holding it, inherited grants faded with where they come from. "View
  * as" dims what a grantee of the policy doesn't reach. Owners grant and revoke from here; the
  * buttons run `grant` and `revoke` statements
  */
class AccessView(conn: ServerConnection, state: AccessState, initial: Option[String])
    extends RxElement:
  import AccessView.*

  private val granting: RxVar[Option[AccessObject]]              = Rx.variable(None)
  private val confirmRevoke: RxVar[Option[(String, GranteeRef)]] = Rx.variable(None)
  private val busy: RxVar[Boolean]                               = Rx.variable(false)
  private val result: RxVar[Option[Either[String, String]]]      = Rx.variable(None)
  private val form: RxVar[GrantForm]                             = Rx.variable(GrantForm())

  override def onMount(node: Any): Unit =
    initial.flatMap(AccessObject.fromKey) match
      case Some(o) =>
        state.select(Some(o))
      case None =>
        state.selected := None
    state.reload()

  private def submit(statement: Either[String, String]): Unit =
    statement match
      case Left(msg) =>
        result := Some(Left(msg))
      case Right(s) =>
        busy   := true
        result := None
        state
          .runner
          .run(s) { r =>
            busy := false
            r match
              case Right(_) =>
                result        := Some(Right(s))
                granting      := None
                confirmRevoke := None
                form          := GrantForm()
                state.reload()
              case Left(msg) =>
                result := Some(Left(msg))
          }

  private def head(who: Option[WhoAmI], ov: Option[AccessOverview]): RxElement =
    val scope = ov.map(_.scope).getOrElse("")
    div(
      cls -> "wv-view__head",
      div(
        div(
          cls -> "wv-eyebrow",
          scope match
            case "server" =>
              "Access · server admin · reach map"
            case "org" =>
              s"Access · admin of org ${who.flatMap(_.org).getOrElse("")} · reach map"
            case "self" =>
              "Access · my access"
            case _ =>
              "Access"
        ),
        h1("Who can reach what"),
        p(
          cls -> "wv-lede",
          "Pick an object to see who holds each privilege on it, given there or inherited from where it sits. Owners grant and revoke here; each change runs as a grant or revoke statement."
        )
      ),
      div(cls -> "wv-view__tools", accessTabs(Page.Access()), viewAsPicker(ov, scope))
    )

  end head

  private def viewAsPicker(ov: Option[AccessOverview], scope: String): RxElement =
    ov match
      case Some(o) if scope != "self" =>
        val gs = ReachMap.grantees(o)
        label(
          cls -> "wv-viewas",
          span(cls -> "wv-viewas__label", "View as"),
          select(
            ariaLabel -> "View as",
            onchange  -> { (e: dom.Event) =>
              val v = e.target.asInstanceOf[dom.html.Select].value
              state.viewAs := gs.find(_.toString == v)
            },
            option(value -> "", "Everyone (no dimming)"),
            gs.map { g =>
              option(value -> g.toString, isSelected -> (state.viewAs.get.contains(g)), g.toString)
            }
          ),
          span(cls -> "wv-viewas__note", "from the policy")
        )
      case _ =>
        span()

  private def treeRow(
      ov: AccessOverview,
      n: TreeNode,
      open: Set[AccessObject],
      sel: Option[AccessObject],
      as: Option[GranteeRef]
  ): RxElement =
    val o      = n.obj
    val dim    = as.exists(g => !ReachMap.reaches(ov, g, o))
    val isOpen = open.contains(o)
    div(
      cls ->
        Seq(
          "wv-tree__row",
          if sel.contains(o) then
            "wv-tree__row--selected"
          else
            ""
          ,
          if dim then
            "wv-tree__row--dim"
          else
            ""
        ).filter(_.nonEmpty).mkString(" "),
      styleAttr -> s"--wv-depth: ${n.depth}",
      if o.kind != "catalog" && o.kind != "schema" then
        span(cls -> "wv-tree__twist")
      else
        button(
          tpe              -> "button",
          cls              -> "wv-tree__twist",
          aria("expanded") -> isOpen.toString,
          ariaLabel        ->
            s"${
                if isOpen then
                  "Collapse"
                else
                  "Expand"
              } ${o}",
          onclick -> { (_: dom.MouseEvent) =>
            state.toggle(o)
          },
          if isOpen then
            "▾"
          else
            "▸"
        )
      ,
      button(
        tpe     -> "button",
        cls     -> "wv-tree__name",
        onclick -> { (_: dom.MouseEvent) =>
          state.select(Some(o))
        },
        span(cls -> s"wv-tree__kind wv-tree__kind--${o.kind}", ariaHidden -> "true"),
        span(o.leaf),
        if n.grantCount > 0 then
          span(cls -> "wv-tree__count", n.grantCount.toString)
        else
          span()
      )
    )

  end treeRow

  private def visibleNodes(ov: AccessOverview, listed: Seq[AccessObject], open: Set[AccessObject]) =
    ReachMap.tree(ov, listed).filter(n => n.obj.ancestors.forall(open.contains))

  private def flatRow(
      ov: AccessOverview,
      o: AccessObject,
      sel: Option[AccessObject],
      as: Option[GranteeRef]
  ): RxElement = treeRow(
    ov,
    TreeNode(o, 0, ov.grants.count(g => ReachMap.objectOf(g) == o)),
    Set.empty,
    sel,
    as
  )

  private def tree(ov: AccessOverview): RxElement = Rx
    .join(state.listed, state.expanded, state.selected, state.viewAs)
    .map { (listed, open, sel, as) =>
      val nodes = visibleNodes(ov, listed, open)
      def section(title: String, objs: List[AccessObject]): RxElement =
        if objs.isEmpty then
          span()
        else
          div(
            cls -> "wv-tree__section",
            div(cls -> "wv-tree__label", title),
            objs.map(o => flatRow(ov, o, sel, as))
          )
      nav(
        cls       -> "wv-tree",
        ariaLabel -> "Objects",
        div(cls -> "wv-tree__label", "Catalogs"),
        if nodes.isEmpty then
          div(cls -> "wv-tree__empty", "No catalogs listed yet")
        else
          div(nodes.map(n => treeRow(ov, n, open, sel, as)))
        ,
        section("Orgs", ReachMap.others(ov, "org")),
        section("Connections", ReachMap.others(ov, "connection")),
        section("Projects", ReachMap.others(ov, "project")),
        section("Machines", ReachMap.others(ov, "machine")),
        section("Locations", ReachMap.others(ov, "location")),
        as.map(g => reachSummary(ov, g, listed)).getOrElse(span())
      )
    }

  private def reachSummary(
      ov: AccessOverview,
      g: GranteeRef,
      listed: Seq[AccessObject]
  ): RxElement =
    val all     = ReachMap.tree(ov, listed).map(_.obj)
    val reached = all.count(o => ReachMap.reaches(ov, g, o))
    val groups  = ReachMap.actingAs(ov, g).filter(_.kind == "group").map(_.name).toList.sorted
    div(
      cls -> "wv-reach",
      div(cls -> "wv-reach__head", Chips.chip(g, None)),
      p(
        if ReachMap.isAdmin(ov, g) then
          "A server admin: reaches everything."
        else
          s"Reaches ${reached} of ${all.size} catalog objects by the policy${
              if groups.isEmpty then
                ""
              else
                s", as a member of ${groups.mkString(", ")}"
            }."
      ),
      p(
        cls -> "wv-muted",
        "Groups and orgs from the identity provider count once the user signs in."
      )
    )

  private def privilegeRow(
      who: WhoAmI,
      ov: AccessOverview,
      o: AccessObject,
      row: PrivilegeRow,
      canGrant: Boolean,
      confirm: Option[(String, GranteeRef)]
  ): RxElement = div(
    cls ->
      s"wv-priv${
          if row.grants.isEmpty then
            " wv-priv--empty"
          else
            ""
        }",
    div(
      cls -> "wv-priv__name",
      span(cls -> "wv-mono", row.privilege),
      span(cls -> "wv-priv__hint", privilegeHint(row.privilege, o.kind))
    ),
    div(
      cls -> "wv-priv__holders",
      if row.grants.isEmpty then
        span(cls -> "wv-muted", "No one")
      else
        row
          .grants
          .map { s =>
            val g = s.grantee
            // Owners can't revoke their own ownership here, so one click can't lock them out
            val ownOwnership =
              !who.serverAdmin && row.privilege == "ownership" && g == GranteeRef("user", who.user)
            if s.inherited || !canGrant || ownOwnership then
              Chips.chip(g, s.from)
            else if confirm.contains((row.privilege, g)) then
              span(
                cls -> "wv-confirm",
                s"Revoke ${row.privilege} from ${g}?",
                Button("Revoke")
                  .withVariant(ButtonVariant.Danger)
                  .withSize(ButtonSize.Small)
                  .onClick(() => submit(GrantStatement.revoke(row.privilege, o, g))),
                Button("Keep")
                  .withVariant(ButtonVariant.Ghost)
                  .withSize(ButtonSize.Small)
                  .onClick(() => confirmRevoke := None)
              )
            else
              Chips.chip(
                g,
                None,
                button(
                  tpe       -> "button",
                  cls       -> "wv-chip__remove",
                  ariaLabel -> s"Revoke ${row.privilege} from ${g}",
                  titleAttr -> s"Revoke ${row.privilege} from ${g}",
                  onclick   -> { (_: dom.MouseEvent) =>
                    confirmRevoke := Some((row.privilege, g))
                  },
                  "×"
                )
              )
            end if
          }
    )
  )

  private def grantForm(o: AccessObject, ov: AccessOverview): RxElement = Rx
    .join(form, busy)
    .map { (f, isBusy) =>
      val privs     = ReachMap.privilegesFor(o.kind)
      val privilege = Some(f.privilege)
        .filter(privs.contains)
        .getOrElse(
          // The least privilege that applies, never ownership by default
          privs.filterNot(_ == "ownership").headOption.getOrElse(privs.head)
        )
      val stmt  = GrantStatement.grant(privilege, o, GranteeRef(f.granteeKind, f.grantee))
      val names = ReachMap.grantees(ov).filter(_.kind == f.granteeKind).map(_.name)
      div(
        cls -> "wv-grant",
        div(
          cls -> "wv-grant__line",
          span("Grant"),
          select(
            ariaLabel -> "Privilege",
            onchange  -> { (e: dom.Event) =>
              form := f.copy(privilege = e.target.asInstanceOf[dom.html.Select].value)
            },
            privs.map(p => option(value -> p, isSelected -> (p == privilege), p))
          ),
          span("to"),
          select(
            ariaLabel -> "Grantee kind",
            onchange  -> { (e: dom.Event) =>
              form := f.copy(granteeKind = e.target.asInstanceOf[dom.html.Select].value)
            },
            Seq("user", "group", "org").map(k =>
              option(value -> k, isSelected -> (k == f.granteeKind), k)
            )
          ),
          input(
            tpe         -> "text",
            cls         -> "wv-grant__name",
            ariaLabel   -> "Grantee name",
            placeholder -> (
              f.granteeKind match
                case "user" =>
                  "alice@example.com"
                case "group" =>
                  "analysts"
                case _ =>
                  "acme"
            ),
            spellcheck                          -> "false",
            value                               -> f.grantee,
            wvlet.uni.dom.HtmlTags.attr("list") -> "wv-grantees",
            oninput                             -> { (e: dom.Event) =>
              form.set(form.get.copy(grantee = e.target.asInstanceOf[dom.html.Input].value))
            }
          ),
          datalist(id -> "wv-grantees", names.map(n => option(value -> n)))
        ),
        div(
          cls -> "wv-grant__line",
          code(
            cls -> "wv-grant__stmt",
            stmt match
              case Right(s) =>
                s
              case Left(_) =>
                GrantStatement.grant(privilege, o, GranteeRef(f.granteeKind, "…")).getOrElse("")
          ),
          div(cls -> "wv-grow"),
          Button("Cancel")
            .withVariant(ButtonVariant.Ghost)
            .withSize(ButtonSize.Small)
            .onClick(() => granting := None),
          Button(
            if isBusy then
              "Granting…"
            else
              "Grant"
          ).withVariant(ButtonVariant.Primary)
            .withSize(ButtonSize.Small)
            .onClick(() =>
              submit(
                GrantStatement.grant(privilege, o, GranteeRef(f.granteeKind, form.get.grantee))
              )
            )
        )
      )
    }

  private def resultNote: RxElement = result.map {
    case Some(Right(s)) =>
      div(cls -> "wv-access__result wv-access__result--ok", span("Done: "), code(s))
    case Some(Left(msg)) =>
      div(cls -> "wv-access__result wv-access__result--bad", msg)
    case None =>
      span()
  }

  private def eventsOf(events: Seq[AuditEvent]): RxElement =
    if events.isEmpty then
      p(cls -> "wv-muted", "No recorded decisions on this object since the server started.")
    else
      div(cls -> "wv-events", events.map(AccessView.eventRow))

  private def objectPanel(who: WhoAmI, ov: AccessOverview): RxElement = Rx
    .join(state.selected, granting, confirmRevoke, state.objectEvents, state.viewAs)
    .map { (sel, g, confirm, events, as) =>
      sel match
        case None =>
          myAccess(who, ov)
        case Some(o) =>
          val canGrant = ReachMap.canGrant(who, ov, o)
          val project  = ov.projects.find(p => o.kind == "project" && p.name == o.name)
          div(
            cls -> "wv-object",
            div(
              cls -> "wv-object__head",
              div(
                div(cls -> "wv-eyebrow", o.kind),
                h2(cls  -> "wv-object__name", crumbs(o)),
                as.map { v =>
                    val reach = ReachMap.reaches(ov, v, o)
                    p(
                      cls -> s"wv-object__reach wv-object__reach--${reach}",
                      if reach then
                        s"${v} reaches this object"
                      else
                        s"${v} doesn't reach this object"
                    )
                  }
                  .getOrElse(span())
              ),
              div(cls -> "wv-grow"),
              if canGrant then
                div(
                  cls -> "wv-object__tools",
                  span(
                    cls -> "wv-owner",
                    if who.serverAdmin then
                      "Server admin"
                    else
                      "You own this"
                  ),
                  Button("Grant…")
                    .withVariant(ButtonVariant.Default)
                    .withSize(ButtonSize.Small)
                    .onClick(() =>
                      result   := None
                      granting := Some(o)
                    )
                )
              else
                span()
            ),
            project
              .map(pr =>
                pr.runAs.map(r => s"Runs as ${r}").getOrElse("Runs as its deployer") +
                  pr.activeRevision
                    .map(r => s" · revision ${r} active")
                    .getOrElse(" · no active revision")
              )
              .map(t => p(cls -> "wv-muted", t))
              .getOrElse(span()),
            if g.contains(o) then
              grantForm(o, ov)
            else
              span()
            ,
            resultNote,
            div(
              cls -> "wv-privs",
              ReachMap.rows(ov, o).map(r => privilegeRow(who, ov, o, r, canGrant, confirm))
            ),
            div(
              cls -> "wv-section-head",
              h2("Recent decisions"),
              a(href -> Page.Audit.hash, "Audit log →")
            ),
            eventsOf(events)
          )
    }

  private def crumbs(o: AccessObject): RxElement = span(
    o.ancestors
      .reverse
      .map(anc =>
        span(
          a(
            href    -> Page.Access(Some(anc.key)).hash,
            onclick -> { (e: dom.MouseEvent) =>
              e.preventDefault()
              state.select(Some(anc))
            },
            anc.leaf
          ),
          span(cls -> "wv-object__dot", ".")
        )
      ),
    span(o.leaf)
  )

  private def myAccess(who: WhoAmI, ov: AccessOverview): RxElement =
    val mine =
      Set(GranteeRef("user", who.user)) ++ who.groups.map(GranteeRef("group", _)) ++
        who.org.map(GranteeRef("org", _))
    val grants = ov.grants.filter(g => mine.contains(GranteeRef.of(g)))
    div(
      cls -> "wv-object",
      div(cls -> "wv-eyebrow", "My access"),
      div(
        cls -> "wv-me",
        Chips.chip(GranteeRef("user", who.user), None),
        who.org.map(o => Chips.chip(GranteeRef("org", o), None)).getOrElse(span()),
        who.groups.map(g => Chips.chip(GranteeRef("group", g), None))
      ),
      p(
        cls -> "wv-muted",
        if who.serverAdmin then
          "You are a server admin: you reach every object and may grant on any."
        else if who.orgAdmin then
          s"You are an admin of org ${who.org.getOrElse("")}: you own the org and see its grants."
        else
          "Your grants, given to you, your groups, or your org. Pick an object to see who else holds it."
      ),
      if grants.isEmpty then
        p("No grants name you yet.")
      else
        div(
          cls -> "wv-mine",
          grants.map { g =>
            val o = ReachMap.objectOf(g)
            div(
              cls -> "wv-mine__row",
              span(cls -> "wv-mono wv-mine__priv", g.privilege),
              span(cls -> "wv-muted", "on"),
              a(
                href    -> Page.Access(Some(o.key)).hash,
                onclick -> { (e: dom.MouseEvent) =>
                  e.preventDefault()
                  state.select(Some(o))
                },
                o.toString
              ),
              if GranteeRef.of(g).kind != "user" then
                span(cls -> "wv-muted", s"via ${GranteeRef.of(g)}")
              else
                span()
            )
          }
        )
    )

  end myAccess

  override def render: RxElement = Rx
    .join(conn.identity, state.overview, state.error)
    .map { (who, ov, err) =>
      div(
        cls -> "wv-view wv-access",
        head(who, ov),
        err.map(e => div(cls -> "wv-access__result wv-access__result--bad", e)).getOrElse(span()),
        (who, ov) match
          case (Some(w), _) if !w.accessControlled =>
            noPolicy
          case (Some(w), Some(o)) =>
            div(cls -> "wv-access__grid", tree(o), objectPanel(w, o))
          case _ =>
            p(cls -> "wv-muted", "Loading the policy…")
      )
    }

end AccessView

object AccessView:
  private val isSelected = wvlet.uni.dom.HtmlTags.attr("selected").boolean

  /** The grant form's fields, kept while switching privileges */
  case class GrantForm(
      privilege: String = "read",
      granteeKind: String = "group",
      grantee: String = ""
  )

  def privilegeHint(p: String, kind: String): String =
    p match
      case "usage" if kind == "project" =>
        "sees it and its runs"
      case "ownership" =>
        "grants and revokes; all privileges"
      case "usage" =>
        "sees the object (not what's inside)"
      case "read" =>
        "reads rows"
      case "append" =>
        "adds rows"
      case "write" =>
        "changes and replaces rows"
      case "create" =>
        "creates objects inside"
      case "run_job" =>
        "runs queries and flows"
      case "deploy" =>
        "deploys and rolls back"
      case "trigger" =>
        "starts and cancels runs"
      case "run_task" =>
        "runs commands on the machine"
      case "serve" =>
        "takes the machine's tasks as its runner"
      case _ =>
        ""

  def accessTabs(current: Page): RxElement = div(
    cls  -> "wv-segment",
    role -> "tablist",
    Seq(Page.Access() -> "Reach map", Page.Audit -> "Audit log").map { (p, label) =>
      val on =
        (p, current) match
          case (Page.Access(_), Page.Access(_)) =>
            true
          case _ =>
            p == current
      a(
        cls ->
          s"wv-segment__item${
              if on then
                " wv-segment__item--on"
              else
                ""
            }",
        role             -> "tab",
        aria("selected") -> on.toString,
        href             -> p.hash,
        label
      )
    }
  )

  private[server] def noPolicy: RxElement = div(
    cls -> "wv-access__empty",
    h2("No access policy"),
    p(
      "This server runs without an access policy: everyone who can reach it reads and writes everything, and there are no grants to show."
    ),
    p(
      cls -> "wv-muted",
      "Add access.json to the server's settings folder to check queries against grants. ",
      a(
        href   -> "https://wvlet.org/wvlet/docs/usage/remote-server#access-control",
        target -> "_blank",
        "Access control"
      )
    )
  )

  def eventRow(e: AuditEvent): RxElement =
    val when = Instant.ofEpochMilli(e.timeMillis)
    div(
      cls ->
        s"wv-event${
            if e.allowed then
              ""
            else
              " wv-event--denied"
          }",
      span(cls -> "wv-event__time wv-mono", titleAttr -> Fmt.dateTime(when), Fmt.clock(when)),
      span(
        cls -> s"wv-event__verdict wv-event__verdict--${e.kind}",
        e.kind match
          case "decision" if e.allowed =>
            "allowed"
          case "decision" =>
            "denied"
          case other =>
            other
      ),
      span(cls -> "wv-event__who", e.user),
      span(
        cls -> "wv-event__what",
        span(cls -> "wv-mono", e.privilege),
        span(cls -> "wv-muted", " on "),
        span(s"${e.objectKind} ${e.objectName}"),
        e.grantee.map(g => span(cls -> "wv-muted", s" · ${g}")).getOrElse(span())
      ),
      e.queryId
        .map(q => a(cls -> "wv-event__query wv-mono", href -> Page.Console(Some(q)).hash, q))
        .getOrElse(span())
    )

  end eventRow

end AccessView

/**
  * The audit log: access decisions and grant changes, newest first, as far as the caller may see
  * them. Filters run on the server; older events load by page
  */
class AuditView(conn: ServerConnection) extends RxElement:
  private val userFilter   = Rx.variable("")
  private val objectFilter = Rx.variable("")
  private val deniedOnly   = Rx.variable(false)
  private val events       = Rx.variable(Seq.empty[AuditEvent])
  private val hasMore      = Rx.variable(false)
  private val error        = Rx.variable(Option.empty[String])
  private val PageSize     = 50

  override def onMount(node: Any): Unit = load(None)

  private def request(before: Option[Long]) = AuditEventListRequest(
    limit = PageSize,
    before = before,
    user = Some(userFilter.get.trim).filter(_.nonEmpty),
    objectName = Some(objectFilter.get.trim).filter(_.nonEmpty),
    deniedOnly = deniedOnly.get
  )

  private def load(before: Option[Long]): Unit = conn
    .rpc
    .AccessApi
    .listAuditEvents(request(before))
    .map { l =>
      events := (
        if before.isEmpty then
          l.events
        else
          events.get ++ l.events
      )
      hasMore := l.hasMore
      error   := None
    }
    .recover { case e: Throwable =>
      error := Some(conn.errorMessage(e))
    }
    .run()

  private def filterBox(label: String, v: RxVar[String], hint: String): RxElement = input(
    tpe         -> "search",
    cls         -> "wv-audit__filter",
    ariaLabel   -> label,
    placeholder -> hint,
    spellcheck  -> "false",
    value       -> v.get,
    onchange    -> { (e: dom.Event) =>
      v := e.target.asInstanceOf[dom.html.Input].value
      load(None)
    }
  )

  override def render: RxElement = div(
    cls -> "wv-view wv-access",
    div(
      cls -> "wv-view__head",
      div(
        div(cls -> "wv-eyebrow", "Access · audit log"),
        h1("What was allowed, denied, and changed"),
        p(
          cls -> "wv-lede",
          "Each checked query records one decision per object and privilege; grants and revokes are recorded as they run. The newest 10,000 events stay in memory; all are kept as daily JSON files in the server's log folder."
        )
      ),
      div(cls -> "wv-view__tools", AccessView.accessTabs(Page.Audit))
    ),
    div(
      cls -> "wv-audit__filters",
      filterBox("User", userFilter, "User, e.g. alice@example.com"),
      filterBox("Object", objectFilter, "Object or what's inside, e.g. wvlet.sales"),
      label(
        cls -> "wv-audit__denied",
        input(
          tpe      -> "checkbox",
          checked  -> deniedOnly.get,
          onchange -> { (e: dom.Event) =>
            deniedOnly := e.target.asInstanceOf[dom.html.Input].checked
            load(None)
          }
        ),
        "Denied only"
      )
    ),
    error.map(
      _.map(e => div(cls -> "wv-access__result wv-access__result--bad", e)).getOrElse(span())
    ),
    Rx.join(events, hasMore)
      .map { (es, more) =>
        div(
          if es.isEmpty then
            p(cls -> "wv-muted", "No events match.")
          else
            div(cls -> "wv-events wv-events--log", es.map(AccessView.eventRow))
          ,
          if more then
            div(
              cls -> "wv-audit__more",
              Button("Older events")
                .withVariant(ButtonVariant.Default)
                .withSize(ButtonSize.Small)
                .onClick(() => load(es.lastOption.map(_.seq)))
            )
          else
            span()
        )
      }
  )

end AuditView
