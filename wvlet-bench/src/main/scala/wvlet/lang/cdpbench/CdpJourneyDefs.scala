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
package wvlet.lang.cdpbench

import wvlet.lang.api.StatusCode

/**
  * A branch of a step: taken when its condition holds, the first in order winning. `condKind` is
  * `always`, `audience` (the profile is in audience `cond`), `flag` (the profile's boolean
  * attribute `cond`, `push_opt_in` or `email_opt_in`, is true), `milestone` (the customer reached
  * stage `cond`'s milestone before this tick), or `bucket` (the step's A/B bucket is in
  * `[bucketLo, bucketHi)`)
  */
case class CdpJourneyBranch(
    next: String,
    condKind: String = "always",
    cond: String = "",
    bucketLo: Int = 0,
    bucketHi: Int = 100
)

/**
  * A step of a journey stage. `kind` is `wait_duration` (released `waitSec` after the customer
  * entered it), `wait_date` (released at `untilSec`), `decision` (first matching branch), `ab`
  * (bucket branches; `abMode` is `sticky`, `reentry`, or `periodic` with `periodSec`), `activation`
  * (records `action` on entry), `jump` (to `targetStage`'s first step), or `end` (closes the
  * journey with the step's name as its outcome)
  */
case class CdpJourneyStep(
    step: String,
    kind: String,
    branches: Seq[CdpJourneyBranch] = Nil,
    waitSec: Long = 0,
    untilSec: Long = 0,
    action: String = "",
    targetStage: String = "",
    abMode: String = "sticky",
    periodSec: Long = 86400
)

/**
  * A stage: its steps, the first of which customers enter, the audience whose members exit the
  * journey from it, and the audience whose members reach its milestone (`""` for none)
  */
case class CdpJourneyStage(
    stage: String,
    steps: Seq[CdpJourneyStep],
    exitAudience: String = "",
    milestoneAudience: String = ""
)

/**
  * A journey defined as data: customers of the profiles in `entryAudience` enter its first stage,
  * and leave it when their profile is in `goalAudience` (`""` for none). `reentry` is `none` or
  * `after_exit` (again after `reentryWaitSec` from leaving). `salt` seeds the A/B buckets
  */
case class CdpJourneyDef(
    journey: String,
    entryAudience: String,
    stages: Seq[CdpJourneyStage],
    goalAudience: String = "",
    reentry: String = "none",
    reentryWaitSec: Long = 0,
    salt: String = ""
)

/** The journey definitions strategy `B`'s tick evaluates. See spec/cdp-bench/REFERENCE.md */
object CdpJourneyDefs:
  /** The outcomes the tick gives a journey that doesn't close at an end step */
  val reservedOutcomes: Seq[String] = Seq("merged", "goal", "exit")

  val stepKinds: Seq[String] = Seq(
    "wait_duration",
    "wait_date",
    "decision",
    "ab",
    "activation",
    "jump",
    "end"
  )

  val condKinds: Seq[String] = Seq("always", "audience", "flag", "milestone", "bucket")
  val flags: Seq[String]     = Seq("push_opt_in", "email_opt_in")

  /**
    * The reminder and recovery journeys as definitions. Reminder: wait, then a decision on the
    * `purchased` milestone (`converted`) or a `reminder` (`reminded`). Recovery: goal `purchased`,
    * exit `unsubscribed`, wait, a `push` or `email` by push consent, wait, then a `final_email`
    * (`completed`)
    */
  def base(waitSec: Long): Seq[CdpJourneyDef] = Seq(
    CdpJourneyDef(
      journey = "reminder",
      entryAudience = "cart_known",
      salt = "reminder",
      stages = Seq(
        CdpJourneyStage(
          stage = "main",
          milestoneAudience = "purchased",
          steps = Seq(
            CdpJourneyStep("wait", "wait_duration", Seq(CdpJourneyBranch("check")), waitSec),
            CdpJourneyStep(
              "check",
              "decision",
              Seq(CdpJourneyBranch("converted", "milestone", "main"), CdpJourneyBranch("remind"))
            ),
            CdpJourneyStep(
              "remind",
              "activation",
              Seq(CdpJourneyBranch("reminded")),
              action = "reminder"
            ),
            CdpJourneyStep("converted", "end"),
            CdpJourneyStep("reminded", "end")
          )
        )
      )
    ),
    CdpJourneyDef(
      journey = "recovery",
      entryAudience = "cart_email",
      goalAudience = "purchased",
      salt = "recovery",
      stages = Seq(
        CdpJourneyStage(
          stage = "main",
          exitAudience = "unsubscribed",
          steps = Seq(
            CdpJourneyStep("wait", "wait_duration", Seq(CdpJourneyBranch("choose")), waitSec),
            CdpJourneyStep(
              "choose",
              "decision",
              Seq(CdpJourneyBranch("push", "flag", "push_opt_in"), CdpJourneyBranch("email"))
            ),
            CdpJourneyStep(
              "push",
              "activation",
              Seq(CdpJourneyBranch("wait_final")),
              action = "push"
            ),
            CdpJourneyStep(
              "email",
              "activation",
              Seq(CdpJourneyBranch("wait_final")),
              action = "email"
            ),
            CdpJourneyStep("wait_final", "wait_duration", Seq(CdpJourneyBranch("final")), waitSec),
            CdpJourneyStep(
              "final",
              "activation",
              Seq(CdpJourneyBranch("completed")),
              action = "final_email"
            ),
            CdpJourneyStep("completed", "end")
          )
        )
      )
    )
  )

  private def invalid(msg: String): Nothing =
    throw StatusCode.INVALID_ARGUMENT.newException(s"cdp-bench journey definition: ${msg}")

  /** Refuse definitions the tick can't evaluate, naming the first problem */
  def validate(defs: Seq[CdpJourneyDef]): Unit =
    if defs.isEmpty then
      invalid("a run needs at least one journey")
    if defs.map(_.journey).distinct.size != defs.size then
      invalid("journey names must be unique")
    defs.foreach { d =>
      def where(s: String) = s"${d.journey}: ${s}"
      if d.stages.isEmpty then
        invalid(where("no stages"))
      if !Seq("none", "after_exit").contains(d.reentry) then
        invalid(where(s"unknown re-entry mode ${d.reentry}"))
      val steps = d.stages.flatMap(g => g.steps.map(g.stage -> _))
      if steps.map(_._2.step).distinct.size != steps.size then
        invalid(where("step names must be unique in a journey"))
      if d.stages.map(_.stage).distinct.size != d.stages.size then
        invalid(where("stage names must be unique in a journey"))
      // An end step's name is an outcome, so it can't be one the tick gives
      steps
        .map(_._2)
        .filter(s => s.kind == "end" && reservedOutcomes.contains(s.step))
        .foreach(s => invalid(where(s"end step ${s.step} has the name of a tick outcome")))
      val stageOf = steps.map((g, s) => s.step -> g).toMap
      // Branches lead forward, so a step is entered once per run of a stage
      val order = steps.map(_._2.step).zipWithIndex.toMap
      d.stages
        .foreach { g =>
          if g.steps.isEmpty then
            invalid(where(s"stage ${g.stage} has no steps"))
          if Seq("end", "jump").contains(g.steps.head.kind) then
            invalid(where(s"stage ${g.stage} can't start with a ${g.steps.head.kind} step"))
        }
      steps.foreach { (stage, s) =>
        def at(msg: String) = where(s"step ${s.step}: ${msg}")
        if !stepKinds.contains(s.kind) then
          invalid(at(s"unknown kind ${s.kind}"))
        if !Seq("sticky", "reentry", "periodic").contains(s.abMode) || s.periodSec <= 0 then
          invalid(at(s"bad A/B mode ${s.abMode} or period ${s.periodSec}"))
        val terminal = s.kind == "end" || s.kind == "jump"
        if terminal && s.branches.nonEmpty then
          invalid(at("an end or jump step has no branches"))
        if !terminal && s.branches.isEmpty then
          invalid(at("needs a branch"))
        if s.kind == "jump" && !d.stages.exists(_.stage == s.targetStage) then
          invalid(at(s"unknown target stage ${s.targetStage}"))
        if s.kind == "activation" && s.action.isEmpty then
          invalid(at("an activation needs an action"))
        s.branches
          .foreach { b =>
            if stageOf.get(b.next) != Some(stage) then
              invalid(at(s"branch to ${b.next}, not a step of stage ${stage}"))
            if order(b.next) <= order(s.step) then
              invalid(at(s"branch back to ${b.next}; branches lead to a later step"))
            if b.condKind == "milestone" && !d.stages.exists(_.stage == b.cond) then
              invalid(at(s"milestone of unknown stage ${b.cond}"))
            if !condKinds.contains(b.condKind) then
              invalid(at(s"unknown condition ${b.condKind}"))
            if b.condKind == "flag" && !flags.contains(b.cond) then
              invalid(at(s"unknown flag ${b.cond}"))
            if b.condKind == "bucket" && s.kind != "ab" then
              invalid(at("a bucket branch needs an A/B step"))
          }
      }
    }

  end validate

  /** Statements that save the definitions to the four definition tables */
  def saveStatement(defs: Seq[CdpJourneyDef]): String =
    def q(s: String): String                                                 = s"'${s}'"
    def table(name: String, columns: String, rows: Seq[Seq[String]]): String =
      s"""from [
         |  ${rows.map(_.mkString("[", ", ", "]")).mkString(",\n  ")}
         |] as t(${columns})
         |save to cdp.main.${name}""".stripMargin
    val journeys = defs.map(d =>
      Seq(
        q(d.journey),
        q(d.entryAudience),
        q(d.goalAudience),
        q(d.reentry),
        d.reentryWaitSec.toString,
        q(d.salt)
      )
    )
    val stages = defs.flatMap(d =>
      d.stages
        .zipWithIndex
        .map((g, i) =>
          Seq(
            q(d.journey),
            q(g.stage),
            i.toString,
            q(g.exitAudience),
            q(g.milestoneAudience),
            q(g.steps.head.step)
          )
        )
    )
    val steps = defs.flatMap(d =>
      d.stages
        .flatMap(g =>
          g.steps
            .map(s =>
              Seq(
                q(d.journey),
                q(g.stage),
                q(s.step),
                q(s.kind),
                s.waitSec.toString,
                s.untilSec.toString,
                q(s.action),
                q(s.targetStage),
                q(s.abMode),
                s.periodSec.toString
              )
            )
        )
    )
    val branches = defs.flatMap(d =>
      d.stages
        .flatMap(_.steps)
        .flatMap(s =>
          s.branches
            .zipWithIndex
            .map((b, i) =>
              Seq(
                q(d.journey),
                q(s.step),
                i.toString,
                q(b.condKind),
                q(b.cond),
                b.bucketLo.toString,
                b.bucketHi.toString,
                q(b.next)
              )
            )
        )
    )
    Seq(
      table(
        "journey_defs",
        "journey, entry_audience, goal_audience, reentry, reentry_wait_sec, salt",
        journeys
      ),
      table(
        "journey_stages",
        "journey, stage, stage_order, exit_audience, milestone_audience, first_step",
        stages
      ),
      table(
        "journey_steps",
        "journey, stage, step, kind, wait_sec, until_sec, action, target_stage, ab_mode, period_sec",
        steps
      ),
      table(
        "journey_branches",
        "journey, step, branch_order, cond_kind, cond, bucket_lo, bucket_hi, next_step",
        branches
      )
    ).mkString("\n")

  end saveStatement

end CdpJourneyDefs
