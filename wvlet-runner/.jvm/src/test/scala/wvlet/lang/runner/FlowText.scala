package wvlet.lang.runner

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.plan.FlowDef

/** The flows of a compiled text in the order of the text, and the context to run them in */
case class FlowText(unit: CompilationUnit, flows: List[FlowDef], context: Context):
  /** The first flow */
  def flow: FlowDef = flows
    .headOption
    .getOrElse(throw IllegalStateException("No flow in the compiled text"))

  /** The flows by name */
  def byName: Map[String, FlowDef] = flows.map(f => f.name.name -> f).toMap

object FlowText:
  /** Compiles a text with a compiler that no other text shares, unless one is given */
  def compile(
      wv: String,
      compiler: Compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
  ): FlowText =
    val unit   = CompilationUnit.fromWvletString(wv)
    val result = compiler.compileSingleUnit(unit)
    val flows  = List.newBuilder[FlowDef]
    unit
      .resolvedPlan
      .traverse { case f: FlowDef =>
        flows += f
      }
    FlowText(
      unit,
      flows.result(),
      result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    )

  /** The first flow of a text, and the context to run it in */
  def compileFlow(wv: String): (FlowDef, Context) =
    val t = compile(wv)
    (t.flow, t.context)

end FlowText
