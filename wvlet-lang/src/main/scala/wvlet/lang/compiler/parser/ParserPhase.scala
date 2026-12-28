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
package wvlet.lang.compiler.parser

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Phase
import wvlet.lang.compiler.SourceFile
import wvlet.lang.model.expr.MarkdownPlan
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.PackageDef
import wvlet.uni.log.LogSupport

/**
  * Parse *.wv files and create untyped plans
  */
object ParserPhase extends Phase("parser") with LogSupport:

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    if unit.keepsIntactStatements then
      val parsed = parseIntact(unit)
      unit.syntaxErrors = parsed.syntaxErrors
      unit.unresolvedPlan = parsed.plan
    else
      unit.unresolvedPlan = parse(unit, context)
    unit

  def parse(compileUnit: CompilationUnit, ctx: Context): LogicalPlan =
    debug(s"Parsing ${compileUnit.sourceFile}")

    val plan = parseOnly(compileUnit, ctx.isContextCompilationUnit)
    debug(
      compileUnit
        .sourceFile
        .hideSecrets(
          s"[parsed tree for ${compileUnit.sourceFile}:\n${plan.pp}\n${compileUnit
              .sourceFile
              .getContentAsString}"
        )
    )
    plan

  // An editor shows more, but not thousands for a file in another language
  private val maxErrorsInEditor = 100

  /**
    * Read the statements without a syntax error, for editors, whose text is often half-written. Its
    * plan must not run: it lacks the statements with errors. To run or convert a text, or to find
    * whether it is valid, use [[parseOnly]]
    */
  def parseIntact(unit: CompilationUnit): ParsedText = parseText(
    unit,
    isContextUnit = true,
    maxErrorsInEditor
  )

  /**
    * Just parse the given CompilationUnit and return an unresolved LogicalPlan. Fails if the text
    * has a syntax error, with the first few errors in the message
    * @param compilationUnit
    * @param isContextUnit
    * @return
    */
  def parseOnly(compilationUnit: CompilationUnit, isContextUnit: Boolean = true): LogicalPlan =
    parseText(compilationUnit, isContextUnit, ParsedText.maxErrorsInMessage).planOrThrow

  private def parseText(unit: CompilationUnit, isContextUnit: Boolean, maxErrors: Int): ParsedText =
    if unit.sourceFile.isSQL then
      SqlParser(unit, isContextUnit).parse(maxErrors)
    else if unit.sourceFile.isMarkdown then
      val doc = MarkdownParser(unit).parse()
      // Wrap MarkdownDocument (Expression) in MarkdownPlan (LogicalPlan)
      ParsedText(MarkdownPlan(doc, doc.span), Nil)
    else if unit.sourceFile.isWv then
      WvletParser(unit, isContextUnit).parse(maxErrors)
    else
      ParsedText(LogicalPlan.empty, Nil)

end ParserPhase
