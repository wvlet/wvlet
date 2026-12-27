package wvlet.lang.compiler

import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.*
import wvlet.lang.stdlib.StdLibNames
import wvlet.uni.test.UniTest

class StdLibNamesTest extends UniTest:

  private def compiled(unit: CompilationUnit): Context =
    val global = Context.testGlobalContext(".")
    analyzer
      .SymbolLabeler
      .run(ParserPhase.run(unit, global.getContextOf(unit)), global.getContextOf(unit))
    global.getContextOf(unit)

  test("should have the names that the parser finds in each file") {
    val names = StdLibNames.namesOfFiles.toMap
    val units = CompilationUnit.stdLib
    names.keySet shouldBe units.map(_.relativeFilePath).toSet
    units.foreach { u =>
      compiled(u)
      // Neither packages nor the queries in models
      val found =
        u.knownSymbols
          .filter(s =>
            s.isTypeSymbol || s.symbolInfo.isInstanceOf[MethodSymbolInfo | ModelSymbolInfo]
          )
          .map(_.name.name)
          .toSet
      names(u.relativeFilePath).split(' ').toSet shouldBe found
    }
  }

  test("should list the files with models") {
    val found =
      CompilationUnit
        .stdLib
        .filter { u =>
          var hasModel = false
          ParserPhase
            .parseOnly(u)
            .traverse { case _: ModelDef =>
              hasModel = true
            }
          hasModel
        }
        .map(_.relativeFilePath)
        .toSet
    StdLibNames.filesWithModels shouldBe found
  }

end StdLibNamesTest
