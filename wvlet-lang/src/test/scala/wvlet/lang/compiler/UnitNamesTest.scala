package wvlet.lang.compiler

import wvlet.uni.test.UniTest

class UnitNamesTest extends UniTest:
  private def unit(text: String) = CompilationUnit.fromWvletString(text)

  private val remote  = unit("model `Daily Sales` = {\n  from 'https://h/x.parquet'\n}")
  private val through = unit("model weekly = {\n  from `daily sales`\n}")
  private val other   = unit("-- see https://h/doc\nmodel other = { from 't.parquet' }")
  private val all     = List(remote, through, other)

  test("find the units that read a remote file, directly or through another unit") {
    UnitNames.readingRemoteFiles(all) shouldBe Set(remote, through)
    UnitNames.readingRemoteFiles(List(through, other)) shouldBe Set.empty
  }

  test("find the units that a query may use") {
    def reached(q: String) = UnitNames.reachedFrom(unit(q), all)
    reached("from weekly").intersect(all.toSet) shouldBe Set(remote, through)
    reached("from other").intersect(all.toSet) shouldBe Set(other)
    reached("from [[1]] as t(x)").intersect(all.toSet) shouldBe Set.empty
  }

  test("find a file by its name") {
    val f = UnitNames.of("daily_report.wv", "from 's3://b/x.parquet'")
    UnitNames.of("", "from 'dir/daily_report.wv'").mayUse(f) shouldBe true
    UnitNames.of("", "from daily").mayUse(f) shouldBe false
  }

end UnitNamesTest
