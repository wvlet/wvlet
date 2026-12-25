package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.WvletProject
import wvlet.uni.io.IO
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions

/**
  * `wvlet init <folder>`: writes a small project that builds as is, with no profile and no network
  */
object WvletInitCommand:

  /** Write the project into a new or empty folder, and return what to tell the user */
  def init(folder: String): String =
    val dir = folder.stripSuffix("/")
    if dir.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("Give a new folder: wvlet init <folder>")
    if SourceIO.existsFile(dir) then
      if !SourceIO.isDirectory(dir) then
        throw StatusCode.INVALID_ARGUMENT.newException(s"${dir} is a file: choose a new folder")
      if hasFiles(dir) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"${dir} is not empty: choose a new or empty folder")
    val files = projectFiles(projectName(dir))
    files.foreach((path, content) => SourceIO.writeString(s"${dir}/${path}", content))
    val enter =
      if dir == "." then
        ""
      else
        s"  cd ${quoted(dir)}\n"
    s"""Created a project in ${dir}:
       |${files.map((path, _) => s"  ${path}").mkString("\n")}
       |
       |Next:
       |${enter}  wvlet build
       |  wvlet run "from daily_revenue"""".stripMargin

  // Hidden files count, such as a .gitignore. Only `git init` may come first
  private def hasFiles(dir: String): Boolean = IO
    .list(IOPath.parse(dir), ListOptions.default.withIncludeHidden(true))
    .exists(_.fileName != ".git")

  /** The folder's name as a project name, which has only letters, digits, and `_` */
  private[cli] def projectName(folder: String): String =
    val name = IOPath.parse(SourceIO.absolutePath(folder)).fileName.replaceAll("[^A-Za-z0-9_]", "_")
    if WvletProject.isValidName(name) then
      name
    else
      s"_${name}"

  // Double quotes work in cmd.exe too
  private def quoted(path: String): String =
    if path.matches("[A-Za-z0-9_./~-]+") then
      path
    else
      s"\"${path}\""

  private def projectFiles(name: String): Seq[(String, String)] = Seq(
    WvletProject.ManifestFileName -> s"""{
         |  "name": "${name}"
         |}
         |""".stripMargin,
    "data/orders.csv" -> """id,customer,status,ordered_at,amount
        |1,Ann,completed,2026-01-05 09:12:00,120.50
        |2,Bob,completed,2026-01-05 17:40:00,35.00
        |3,Ann,Cancelled,2026-01-06 08:05:00,80.00
        |4,Cy,shipped,2026-01-06 11:30:00,64.25
        |5,Bob,completed,2026-01-07 13:22:00,18.90
        |6,Dee,placed,2026-01-07 19:48:00,210.00
        |""".stripMargin,
    "models/staging/stg_orders.wv" -> """type order_key = {
        |  order_id: int primary key
        |}
        |
        |---
        |One row per order, with clean names and values
        |---
        |model stg_orders extends order_key with { materialized: 'table' } = {
        |  from 'data/orders.csv'
        |  select
        |    id as order_id,
        |    customer,
        |    status.lower as status,
        |    ordered_at::date as ordered_on,
        |    amount::decimal[10,2] as amount
        |}
        |""".stripMargin,
    "models/marts/daily_revenue.wv" -> """type day_key = {
        |  ordered_on: date primary key
        |}
        |
        |---
        |The orders and the revenue of each day, without cancelled orders
        |---
        |model daily_revenue extends day_key with { materialized: 'table' } = {
        |  from stg_orders
        |  where status != 'cancelled'
        |  group by ordered_on
        |  agg _.count as orders, amount.sum as revenue
        |}
        |""".stripMargin,
    "tests/orders.wv" -> """-- The build fails when this query returns a row
        |from stg_orders
        |where status not in ('placed', 'shipped', 'completed', 'cancelled')
        |test _.size should be 0
        |""".stripMargin,
    ".gitignore" -> "target/\n",
    "README.md"  ->
      s"""# ${name}
         |
         |A [Wvlet](https://wvlet.org) project.
         |
         |- `data/orders.csv`: the raw data
         |- `models/staging/stg_orders.wv`: one clean row per order
         |- `models/marts/daily_revenue.wv`: the revenue of each day
         |- `tests/orders.wv`: a data test
         |
         |```bash
         |wvlet build                      # build the models and test their rows
         |wvlet run "from daily_revenue"   # show the rows of a model
         |wvlet build -s stg_orders+       # build a model and the models that read it
         |wvlet build --dry-run            # show what an edit changes, without building
         |```
         |
         |`wvlet build` writes the tables to `target/`. To add a model, write a `.wv` file in `models/`.
         |See https://wvlet.org/wvlet/docs/syntax/model-pipelines
         |""".stripMargin
  )

end WvletInitCommand
