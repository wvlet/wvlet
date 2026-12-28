package wvlet.lang.api.v1.query

/**
  * What the runs of a repeated query have in common: a hash of its plan without literals, or of the
  * name of a flow stage. It is made for one owner and profile, and tells no text of the query
  *
  * @param version
  *   The version of the rules that made `hash`. Templates of different versions are never equal
  */
case class QueryTemplate(version: Int, hash: String):
  override def toString: String = s"${version}:${hash}"

/**
  * The numbers of a query's plan that tell how much work it is. The engine tells the last two,
  * which are None when they aren't known
  *
  * @param scans
  *   Reads of tables, files, and other sources. A query that several parts read counts once
  * @param inputBytes
  *   The bytes read after skipping partitions and row groups
  * @param inputRows
  *   The estimated rows of the tables read
  */
case class PlanFeatures(
    scans: Int = 0,
    joins: Int = 0,
    aggregates: Int = 0,
    sorts: Int = 0,
    windows: Int = 0,
    inputBytes: Option[Long] = None,
    inputRows: Option[Long] = None
):
  def withInputBytes(n: Long): PlanFeatures = copy(inputBytes = Some(n))
  def noInputBytes(): PlanFeatures          = copy(inputBytes = None)
  def withInputRows(n: Long): PlanFeatures  = copy(inputRows = Some(n))
  def noInputRows(): PlanFeatures           = copy(inputRows = None)

/**
  * Whose runs share a template: the user who runs the query, and the profile it runs with
  *
  * @param owner
  *   Tells two users apart who may not see each other's queries, so it isn't always a user's name
  */
case class TemplateScope(owner: String, profile: String)
