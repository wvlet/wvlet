package wvlet.lang.model.plan

import wvlet.lang.access.Grantee
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.Span
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.QualifiedName

sealed trait Command extends TopLevelStatement with LeafPlan:
  override def relationType: RelationType  = EmptyRelationType
  override def category: StatementCategory = StatementCategory.Utility

// EXPLAIN options for Trino syntax support
sealed trait ExplainOption

case class ExplainFormat(format: String)    extends ExplainOption
case class ExplainType(explainType: String) extends ExplainOption

case class ShowQuery(name: NameExpr, span: Span)     extends Command
case class ExecuteExpr(expr: Expression, span: Span) extends Command
case class ExplainPlan(
    child: LogicalPlan,
    options: List[ExplainOption] = Nil,
    analyze: Boolean = false,
    verbose: Boolean = false,
    span: Span
) extends Command:
  // Resolved and checked as the query it explains, which `explain analyze` runs
  override def children: List[LogicalPlan] = List(child)

/**
  * `use <name>` (a shorthand resolved at execution time) or `use schema <name>` (`explicit`, always
  * a schema)
  */
case class UseSchema(schema: QualifiedName, span: Span, explicit: Boolean = false) extends Command

/**
  * `use database <name>`: make a database imported with `import database '<path>' as <name>` the
  * current one, or with the connector's own catalog name, return to the connector's database
  */
case class UseDatabase(name: NameExpr, span: Span) extends Command

/**
  * `use device auto|local|cluster`: choose where later queries run on a server with a cluster.
  * `use device gpu` or `use device cpu`: run later queries on the wvlet engine with or without GPU
  */
case class UseDevice(device: NameExpr, span: Span) extends Command

/**
  * Explicit `use connector <name>` form: switch the active connector (execution engine and default
  * namespace) to a connector defined in the current profile
  */
case class UseConnector(connector: QualifiedName, span: Span) extends Command
case class DescribeInput(name: NameExpr, span: Span)          extends Command
case class DescribeOutput(name: NameExpr, span: Span)         extends Command

/**
  * `grant` or `revoke` of privileges on an object to a grantee, run by the runner against the
  * access policy and never sent to a backend
  */
sealed trait PrivilegeCommand extends Command:
  def privileges: List[Privilege]

  /** `catalog`, `schema`, `table`, or `connection` (`database` is read as `catalog`) */
  def objectKind: String
  def objectName: NameExpr
  def grantee: Grantee

  /** The object, qualified by the access check; the runner grants on exactly what it checked */
  def target: Option[SecurableObject]

/** `grant <privileges> on <kind> <name> to (user|group|org) <name>` */
case class GrantPrivileges(
    privileges: List[Privilege],
    objectKind: String,
    objectName: NameExpr,
    grantee: Grantee,
    span: Span,
    target: Option[SecurableObject] = None
) extends PrivilegeCommand

/** `revoke <privileges> on <kind> <name> from (user|group|org) <name>` */
case class RevokePrivileges(
    privileges: List[Privilege],
    objectKind: String,
    objectName: NameExpr,
    grantee: Grantee,
    span: Span,
    target: Option[SecurableObject] = None
) extends PrivilegeCommand
