package wvlet.lang.runner.access

import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.TableRows

/** The rows of every statement as text, or the first error */
private[access] def rowsOf(r: QueryResult): Seq[String] =
  r.getError.foreach(throw _)
  r.flatten
    .collect { case t: TableRows =>
      t.rows.map(_.values.mkString(","))
    }
    .flatten

/** The rows of the last statement that returned any, or the first error */
private[access] def lastRowsOf(r: QueryResult): Seq[Seq[Any]] =
  r.getError.foreach(throw _)
  r.lastTableRows.map(_.rows.map(_.values.toSeq)).getOrElse(Nil)
