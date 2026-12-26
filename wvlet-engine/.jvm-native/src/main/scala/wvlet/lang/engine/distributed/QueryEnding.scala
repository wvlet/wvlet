package wvlet.lang.engine.distributed

/** Ends a durable query in the store, for the coordinator that runs it as `epoch` */
private[distributed] final class QueryEnding(journal: QueryJournal, epoch: Int):
  @volatile
  private var ended = false

  /** End the query; false if another coordinator took it over */
  def end(): Boolean = synchronized {
    ended ||= journal.claimEnd(epoch)
    ended
  }

  def isReplaced: Boolean = !ended && journal.isReplaced(epoch)

end QueryEnding
