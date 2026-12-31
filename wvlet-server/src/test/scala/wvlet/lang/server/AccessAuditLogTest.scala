package wvlet.lang.server

import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.v1.access.AccessApi.AuditEvent
import wvlet.lang.api.v1.access.AccessApi.AuditEventListRequest
import wvlet.lang.server.state.AuditSink
import wvlet.uni.test.UniTest

import java.nio.file.Files

class AccessAuditLogTest extends UniTest:

  test("should archive the events that the local file can't take") {
    var archived = List.empty[AuditEvent]
    val archive  =
      new AuditSink:
        override def start(limit: Int): Seq[AuditEvent]              = Nil
        override def add(event: AuditEvent, isUrgent: Boolean): Unit = archived = event :: archived
        override def close(): Unit                                   = ()
    // No folder can be made where a file is
    val file = Files.createTempFile("audit", ".txt")
    val log  = AccessAuditLog(Some(s"${file}/log"), archive = Some(archive))
    try
      log.start()
      log.decided(Principal("alice"), SecurableObject.org("acme"), Privilege.run_job, false)
      archived.map(e => (e.user, e.objectName, e.allowed)) shouldBe List(("alice", "acme", false))
      log.list(AuditEventListRequest(), _ => true).events shouldBe archived
    finally
      log.close()
      Files.delete(file)
  }

end AccessAuditLogTest
