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
package wvlet.lang.engine.exec

import wvlet.lang.skill.SkillEnv

/**
  * Runs independent tasks, concurrently on platforms with threads (JVM, Scala Native) and one at a
  * time on Scala.js. The engine's parallel operators submit work here and wait for the results on
  * the calling thread, so tasks must not themselves wait for other tasks of the same runner.
  */
trait TaskRunner:
  /** The number of tasks that run at the same time */
  def parallelism: Int

  def submit[A](task: () => A): TaskRunner.Handle[A]

  /**
    * How many tasks that wait for remote reads to submit ahead: twice `parallelism`, as for others,
    * and one for each thread that may run while they wait
    */
  def remoteWindow: Int = 2 * parallelism

  /**
    * Run a task that may itself wait for tasks of this runner (e.g. drain a plan with parallel
    * operators), on a coordinator thread outside the pool, so that pool threads never wait for pool
    * tasks. Runs the task when it is submitted, on the calling thread, where there are no threads
    */
  def coordinate[A](task: () => A): TaskRunner.Handle[A] = TaskRunner.Sequential.submit(task)

  /** How busy the runner's task threads are now, for monitoring; a snapshot, not synchronized */
  def load: TaskRunner.Load = TaskRunner.Load(threads = parallelism, busy = 0, waitingTasks = 0)

object TaskRunner extends TaskRunnerCompatImpl:

  /**
    * A snapshot of a runner's task threads.
    *
    * @param busy
    *   Threads running a task
    * @param waitingTasks
    *   Submitted tasks no thread has started yet
    */
  case class Load(threads: Int, busy: Int, waitingTasks: Int):
    def add(busy: Int, waitingTasks: Int): Load = Load(
      threads,
      this.busy + busy,
      this.waitingTasks + waitingTasks
    )

  /** A submitted task */
  trait Handle[A]:
    /** Wait for the result, rethrowing the task's exception */
    def get(): A

    /** Cancel the task if it hasn't started */
    def cancel(): Unit

  /**
    * The results of submitted tasks, in order, each dropped here once it is taken. An operator that
    * hands them out one by one calls [[stop]] when it closes, since a reader may stop early
    */
  final class Results[A](tasks: Iterable[Handle[A]]) extends Iterator[A]:
    private val left = scala.collection.mutable.Queue.from(tasks)

    def hasNext: Boolean = left.nonEmpty
    def next(): A        = left.dequeue().get()

    /** Drop the tasks that haven't started and wait for the others, whatever their outcome */
    def stop(): Unit =
      left.foreach(_.cancel())
      left.foreach { h =>
        try
          h.get()
        catch
          case _: Throwable =>
      }
      left.clear()

  end Results

  object Results:
    def empty[A]: Results[A] = Results(Nil)

  /** Runs each task when it is submitted, on the calling thread */
  object Sequential extends TaskRunner:
    def parallelism: Int = 1

    def submit[A](task: () => A): Handle[A] =
      val result: Either[Throwable, A] =
        try
          Right(task())
        catch
          case e: Throwable =>
            Left(e)
      new Handle[A]:
        def get(): A =
          result match
            case Right(v) =>
              v
            case Left(e) =>
              throw e
        def cancel(): Unit = ()

  /**
    * Run `tasks` that may each wait for tasks of `runner` (e.g. the hash join builds of one
    * pipeline) at the same time: the first on the calling thread, the others on coordinator threads
    * ([[TaskRunner.coordinate]]). A task no coordinator has started yet runs on the calling thread
    * when its turn comes, so a limit on coordinators never makes the caller wait for queued work.
    * Returns after every task has finished, raising the first failure
    */
  def runTogether(runner: TaskRunner, tasks: Seq[() => Unit]): Unit =
    if tasks.size <= 1 || runner.parallelism <= 1 then
      tasks.foreach(_())
    else
      val failed = java.util.concurrent.atomic.AtomicBoolean(false)
      val once   = tasks.map { t =>
        ComputeOnce { () =>
          try
            t()
          catch
            case e: Throwable =>
              failed.set(true)
              throw e
        }
      }
      // After a failure, tasks that haven't started never start
      val handles = once.tail.map(c => runner.coordinate(() => c.runUnless(() => failed.get())))
      var error: Throwable = null
      once.foreach { c =>
        if error == null then
          try
            c.get()
          catch
            case e: Throwable =>
              error = e
        else
          c.runUnless(() => true)
          c.awaitIfStarted()
      }
      // Queued coordinator entries of tasks run here would keep their builds alive until dequeued
      handles.foreach(_.cancel())
      if error != null then
        throw error

  /**
    * f(0), ..., f(n - 1), computed by the runner's tasks and the calling thread: a call no task has
    * started yet runs on the calling thread when its turn comes ([[ComputeOnce]]), so the caller
    * never waits for queued work. After a failure, calls not started yet never start, and this
    * returns once the started ones finish, so no task outlives it
    */
  def inParallel[A](runner: TaskRunner, n: Int)(f: Int => A): IndexedSeq[A] =
    val tasks = IndexedSeq.tabulate(n)(i => ComputeOnce(() => f(i)))
    if n <= 1 || runner.parallelism <= 1 then
      tasks.map(_.get())
    else
      val handles = tasks.tail.map(t => runner.submit(() => t.run()))
      try
        tasks.map(_.get())
      finally
        handles.foreach(_.cancel())
        tasks.foreach { t =>
          t.runUnless(() => true)
          t.awaitIfStarted()
        }

  /**
    * f(0), ..., f(n - 1), each run as a task of `runner` while the calling thread waits, as
    * `submit` then `get` on each would. After a task fails, the tasks not started yet never start,
    * and this returns once the started ones finish, raising the first failure in order: so no task
    * of a failed query runs on, and allocates, after its caller has given up on it
    */
  def runAll[A](runner: TaskRunner, n: Int)(f: Int => A): IndexedSeq[A] =
    val failed = java.util.concurrent.atomic.AtomicBoolean(false)
    val tasks  =
      IndexedSeq.tabulate(n) { i =>
        ComputeOnce { () =>
          try
            f(i)
          catch
            case e: Throwable =>
              failed.set(true)
              throw e
        }
      }
    val handles = tasks.map(t => runner.submit(() => t.runUnless(() => failed.get())))
    // runUnless keeps the task's failure in its ComputeOnce, so get() fails only for a task that the
    // runner couldn't run, e.g. for lack of heap
    var notRun: Throwable = null
    handles.foreach { h =>
      try
        h.get()
      catch
        case e: Throwable =>
          failed.set(true)
          if notRun == null then
            notRun = e
    }
    if failed.get() then
      // The first task that ran and failed; the others never started or finished
      tasks.foreach(t =>
        if t.isStarted then
          t.get()
      )
      if notRun != null then
        throw notRun
    tasks.map(_.get())

  end runAll

  /**
    * The parallelism to use: the WVLET_ENGINE_PARALLELISM environment variable or the
    * wvlet.engine.parallelism system property when set, otherwise the number of processors
    */
  def configuredParallelism(processors: Int): Int = sys
    .props
    .get("wvlet.engine.parallelism")
    .orElse(SkillEnv.get("WVLET_ENGINE_PARALLELISM"))
    .flatMap(_.trim.toIntOption)
    .getOrElse(processors)
    .max(1)

  /** The most Parquet buffers that a thread keeps between tasks, by the limits of uni's pools */
  private final val ThreadBufferBytes = 56L * 1024 * 1024

  /**
    * How many threads a pool of `parallelism` threads may add while tasks wait for remote reads
    * (`lend_remote_waits`): three times as many, whose buffers fit in an eighth of the max heap
    */
  def maxSpareThreads(parallelism: Int): Int =
    val byHeap = Runtime.getRuntime.maxMemory() / 8 / ThreadBufferBytes
    math.min(parallelism * 3L, byHeap).toInt

end TaskRunner

/** The platform's default task runner */
trait TaskRunnerCompat:
  def default: TaskRunner

  /**
    * Wait on `lock`'s monitor (held by the caller) until another thread notifies it. Scala.js has a
    * single thread, so there is never another thread to wait for
    */
  def awaitNotify(lock: AnyRef): Unit

  /**
    * Run `body`, which waits for a remote read. On a pool thread of a query with
    * `lend_remote_waits`, another thread runs a queued task meanwhile
    */
  def awaitingRemote[A](body: => A): A

  /** Whether the current thread was interrupted, clearing its interrupt flag. Never on Scala.js */
  def takeInterrupt(): Boolean

  /** Set the current thread's interrupt flag again */
  def restoreInterrupt(): Unit

  /** The CPU time the current thread has used, in nanoseconds; negative if it can't be told */
  def threadCpuNanos(): Long
