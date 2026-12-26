package example

import io.gatling.commons.stats.{KO, OK}
import io.gatling.core.action.Action
import io.gatling.core.action.builder.ActionBuilder
import io.gatling.core.session.Session
import io.gatling.core.structure.ScenarioContext
import java.util.concurrent.{ArrayBlockingQueue, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/** Gatling 3.16.0. Один исполнитель на запуск, тайм-ауты задаёт сам клиент. */
object ClientAction {
  private val workers = new ThreadPoolExecutor(4, 4, 0L, TimeUnit.MILLISECONDS,
    new ArrayBlockingQueue[Runnable](64), (r: Runnable) => {
      val thread = new Thread(r, "protocol-worker")
      thread.setDaemon(true)
      thread
    }, new ThreadPoolExecutor.AbortPolicy)

  type Finish = Try[Session] => Unit

  def apply(label: String, protocol: String, operation: String)
           (start: (Session, Finish) => Unit): ActionBuilder = new ActionBuilder {
    override def build(ctx: ScenarioContext, next: Action): Action = new Action {
      override val name: String = label
      override def execute(session: Session): Unit = {
        val clock = ctx.coreComponents.clock
        val begin = clock.nowMillis
        val nanos = System.nanoTime()
        val done = new AtomicBoolean(false)
        val finish: Finish = result => if (done.compareAndSet(false, true)) {
          val end = clock.nowMillis
          // Не записывать тело сообщения и текст исключения в отчёт.
          val error = result.failed.toOption.map(_.getClass.getSimpleName)
          val failed = result.isFailure
          ctx.coreComponents.statsEngine.logResponse(session.scenario, session.groups, label,
            begin, end, if (failed) KO else OK, None, error)
          val updated = result.getOrElse(session)
          next ! LiveMetrics.complete(updated, protocol, operation, label, nanos, failed)
        }
        def attempt(body: => Unit): Unit = try body catch {
          case e: InterruptedException => finish(Failure(e)); Thread.currentThread.interrupt()
          case NonFatal(e) => finish(Failure(e))
        }
        attempt(workers.execute(() => attempt(start(session, finish))))
      }
    }
  }

  def blocking(label: String, protocol: String, operation: String)
              (run: Session => Session): ActionBuilder =
    apply(label, protocol, operation)((session, finish) => finish(Success(run(session))))

  def close(): Unit = {
    workers.shutdown()
    if (!workers.awaitTermination(10, TimeUnit.SECONDS)) {
      workers.shutdownNow()
      System.err.println("ClientAction: остались незавершённые операции")
    }
  }
}
