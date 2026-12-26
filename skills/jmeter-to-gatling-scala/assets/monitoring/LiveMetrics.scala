package io.gatling.core.monitoring {
  import io.gatling.core.action.builder.{ActionBuilder, SessionHookBuilder}
  import io.gatling.core.session.Expression
  import io.gatling.core.Predef.Session

  // A completion hook must run before a failed action takes Gatling's exitBlockOnFail branch.
  object CompletionHook {
    def apply(body: Expression[Session]): ActionBuilder = new SessionHookBuilder(body, exitable = false)
  }
}

package example {
  import java.net.{URI, URLEncoder}
  import java.net.http.{HttpClient, HttpRequest, HttpResponse}
  import java.nio.charset.StandardCharsets.UTF_8
  import java.time.Duration
  import java.util.concurrent.{ArrayBlockingQueue, Executors, TimeUnit}
  import java.util.concurrent.atomic.{AtomicLong, LongAdder}

  import io.gatling.commons.stats.{KO, OK}
  import io.gatling.commons.validation.Success
  import io.gatling.core.Predef._
  import io.gatling.core.monitoring.CompletionHook
  import io.gatling.core.session.GroupBlock
  import io.gatling.core.structure.ChainBuilder
  import io.gatling.http.request.builder.HttpRequestBuilder

  import scala.util.control.NonFatal

  object LiveMetrics {
    private val enabled = sys.env.get("LIVE_METRICS").contains("true")
    private lazy val writer = if (enabled) Some(new InfluxWriter) else None
    private val requestKey = "gatling.private.live-metrics.request"
    private val transactionKey = "gatling.private.live-metrics.transactions"

    private case class Request(started: Long, previousBaseFailed: Boolean)
    private case class Transaction(
        name: String,
        groups: List[String],
        started: Long,
        previousBaseFailed: Boolean,
        previousOnExit: Session => Unit,
        includePauses: Boolean
    )

    def start(): Unit = writer.foreach(_ => ())
    def close(): Unit = writer.foreach(_.close())

    private def transactions(session: Session): List[Transaction] =
      session(transactionKey).asOption[List[Transaction]].getOrElse(Nil)

    private def record(
        kind: String,
        protocol: String,
        operation: String,
        scenario: String,
        groups: List[String],
        name: String,
        durationMs: Double,
        failed: Boolean
    ): Unit = writer.foreach(_.record(kind, protocol, operation, scenario, groups, name, durationMs, failed))

    // For native protocol results with a measured result and group timings owned by Gatling.
    private[example] def nativeOperation(
        protocol: String,
        operation: String,
        scenario: String,
        groups: List[String],
        name: String,
        durationMs: Double,
        failed: Boolean
    ): Unit = record("operation", protocol, operation, scenario, groups, name, durationMs, failed)

    // Call once at the completion of a custom client operation and pass the returned Session onward.
    def complete(
        session: Session,
        protocol: String,
        operation: String,
        name: String,
        startedNanos: Long,
        failed: Boolean,
        finishedNanos: Long = System.nanoTime()
    ): Session = {
      val elapsed = finishedNanos - startedNanos
      nativeOperation(protocol, operation, session.scenario, session.groups, name, elapsed / 1000000.0, failed)
      val timed = session.logGroupRequestTimings(0L, elapsed / 1000000L)
      if (failed) timed.markAsFailed else timed
    }

    // Exactly one sequential Gatling request. The finish hook is deliberately non-exitable.
    def http(name: String, builder: HttpRequestBuilder): ChainBuilder =
      exec { session =>
        session.copy(baseStatus = OK).set(requestKey, Request(System.nanoTime(), session.baseStatus == KO))
      }.exec(builder).exec(CompletionHook { session =>
        val request = session(requestKey).as[Request]
        nativeOperation("http", "request", session.scenario, session.groups, name,
          (System.nanoTime() - request.started) / 1000000.0, session.isFailed)
        val restored = if (request.previousBaseFailed) session.copy(baseStatus = KO) else session
        Success(restored.remove(requestKey))
      })

    private def publishTransaction(session: Session, frame: Transaction, aborted: Boolean): Unit = {
      val group = session.blockStack.collectFirst { case block: GroupBlock if block.groups == frame.groups => block }
      val durationMs = if (frame.includePauses) (System.nanoTime() - frame.started) / 1000000.0
        else group.fold(0.0)(_.cumulatedResponseTime.toDouble)
      val failed = aborted || group.exists(_.status == KO) || session.isFailed
      record("transaction", "transaction", "group", session.scenario, frame.groups, frame.name, durationMs, failed)
    }

    def transaction(name: String, includePauses: Boolean = true, stopOnFailure: Boolean = false)(body: ChainBuilder): ChainBuilder = {
      val steps = if (stopOnFailure) exitBlockOnFail(body) else body
      group(name)(
        exec { session =>
          val frame = Transaction(name, session.groups, System.nanoTime(), session.baseStatus == KO, session.onExit, includePauses)
          session.copy(baseStatus = OK, onExit = stopped => {
            publishTransaction(stopped, frame, aborted = true)
            val restored = if (frame.previousBaseFailed) stopped.copy(baseStatus = KO) else stopped
            frame.previousOnExit(restored)
          }).set(transactionKey, frame :: transactions(session))
        }.exec(steps).exec(CompletionHook { session =>
          val frame :: parent = transactions(session): @unchecked
          publishTransaction(session, frame, aborted = false)
          val restored = if (frame.previousBaseFailed) KO else session.baseStatus
          val updated = session.copy(baseStatus = restored, onExit = frame.previousOnExit)
          Success(if (parent.isEmpty) updated.remove(transactionKey) else updated.set(transactionKey, parent))
        })
      )
    }

    private final class InfluxWriter {
      private def config(key: String): String =
        sys.env.get(key).filter(_.nonEmpty).getOrElse(sys.error(s"Не задано $key"))

      private def tag(value: String): String = {
        require(value.nonEmpty && !value.endsWith("\\") && !value.exists(_.isControl), "Недопустимая метка InfluxDB")
        value.replace(" ", "\\ ").replace(",", "\\,").replace("=", "\\=")
      }

      private def transactionPath(groups: List[String]): String =
        if (groups.isEmpty) "-" else groups.map(_.replace("~", "~0").replace("/", "~1")).mkString("/", "/", "")

      private def positiveEnv(name: String, default: Int): Int =
        sys.env.get(name).fold(default)(_.toIntOption.filter(_ > 0).getOrElse(sys.error(s"Недопустимо $name")))

      private def param(key: String): String = URLEncoder.encode(config(key), UTF_8)

      // URI syntax failures may include the source value. Keep credentials and configuration out of diagnostics.
      private val base = try URI.create(config("INFLUX_URL")) catch {
        case _: IllegalArgumentException => sys.error("Некорректный INFLUX_URL")
      }
      require("https".equalsIgnoreCase(base.getScheme) && base.getHost != null && base.getUserInfo == null &&
        base.getQuery == null && base.getFragment == null, "Требуется базовый HTTPS URL без учётных данных")
      private val endpoint = URI.create(base.toString.stripSuffix("/") +
        "/api/v2/write?org=" + param("INFLUX_ORG") + "&bucket=" + param("INFLUX_BUCKET") + "&precision=ns")
      private val token = config("INFLUX_TOKEN")
      require(!token.exists(_.isControl), "Недопустимый INFLUX_TOKEN")
      private val prefix = "gatling_live,run=" + tag(config("RUN_ID")) + ",source=" + tag(config("GENERATOR_ID"))
      private val queue = new ArrayBlockingQueue[String](positiveEnv("INFLUX_QUEUE_CAPACITY", 8192))
      private val gate = new AnyRef
      private val seen, sent, rejected, overflow, invalid, abandoned = new LongAdder
      private val stamp = new AtomicLong()
      private val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2))
        .followRedirects(HttpClient.Redirect.NEVER).build()
      @volatile private var stopping = false
      private val worker = Executors.newSingleThreadExecutor(r => {
        val thread = new Thread(r, "influx-metrics")
        thread.setDaemon(true)
        thread
      })

      def record(
          kind: String,
          protocol: String,
          operation: String,
          scenario: String,
          groups: List[String],
          name: String,
          durationMs: Double,
          failed: Boolean
      ): Unit = {
        val line = try {
          val now = System.currentTimeMillis() * 1000000L
          val ns = stamp.updateAndGet(last => math.max(last + 1L, now))
          val error = if (failed) 1 else 0
          Some(s"$prefix,record=${tag(kind)},protocol=${tag(protocol)},operation=${tag(operation)}," +
            s"scenario=${tag(scenario)},transaction=${tag(transactionPath(groups))},name=${tag(name)} " +
            s"count=1i,error=${error}i,duration_ms=$durationMs $ns")
        } catch {
          case _: IllegalArgumentException => None
        }
        gate.synchronized {
          seen.increment()
          line match {
            case None => invalid.increment()
            case Some(_) if stopping => abandoned.increment()
            case Some(value) if !queue.offer(value) => overflow.increment()
            case _ =>
          }
        }
      }

      private def flush(points: java.util.ArrayList[String]): Unit = {
        try {
          val request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(3))
            .header("Authorization", "Token " + token).header("Content-Type", "text/plain; charset=utf-8")
            .POST(HttpRequest.BodyPublishers.ofString(String.join("\n", points))).build()
          val code = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()
          if (code == 204) sent.add(points.size().toLong)
          else {
            rejected.add(points.size().toLong)
            System.err.println(s"LiveMetrics InfluxDB HTTP $code")
          }
        } catch {
          case interrupted: InterruptedException =>
            abandoned.add(points.size().toLong)
            throw interrupted
          case NonFatal(problem) =>
            rejected.add(points.size().toLong)
            System.err.println("LiveMetrics InfluxDB " + problem.getClass.getSimpleName)
        }
      }

      worker.execute(() => {
        val batch = new java.util.ArrayList[String](500)
        try {
          while (!stopping || !queue.isEmpty) {
            if (!stopping && queue.size() < 500) TimeUnit.MILLISECONDS.sleep(100)
            queue.drainTo(batch, 500)
            if (!batch.isEmpty) {
              flush(batch)
              batch.clear()
            }
          }
        } catch {
          case _: InterruptedException => Thread.currentThread().interrupt()
        } finally {
          gate.synchronized {
            stopping = true
            abandoned.add(queue.size().toLong)
            queue.clear()
          }
        }
      })

      def close(): Unit = {
        gate.synchronized { stopping = true }
        worker.shutdown()
        if (!worker.awaitTermination(8, TimeUnit.SECONDS)) {
          worker.shutdownNow()
          worker.awaitTermination(1, TimeUnit.SECONDS)
        }
        val dropped = rejected.sum() + overflow.sum() + invalid.sum() + abandoned.sum()
        val pending = seen.sum() - sent.sum() - dropped
        println(s"LiveMetrics seen=${seen.sum()} sent=${sent.sum()} dropped=$dropped pending=$pending " +
          s"rejected=${rejected.sum()} overflow=${overflow.sum()} invalid=${invalid.sum()} abandoned=${abandoned.sum()}")
      }
    }
  }
}
