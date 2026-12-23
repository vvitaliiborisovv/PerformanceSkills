package example

import java.net.{URI, URLEncoder}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import java.util.concurrent.{ArrayBlockingQueue, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicLong, LongAdder}
import scala.util.control.NonFatal
import io.gatling.core.Predef._
import io.gatling.core.structure.ChainBuilder
import io.gatling.http.request.builder.HttpRequestBuilder

/** Один экземпляр на запуск JVM. Отправка только из фонового потока. */
object LiveMetrics {
  private def config(key: String): String =
    sys.env.get(key).filter(_.nonEmpty).getOrElse(sys.error(s"Не задано $key"))

  private def tag(value: String): String = {
    require(value.nonEmpty && !value.exists(_.isControl), "Недопустимая метка InfluxDB")
    value.replace("\\", "\\\\").replace(" ", "\\ ").replace(",", "\\,").replace("=", "\\=")
  }
  private def param(key: String): String = URLEncoder.encode(config(key), UTF_8)
  private val base = URI.create(config("INFLUX_URL"))
  require(base.getScheme == "https" && base.getHost != null && base.getUserInfo == null &&
    base.getQuery == null && base.getFragment == null, "Требуется базовый HTTPS URL без учётных данных")
  private val endpoint = URI.create(base.toString.stripSuffix("/") +
    "/api/v2/write?org=" + param("INFLUX_ORG") + "&bucket=" + param("INFLUX_BUCKET") + "&precision=ns")
  private val token = config("INFLUX_TOKEN")
  private val prefix = "gatling_live,run=" + tag(config("RUN_ID")) + ",source=" + tag(config("GENERATOR_ID"))
  private val queue = new ArrayBlockingQueue[String](8192)
  private val seen, sent, dropped = new LongAdder
  private val stamp = new AtomicLong()
  private val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()
  @volatile private var stopping = false
  private val worker = Executors.newSingleThreadExecutor(r => {
    val thread = new Thread(r, "influx-metrics")
    thread.setDaemon(true)
    thread
  })

  private def flush(): Unit = {
    val batch = new java.util.ArrayList[String](500)
    queue.drainTo(batch, 500)
    if (batch.isEmpty) return
    var delivered = false
    try {
      val req = HttpRequest.newBuilder(endpoint).timeout(Duration.ofSeconds(3))
        .header("Authorization", "Token " + token).header("Content-Type", "text/plain; charset=utf-8")
        .POST(HttpRequest.BodyPublishers.ofString(String.join("\n", batch))).build()
      val code = client.send(req, HttpResponse.BodyHandlers.discarding()).statusCode()
      delivered = code == 204
      if (!delivered) System.err.println(s"InfluxDB HTTP $code")
    } catch {
      case NonFatal(e) => System.err.println("InfluxDB " + e.getClass.getSimpleName)
    } finally {
      if (delivered) sent.add(batch.size().toLong) else dropped.add(batch.size().toLong)
    }
  }

  worker.execute(new Runnable {
    override def run(): Unit = {
      try {
        while (!stopping || !queue.isEmpty) {
          if (!stopping && queue.size() < 500) TimeUnit.MILLISECONDS.sleep(250)
          flush()
        }
      } catch {
        case _: InterruptedException => Thread.currentThread().interrupt()
      }
    }
  })

  // Зарезервированы два ключа Session. Использовать для последовательных запросов.
  private val start = "__lm_start_ns"
  private val previous = "__lm_failed"
  def instrument(scenario: String, transaction: String, request: String, builder: HttpRequestBuilder): ChainBuilder = {
    val labels = prefix + ",scenario=" + tag(scenario) + ",transaction=" + tag(transaction) + ",request=" + tag(request)
    exec { session =>
      session.set(previous, session.isFailed).markAsSucceeded.set(start, System.nanoTime())
    }.exec(builder).exec { session =>
      val ms = (System.nanoTime() - session(start).as[Long]) / 1000000.0
      val failed = if (session.isFailed) 1 else 0
      val now = System.currentTimeMillis() * 1000000L
      val ns = stamp.updateAndGet(last => math.max(last + 1L, now))
      seen.increment()
      if (!queue.offer(s"$labels requests=1i,error=${failed}i,duration_ms=$ms $ns")) dropped.increment()
      val result = if (session(previous).as[Boolean]) session.markAsFailed else session
      result.remove(start).remove(previous)
    }
  }

  def close(): Unit = {
    stopping = true
    worker.shutdown()
    if (!worker.awaitTermination(8, TimeUnit.SECONDS)) {
      worker.shutdownNow()
      worker.awaitTermination(1, TimeUnit.SECONDS)
    }
    val pending = seen.sum() - sent.sum() - dropped.sum()
    println(s"LiveMetrics seen=${seen.sum()} sent=${sent.sum()} dropped=${dropped.sum()} pending=$pending")
  }
}
