import java.util.concurrent.atomic.AtomicInteger

import example.LiveMetrics
import io.gatling.core.Predef._
import io.gatling.http.Predef._

import scala.concurrent.duration._

class MetricsSmoke extends Simulation {
  private val baseUrl = sys.env("SMOKE_BASE_URL")
  private val escapedName = "first \\ path,= проба"
  private val completed = new AtomicInteger()
  private val skipped = new AtomicInteger()

  private def request(name: String, path: String) =
    LiveMetrics.http(name, http(name).get(path).check(status.is(200)))

  private val tail = exec { session =>
    skipped.incrementAndGet()
    session
  }

  private def observe(expectedFailed: Boolean) = exec { session =>
    if (session.isFailed == expectedFailed) completed.incrementAndGet()
    session
  }

  private val success = scenario("success").exec(LiveMetrics.transaction("Whole", includePauses = true)(
    request(escapedName, "/ok").pause(120.millis).exec(request("second", "/ok"))
  )).exec(observe(false))

  private val fail = scenario("failure").exec(LiveMetrics.transaction("Failed", stopOnFailure = true)(
    request("first", "/ok").exec(request("second", "/bad")).exec(tail)
  )).exec(observe(true)).exitHereIfFailed.exec(tail)

  private val continueAfterFailure = scenario("continue after failure").exec(LiveMetrics.transaction("Continue")(
    request("first", "/bad").exec(request("second", "/ok"))
  )).exec(observe(true))

  private val nested = scenario("nested").exec(http("Warm-up local").get("/ok")).exec(LiveMetrics.transaction("Outer", includePauses = false)(
    request("outer", "/ok").exec(LiveMetrics.transaction("Inner/~", includePauses = true)(
      pause(500.millis).exec(request("inner", "/ok"))
    ))
  )).exec(observe(false))

  private val previous = scenario("previous").exec(_.markAsFailed).exec(LiveMetrics.transaction("Independent")(
    request("success", "/ok")
  )).exec(observe(true))

  private val early = scenario("early").exec(LiveMetrics.transaction("Early")(
    request("before exit", "/ok").exitHere
  )).exec(tail)

  private val nestedFailure = scenario("nested failure").exec(LiveMetrics.transaction("Outer", stopOnFailure = true)(
    LiveMetrics.transaction("Inner", stopOnFailure = true)(request("fail", "/bad").exec(tail)).exec(tail)
  )).exec(observe(true))

  private val overflow = scenario("overflow").exec(http("Local target").get("/ok")).repeat(200)(
    exec { session =>
      val started = System.nanoTime()
      LiveMetrics.complete(session, "http", "request", "smoke synthetic result", started, failed = false)
    }
  )

  before { LiveMetrics.start() }

  private val mode = sys.env.getOrElse("SMOKE_MODE", "all")
  private val scenarios = if (mode == "overflow") List(overflow)
    else List(success, fail, continueAfterFailure, nested, previous, early, nestedFailure)

  setUp(scenarios.map(_.inject(atOnceUsers(1))))
    .protocols(http.baseUrl(baseUrl).disableCaching)

  after {
    LiveMetrics.close()
    val expected = if (mode == "overflow") 0 else 6
    require(completed.get() == expected && skipped.get() == 0,
      s"Unexpected scenario outcome completed=${completed.get()} skipped=${skipped.get()}")
    println(s"Smoke completed=${completed.get()} skipped=${skipped.get()}")
  }
}
