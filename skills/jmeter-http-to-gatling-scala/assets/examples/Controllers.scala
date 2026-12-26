import io.gatling.core.Predef._
import io.gatling.http.Predef._

import scala.concurrent.duration._

// jmx[1] = "План контроллеров"
// gatling.charting.useGroupDurationMetric=true selects elapsed duration for this example.
class Controllers extends Simulation {
  private val host = sys.props.getOrElse("host", "example.invalid")
  private val port = sys.props.getOrElse("port", "443")
  private val protocol = http.baseUrl(s"https://$host:$port")
    .disableCaching.disableFollowRedirect.disableWarmUp

  // jmx[1.2] = "Фрагмент · Чтение записи"
  private val readRecord = exec(
    http("Получить ID").get("/lookup")
      // jmx[1.2.1.1] = "Сохранить ID"
      .check(jsonPath("$.id").withDefault("missing").saveAs("id"))
      // jmx[1.2.1.2] = "Код 200"
      .check(status.is(200))
  )
    // jmx[1.2.2.1] = "Пауза перед записью"
    .pause(250.millis)
    .exec(
      http("Открыть запись").get("/records/#{id}")
        // jmx[1.2.2.2] = "Код 200"
        .check(status.is(200))
    )

  private val users = scenario("01 · Вызовы")
    .group("A · Чтение с замером") {
      exitBlockOnFail {
        // jmx[1.1.1.1] = "Первый вызов"
        exec(readRecord)
      }
    }
    .exitHereIfFailed
    .exitBlockOnFail {
      // jmx[1.1.2] = "Повторный вызов"
      exec(readRecord)
    }
    .exitHereIfFailed

  setUp(users.inject(atOnceUsers(1))).protocols(protocol)
}
