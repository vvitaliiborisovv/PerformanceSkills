import io.gatling.core.Predef._
import io.gatling.http.Predef._

// jmx[1] = "Проверка связи"
class Minimal extends Simulation {
  private val host = sys.props.getOrElse("host", "example.invalid")
  private val port = sys.props.getOrElse("port", "443")
  private val protocol = http.baseUrl(s"https://$host:$port").disableCaching.disableFollowRedirect.disableWarmUp

  private val read = scenario("01 · Чтение")
    .group("A · Поиск") {
      exec(
        http("Получить ID").get("/lookup")
          // jmx[1.1.1.1.1] = "Сохранить ID"
          .check(jsonPath("$.id").withDefault("missing").saveAs("id"))
          // jmx[1.1.1.1.2] = "Код 200"
          .check(status.is(200))
      ).exitHereIfFailed
        .exec(
          http("Открыть запись").get("/records/#{id}")
            // jmx[1.1.1.2.1] = "Код 200"
            .check(status.is(200))
        ).exitHereIfFailed
    }

  setUp(read.inject(atOnceUsers(1))).protocols(protocol)
}
