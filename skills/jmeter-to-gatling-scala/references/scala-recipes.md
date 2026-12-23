# Справочник конструкций Gatling Scala

Примеры рассчитаны на базовый комплект из [project-setup.md](project-setup.md). Они показывают форму DSL; имена, значения, условия и проверки рабочего сценария определяются JMX. Общие импорты:

```scala
import io.gatling.core.Predef._
import io.gatling.http.Predef._
import scala.concurrent.duration._
```

## HTTP и содержимое запроса

```scala
val protocol = http.baseUrl("https://localhost:8443")
  .disableWarmUp

val read = exec(http("Чтение")
  .get("/records/#{id}")
  .queryParam("page", "#{page}")
  .header("Authorization", "Bearer #{token}")
  .check(status.is(200)))

val create = exec(http("Создание")
  .post("/records")
  .header("Content-Type", "application/json")
  .body(StringBody("""{"name":#{name.jsonStringify()}}"""))
  .check(status.is(201))
  .check(jsonPath("$.id").ofType[Long].saveAs("id")))

val fromFile = exec(http("Из файла")
  .put("/records/#{id}")
  .body(ElFileBody("bodies/update.json"))
  .check(status.is(200)))
```

`StringBody` и `ElFileBody` вычисляют выражения Gatling в поддерживаемых строках. Для неизменяемых байтов используй `RawFileBody`. У PUT, PATCH и DELETE сохраняй исходное тело, даже если привычный шаблон API предполагает другое. Для формы используй `formParam`, для multipart — `bodyPart` и `asMultipartForm`; имя поля, имя файла, MIME-тип и кодировка берутся из исходника.

Редиректы включены по умолчанию. `disableFollowRedirect` можно применить к протоколу или конкретному запросу. Различай JMeter Follow Redirects и Redirect Automatically: проверь метод следующего запроса, cookie, проверки и учёт промежуточных ответов. `disableCaching` отключает кэш; включай его только при соответствии исходным настройкам. `disableWarmUp` убирает отдельный прогревочный запрос. Загрузка ресурсов страницы включается только при необходимости через `inferHtmlResources`; её подзапросы отдельно учитываются в числе операций.

## Проверки и извлечение

| Задача | Форма Scala |
| --- | --- |
| Ожидаемый статус | `status.is(200)` или `status.in(200, 201)` |
| Заголовок ответа | `header("Location").saveAs("location")` |
| Поле JSON | `jsonPath("$.id").ofType[Long].saveAs("id")` |
| Все совпадения JSONPath | `jsonPath("$.items[*].id").ofType[Long].findAll.saveAs("ids")` |
| Первое совпадение regex | `regex("id=([0-9]+)").find(0).saveAs("id")` |
| Значение HTML-атрибута | `css("input[name='csrf']", "value").saveAs("csrf")` |
| Необязательное поле | `jsonPath("$.note").optional.saveAs("note")` |
| Значение при отсутствии | `jsonPath("$.id").withDefault("missing").saveAs("id")` |

Необязательное сохранение может оставить старое значение в Session. Если исходник требует очистки, сначала удали ключ. Отдельные правила массивов JMESPath, значений по умолчанию и отсутствия приведены в [correlation.md](correlation.md).

## Session и данные

```scala
val initialize = exec { session =>
  session.remove("id").set("page", 1)
}

val records = csv("data/records.csv").queue
val withData = feed(records).exec(read)
```

Возвращай изменённую Session из функции. `.queue` заканчивает набор, `.circular` повторяет его, `.random` выбирает строки случайно, `.shuffle` перемешивает порядок. Сам объект feeder и место его создания определяют совместное использование курсора: отдельное объявление на сценарий создаёт отдельный поток чтения. Для JMeter Sharing Mode «поток» требуется отдельная логика курсора пользователя. EOF и точку получения строки сверяй по [parameterization.md](parameterization.md).

## Цепочки, ветви и порядок групп

```scala
val operations = exec(read).exec(create)
val flow = scenario("Группа")
  .repeat(2) {
    group("Транзакция") {
      exec(operations)
    }
  }

val branch = doIf(session => session.contains("id")) {
  exec(read)
}
```

Для последовательных групп применяется `first.inject(...).andThen(second.inject(...))` внутри `setUp`. Для параллельных — несколько независимых population builder в одном `setUp`. `andThen` запускает потомков после завершения пользователей родителя, а не только после окончания подачи. Сохрани `serialize_threadgroups`, setup/teardown, задержки и правила завершения. Глобальный `maxDuration` может оборвать ещё работающую группу.

`exitHereIfFailed` прекращает текущего пользователя, `exitBlockOnFail` ограничивает блок, `tryMax` задаёт повторы. Ошибка check сама по себе не заменяет JMeter error policy. Выбирай поведение по [controllers.md](controllers.md).

## Нагрузка

| Требование | Конструкция |
| --- | --- |
| Одновременный запуск N пользователей | `atOnceUsers(n)` |
| Разгон запуска N пользователей за период | `rampUsers(n).during(10.seconds)` |
| Новые пользователи в секунду | `constantUsersPerSec(rate).during(30.seconds)` |
| Поддерживаемая конкуренция | `constantConcurrentUsers(n).during(30.seconds)` |
| Задержка подачи | `nothingFor(5.seconds)` |
| Фиксированная пауза пользователя | `pause(500.millis)` |
| Интервал между достижениями точки | `pace(1.second)` |

Не смешивай открытую и закрытую модель в одной population. Интенсивность подачи пользователей не равна RPS многошагового сценария. Даже короткий разгон сохраняй как разгон, если он задан исходником. Режимы таймеров и расчёт профиля разобраны в [load-profile.md](load-profile.md).
