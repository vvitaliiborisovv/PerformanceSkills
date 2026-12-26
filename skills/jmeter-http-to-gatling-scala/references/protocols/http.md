# HTTP и HTTPS

Ищи `HTTPSamplerProxy` и область действия `ConfigTestElement` (HTTP Request Defaults), Header Manager, Cookie Manager, Cache Manager и Authorization Manager. Разверни фактические значения на момент вызова, в том числе внутри модуля. Нужны `gatling-http` и импорты `io.gatling.core.Predef._`, `io.gatling.http.Predef._` из [готовой сборки](../../assets/maven/pom.xml).

Восстанови метод, схему, хост, порт, путь, query, повторяющиеся параметры, заголовки, способ кодирования тела и файлы. Для формы используй `formParam`, для multipart — `bodyPart(StringBodyPart(...))` и `bodyPart(RawFileBodyPart(...))`, для исходных байтов — `RawFileBody`. Сверь отправляемый Content-Type и кодировку. При необходимости сравни фактический запрос на тестовом приёмнике.

Проверь перенаправления, встроенные ресурсы, тайм-ауты, сжатие, кеш, DNS, прокси и переиспользование соединений. Уточни, сбрасывает ли JMeter cookie или кеш между итерациями. Gatling не исполняет JavaScript страницы. Перенеси явно записанные предварительные запросы и логику клиента отдельными действиями.

```scala
// Внутри Simulation с импортами Core и HTTP.
val lookup = exec(
  http("Найти запись").get("/lookup")
    .queryParam("kind", "sample")
    .check(status.is(200), jsonPath("$.id").saveAs("id"))
)
val details = exec(
  http("Прочитать запись").get("/records/#{id}").check(status.is(200))
)
val flow = scenario("Чтение записи").exec(lookup).exitHereIfFailed.exec(details)
```

Используй `Session` для данных пользователя. `exitHereIfFailed` в примере соответствует остановке пользователя при ошибке. Для других настроек группы повтори исходное ветвление. Сбрось предыдущий `id` перед извлечением, если при сбое исходный план не сохраняет старое значение. Смотри [правила корреляции](../correlation.md).

Для метрик подключи [экспорт HTTP](../monitoring.md) вокруг действия. Операция заканчивается после обработанного ответа и проверок. Сверь границу JMX при редиректах, встроенных запросах и вложенных транзакциях. Проверка на стенде включает 200 с нужным полем, 200 без обязательного поля, ошибочный статус или тайм-аут, фактический переход к следующей операции и точки с исходными именами.

## Тела, формы и файлы

```scala
val create = exec(http("Создать запись").post("/records")
  .body(StringBody("""{"name":#{name.jsonStringify()}}""")).asJson
  .check(status.is(201), jsonPath("$.id").saveAs("id")))
val form = exec(http("Отправить форму").post("/form")
  .formParam("record", "#{id}").formParam("note", "#{note}"))
val upload = exec(http("Загрузить файл").post("/upload")
  .bodyPart(StringBodyPart("record", "#{id}"))
  .bodyPart(RawFileBodyPart("file", "files/sample.txt")).asMultipartForm)
val update = exec(http("Изменить запись").put("/records/#{id}")
  .body(ElFileBody("bodies/update.json")).asJson)
```

Ресурсы размещай по указанным путям относительно `src/test/resources/`. Для изменяемых шаблонов проверь подстановку и экранирование, для бинарных файлов сравни фактические байты. При PUT, PATCH и DELETE проверь наличие и содержимое тела по JMX. Сопоставь режимы Follow Redirects и Redirect Automatically с методом, cookie и проверками каждого перехода. Проверь, должны ли загружаться встроенные ресурсы и какие из них входят в статистику. Отключай дополнительный прогрев через `disableWarmUp`.

## Тайм-ауты и проверка запуска

В Gatling 3.16.0 общий тайм-аут соединения задаётся в `gatling.conf` через `gatling.socket.connectTimeout`, общий предел запроса — через `gatling.http.requestTimeout`. Оба значения в миллисекундах. Например, при одинаковых лимитах JMX 3000 и 5000 мс подходит такой фрагмент.

```hocon
gatling.socket.connectTimeout = 3000
gatling.http.requestTimeout = 5000
```

Для отдельного запроса можно задать `.requestTimeout(5.seconds)` после `.get(...)` с импортом `scala.concurrent.duration._`. У `http.baseUrl(...)` этих методов нет. Если лимиты соединения в JMX различаются, отметь потерю точности при общей настройке. Ограничение всего запроса не воспроизводит в точности ожидание отдельных порций ответа в JMeter.

## TLS и аутентификация

В шаблоне [gatling.conf](../../assets/maven/gatling.conf) включены проверка имени узла и доверие к сертификату. Для собственного CA настрой `gatling.ssl.trustStore`, для mTLS — `gatling.ssl.keyStore`. Используй разрешённые хранилища и параметры среды. Для Basic, токенов и других схем проверь область действия credentials, срок жизни и обновление.

```hocon
gatling.ssl.trustStore {
  type = "PKCS12"
  file = ${?TEST_TRUSTSTORE}
  password = ${?TEST_TRUSTSTORE_PASSWORD}
}
```

У экспортера отдельный HTTPS-клиент. Если InfluxDB использует свой CA, настрой JVM-свойства `javax.net.ssl.trustStore`, `javax.net.ssl.trustStoreType`, `javax.net.ssl.trustStorePassword` средствами среды запуска. Проверь TLS для каждого адреса тестового сервиса и для InfluxDB.

Проверь коротким HTTPS-запуском тип хранилища. Для файла `.p12` укажи `PKCS12`. На OpenJDK 25.0.2 значение `p12` вызвало `KeyStore not available` при старте, хотя компиляция прошла.
