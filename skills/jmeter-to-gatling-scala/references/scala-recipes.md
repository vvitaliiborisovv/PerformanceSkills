# Конструкции Gatling Scala

Используй DSL и версии фактического проекта. В стандартном проекте базовые импорты такие.

```scala
import io.gatling.core.Predef._
import io.gatling.http.Predef._
import scala.concurrent.duration._
```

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

## Session и данные

```scala
val initialize = exec { session =>
  session.remove("id").set("page", 1)
}
val records = csv("data/records.csv").queue
val select = feed(records).exec(initialize)
```

Изменение Session возвращает новый экземпляр. Условия и действия должны использовать состояние текущего пользователя и возвращать изменённую Session, если запись нужна последующим шагам. Для совпадений, подстановки и отсутствующих значений используй [корреляцию](correlation.md), для курсоров и исчерпания источника — [параметризацию](parameterization.md).

## Цепочки, ветви и порядок групп

| Узел | Конструкция и проверка |
| --- | --- |
| Thread Group | Отдельный `scenario` и профиль подачи. Последовательные популяции связывай через `first.inject(...).andThen(second.inject(...))`. Потомки ждут выхода пользователей родителя. Параллельные популяции передавай в один `setUp`. |
| SetUp / TearDown Thread Group | Проверь барьеры перед основным тестом и после завершения всех основных групп. При прерывании и вечных циклах проверь достижимость teardown. |
| Loop Controller | `repeat(n)`, `during(d)`, `asLongAs` или `forever` по исходному завершению. Проверь границу времени, последний проход и сброс вложенных условий. |
| If / While Controller | `doIf` или `asLongAs` с исходным временем вычисления условия. Проверь значения пустой строки, отсутствующего ключа и флага. |
| Once Only Controller | Флаг в Session с поведением один раз на пользователя в исходной области цикла. |
| Throughput Controller | Счётчик или доля выполнений ветви. Сохрани общую или индивидуальную область. |
| Random / Random Order / Interleave | Явный выбор, перестановка или очередность с исходной областью состояния. Проверь распределение. |
| Flow Control Action | Сохрани конкретный эффект паузы, остановки пользователя или завершения теста. Проверь дальнейшие действия и закрытие групп. |

`exitHereIfFailed` прекращает текущего пользователя, `exitBlockOnFail` пропускает остаток блока при ошибке, `tryMax` задаёт повторные попытки. Для связки с транзакцией и вызовами модулей смотри [контроллеры](controllers.md).

## Нагрузка

`atOnceUsers(n)` запускает пользователей одновременно, `rampUsers(n).during(d)` распределяет их запуск по времени, `constantUsersPerSec(rate).during(d)` поддерживает скорость подачи. `constantConcurrentUsers(n).during(d)` поддерживает число активных пользователей. `pause(d)` задаёт задержку, `pace(d)` поддерживает интервал между достижениями точки сценария. Для явной задержки подачи есть `nothingFor(d)`. Выбор и границы нагрузки определяй по [профилю](load-profile.md).
