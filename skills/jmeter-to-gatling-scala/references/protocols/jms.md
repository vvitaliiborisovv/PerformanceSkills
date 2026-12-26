# JMS

Ищи `JMSSampler` (Point-to-Point), `Publisher` и `Subscriber` (часто `JMSPublisher` и `JMSSubscriber` в интерфейсе, идентифицируй по классу и полям). Различай очередь и топик, долговечную подписку, отправку, приём с селектором и request/reply. Сверь factory, JNDI или адрес, клиент брокера, доставку, приоритет, TTL, способ подтверждения, транзакцию и повторную доставку. Для ответа уточни `JMSReplyTo`, `JMSMessageID`, `JMSCorrelationID` и кто назначает ID.

В Community 3.16.0 есть `io.gatling:gatling-jms`. Он использует `jakarta.jms`; нужен совместимый поставщик `ConnectionFactory` от разрешённого брокера. Его JAR и зависимости подбирай по локальному проекту. `io.gatling.jms.Predef._` даёт `send` и `requestReply`. Пример одного измеряемого request/reply с протоколом `jms.connectionFactory(factory).matchByMessageId.replyTimeout(2.seconds)`, где `factory: jakarta.jms.ConnectionFactory` получена штатным способом.

```scala
import io.gatling.jms.Predef._
import scala.concurrent.duration._

val protocol = jms.connectionFactory(factory).matchByMessageId.replyTimeout(2.seconds)
val exchange = exec(jms("Получить ответ")
  .requestReply.queue("requests").replyQueue("replies")
  .textMessage("#{id}")
  .check(bodyString.saveAs("event")))
```

В этом matcher сервер должен записать `JMSMessageID` запроса в `JMSCorrelationID` ответа. `matchByCorrelationId` у Gatling генерирует идентификатор. Если исходный тест задаёт свой ID, воспроизведи исходный алгоритм через соответствующий matcher или клиент.

Нативный request/reply возвращает один результат полного обмена. Для раздельных границ и самостоятельного приёма используй [ClientAction.scala](../../assets/clients/ClientAction.scala) и [JmsActions.scala](../../assets/clients/JmsActions.scala). В этом примере `jmsSessionFor`, `producerFor` и `consumerFor` возвращают ресурсы, принадлежащие конкретному виртуальному пользователю и созданные вне замеров. Селектор потребителя изолирует сообщения этого пользователя.

```scala
import example.JmsActions

val send = JmsActions.jmsSend("Отправить запрос") { session =>
  val id = session("id").as[String]
  val message = jmsSessionFor(session).createTextMessage(id)
  message.setJMSCorrelationID(id)
  producerFor(session).send(message)
}
val receive = JmsActions.jmsReceive("Получить ответ", consumerFor, 2000L)
val exchange = exec(send).exitHereIfFailed.exec(receive)
```

Шаблон измеряет вызов send до возврата провайдера и receive до подходящего текстового сообщения либо тайм-аута. Убедись, что возврат send соответствует реально наблюдаемой границе исходника. При транзакционной отправке или асинхронном подтверждении поставщика перенеси границу к commit или вызову завершения. Для receive задай правильный режим подтверждения; общая очередь без селектора может изъять чужое сообщение ещё до проверки, особенно в `AUTO_ACKNOWLEDGE`. Настрой селекторы и ресурсы per-user, а закрытие и политику ошибок сверь с исходником.

Проверь один правильный ответ, чужой/запоздалый ответ, тайм-аут, отказ отправки и фактическое подтверждение согласно настройкам брокера. Сверь данные в Session и `jms/send` и `jms/receive` там, где обе границы есть в JMX. Без клиента поставщика и доступного брокера отдельно укажи компиляцию DSL или проверку на двойнике и неподтверждённое поведение брокера.
