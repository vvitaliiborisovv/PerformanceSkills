# Kafka

Ищи по классу Kafka плагинов, а также `JavaSampler` и JSR223, которые создают producer или consumer. Проверь оба направления в модулях, порядок подписки, запуск фонового клиента и место, где JMeter завершает сэмплер. Различай постановку записи в буфер клиента, подтверждение producer и получение связанной записи consumer.

Определи доступный SDK по установленным библиотекам. При разработке проверен локальный `org.apache.kafka:kafka-clients:4.1.2`; отдельный модуль Gatling для Kafka в этом Maven-кэше не найден. Пример использует совместимый Kafka-клиент, [ClientAction.scala](../../assets/clients/ClientAction.scala) и [KafkaActions.scala](../../assets/clients/KafkaActions.scala). Не добавляй неустановленные зависимости. Если проект уже использует другой SDK, проверь его фактические API и ограничения Community на целевой версии.

```scala
import example.KafkaActions
import java.time.Duration
import org.apache.kafka.clients.producer.ProducerRecord

// producer и consumerFor подготовлены до измерения; id пришёл из предыдущего шага.
val ack = KafkaActions.kafkaAck("Подтвердить запись", producer, session => {
  val id = session("id").as[String]
  new ProducerRecord[String, String]("sample-requests", id, "sample")
})
val consume = KafkaActions.kafkaConsume(
  "Получить событие", consumerFor, "sample-events", Duration.ofSeconds(2))
val exchange = exec(ack).exitHereIfFailed.exec(consume)
```

Шаблон рассматривает запись с ключом `id` как ответ и сохраняет её value в `event`; замени правило на фактическую корреляцию по заголовку, полю или нескольким полям. Не используй один `KafkaConsumer` одновременно у нескольких пользователей. Перенеси настройки `acks`, retry, идемпотентность, сериализацию, заголовки, partition, тайм-ауты, TLS/SASL и параметры пула. С `acks=0` завершение send не подтверждает запись на брокере. При транзакционной записи уточни, является ли завершением ack или фиксация транзакции. Для получения зафиксируй group ID, назначение partitions, offset, `auto.offset.reset`, auto/manual commit, `isolation.level` и обработку дубликатов. Если запись может появиться раньше первого poll, убедись, что consumer уже назначен с исходным offset. Фильтрация после poll в общей группе не гарантирует доставку нужному пользователю.

Отправляй `kafka/ack` по фактическому завершению producer callback и `kafka/consume` после связанного сообщения или тайм-аута. Если JMX измеряет один из этапов, оставь только соответствующий результат. Не блокируй потоки Gatling ожиданием ack, poll или метаданных producer. После последнего действия освободи клиентов и останови исполнителя и экспорт по [схеме мониторинга](../monitoring.md).

На разрешённом брокере проверь успешное подтверждение, недоступность брокера или ошибку сериализации, чужую запись, корректный ID и тайм-аут без ответа. Сверь число операций, задержку и ошибку каждого этапа в отчёте и InfluxDB. Двойники клиента позволяют отдельно проверить callback, сопоставление и тайм-аут.
