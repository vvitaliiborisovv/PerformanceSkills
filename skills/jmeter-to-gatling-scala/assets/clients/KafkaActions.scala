package example

import io.gatling.core.action.builder.ActionBuilder
import io.gatling.core.session.Session
import java.time.Duration
import java.util.concurrent.TimeoutException
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.producer.{Producer, ProducerRecord, RecordMetadata}
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success}

object KafkaActions {
  // Требуются acks=1 или all. Даже вызов send может ждать metadata или свободного буфера.
  def kafkaAck(name: String, producer: Producer[String, String],
               record: Session => ProducerRecord[String, String]): ActionBuilder =
    ClientAction(name, "kafka", "ack") { (session, finish) =>
      producer.send(record(session), (meta: RecordMetadata, error: Exception) => {
        if (error != null) finish(Failure(error))
        else if (meta == null || !meta.hasOffset) finish(Failure(new IllegalStateException("no offset")))
        else finish(Success(session.set("ackOffset", meta.offset())))
      })
    }

  // Выделенный consumer на пользователя, один ожидаемый ответ. Для общего потока нужен диспетчер.
  def kafkaConsume(name: String, consumer: Session => Consumer[String, String],
                   topic: String, timeout: Duration): ActionBuilder =
    ClientAction.blocking(name, "kafka", "consume") { session =>
      val id = session("id").as[String]
      val client = consumer(session)
      val deadline = System.nanoTime() + timeout.toNanos
      var remaining = timeout.toNanos
      var event: Option[String] = None
      while (remaining > 0 && event.isEmpty) {
        val batch = client.poll(Duration.ofNanos(remaining))
        event = batch.records(topic).asScala.find(_.key() == id).flatMap(r => Option(r.value()))
        remaining = deadline - System.nanoTime()
      }
      session.set("event", event.getOrElse(throw new TimeoutException))
    }
}
