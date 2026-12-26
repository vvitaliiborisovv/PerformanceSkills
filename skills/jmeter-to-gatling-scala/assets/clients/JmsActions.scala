package example

import io.gatling.core.action.builder.ActionBuilder
import io.gatling.core.session.Session
import jakarta.jms.{MessageConsumer, TextMessage}
import java.util.concurrent.TimeoutException

object JmsActions {
  // Успех означает возврат синхронного send в выбранном режиме поставщика.
  def jmsSend(name: String)(send: Session => Unit): ActionBuilder =
    ClientAction.blocking(name, "jms", "send") { session => send(session); session }

  // Выделенный consumer с селектором только для данного id. Не подтверждай чужие сообщения.
  def jmsReceive(name: String, consumer: Session => MessageConsumer, timeoutMillis: Long): ActionBuilder =
    ClientAction.blocking(name, "jms", "receive") { session =>
      require(timeoutMillis > 0)
      val id = session("id").as[String]
      consumer(session).receive(timeoutMillis) match {
        case null => throw new TimeoutException
        case msg: TextMessage if id == msg.getJMSCorrelationID && msg.getText != null =>
          session.set("event", msg.getText)
        case _ => throw new IllegalStateException("unexpected reply")
      }
    }
}
