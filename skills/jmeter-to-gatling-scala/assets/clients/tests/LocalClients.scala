import example._
import io.gatling.core.Predef._
import jakarta.jms.{MessageConsumer, TextMessage}
import java.lang.reflect.{Method, Proxy}
import java.sql.DriverManager
import java.time.Duration
import java.util.{List => JList, Properties}
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import scala.util.Using

// Изолированная проверка одного пользователя. Темы и процессы готовятся вне Simulation.
class LocalClients extends Simulation {
  private val port = sys.env("TEST_KAFKA_PORT").toInt
  private val props = new Properties()
  props.setProperty("bootstrap.servers", s"127.0.0.1:$port")
  props.setProperty("enable.metrics.push", "false")
  private val out = new Properties()
  out.putAll(props)
  out.setProperty("acks", "all")
  out.setProperty("max.block.ms", "5000")
  out.setProperty("delivery.timeout.ms", "6000")
  out.setProperty("request.timeout.ms", "4000")
  private val producer = new KafkaProducer(out, new StringSerializer, new StringSerializer)
  props.setProperty("enable.auto.commit", "false")
  private val consumer = new KafkaConsumer(props, new StringDeserializer, new StringDeserializer)
  private val topic = "test-events"
  private val partition = new TopicPartition(topic, 0)
  consumer.assign(JList.of(partition))
  consumer.seekToBeginning(JList.of(partition))
  private def fake[A](api: Class[A])(reply: String => AnyRef): A =
    api.cast(Proxy.newProxyInstance(api.getClassLoader, Array(api),
      (_: AnyRef, m: Method, _: Array[AnyRef]) => reply(m.getName)))
  private val msg = fake(classOf[TextMessage]) {
    case "getJMSCorrelationID" => "42"
    case "getText" => "reply"
  }
  private val replies = fake(classOf[MessageConsumer]) { case "receive" => msg }
  private val silence = fake(classOf[MessageConsumer]) { case "receive" => null }
  private val sql = exec(JdbcActions.jdbc("SQL ok") { s =>
    Using.Manager { use =>
      val db = use(DriverManager.getConnection("jdbc:h2:mem:local"))
      val query = use(db.prepareStatement("select cast(? as varchar)"))
      query.setQueryTimeout(2)
      query.setString(1, "42")
      val rows = use(query.executeQuery())
      require(rows.next())
      s.set("id", rows.getString(1))
    }.get
  })
  private val kafka = exec(KafkaActions.kafkaAck("Ack", producer, s =>
    new ProducerRecord(topic, s("id").as[String], "ready")))
    .exec(KafkaActions.kafkaConsume("Event", _ => consumer, topic, Duration.ofSeconds(5)))
  private val jms = exec(JmsActions.jmsSend("Send") { s => require(s("event").as[String] == "ready") })
    .exec(JmsActions.jmsReceive("Reply", _ => replies, 500))
  private val failures = exec(JdbcActions.jdbc("SQL error") { _ =>
    Using.resource(DriverManager.getConnection("jdbc:h2:mem:local"))(_.prepareStatement("invalid sql"))
    throw new IllegalStateException()
  }).exec(KafkaActions.kafkaAck("Invalid topic", producer, _ => new ProducerRecord("bad name", "x", "y")))
    .exec(KafkaActions.kafkaConsume("Event timeout", _ => consumer, topic, Duration.ofMillis(250)))
    .exec(JmsActions.jmsSend("Send error") { _ => throw new jakarta.jms.JMSException("refused") })
    .exec(JmsActions.jmsReceive("Reply timeout", _ => silence, 500))
  private val scn = scenario("Client test")
    .exec(LiveMetrics.transaction("Success")(sql.exec(kafka).exec(jms)))
    .exec { s => require(!s.isFailed && s("event").as[String] == "reply"); s }
    .exec(LiveMetrics.transaction("Failure")(failures))
  setUp(scn.inject(atOnceUsers(1))).assertions(global.successfulRequests.count.is(5L),
    global.failedRequests.count.is(5L))
  before { LiveMetrics.start() }
  after {
    ClientAction.close()
    producer.close(Duration.ofSeconds(3))
    consumer.close(Duration.ofSeconds(3))
    LiveMetrics.close()
  }
}
