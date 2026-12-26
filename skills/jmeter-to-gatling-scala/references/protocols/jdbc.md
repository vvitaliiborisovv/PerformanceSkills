# JDBC

Ищи `JDBCSampler`, настройки JDBC Connection Configuration, драйвер, источник данных и переменные JMeter. Восстанови тип SQL и связанные параметры, получение и преобразование строк, размер пула, режим auto-commit, изоляцию, текущее соединение и тайм-аут. Отметь транзакции БД отдельно от Transaction Controller. Если несколько узлов делают begin, update и commit/rollback, сохрани работу на одном соединении и предусмотренное закрытие при сбое.

Для подготовки данных используй JDBC feeder из `io.gatling:gatling-jdbc` и совместимый драйвер из локальных зависимостей. JAR Community 3.16.0 содержит `io.gatling.jdbc.feeder.JdbcFeederSource`. Наличие JDBC feeder не подтверждает, что в целевой установке есть Gatling SDK для измеряемых SQL-операций.

Для измеряемого выполнения SQL используй локальный JDBC-драйвер, [ClientAction.scala](../../assets/clients/ClientAction.scala) и [JdbcActions.scala](../../assets/clients/JdbcActions.scala). Передай разрешённый `javax.sql.DataSource`. Пример запроса, которому JMX задаёт открытие соединения на операцию, один строковый параметр и получение обязательной строки.

```scala
import example.JdbcActions
import scala.util.Using

val lookup = JdbcActions.jdbc("Прочитать строку") { session =>
  Using.Manager { use =>
    val connection = use(dataSource.getConnection)
    val statement = use(connection.prepareStatement(
      "SELECT state FROM sample_record WHERE record_id = ?"))
    statement.setString(1, session("id").as[String])
    statement.setQueryTimeout(2)
    val rows = use(statement.executeQuery())
    require(rows.next(), "Required row is missing")
    session.set("state", rows.getString("state"))
  }.get
}
```

У драйвера и пула задай также пределы ожидания соединения и сетевых операций. Сверь правила для NULL и числа строк, типы параметров и объём выборки. При переносе commit/rollback учитывай исключение до фиксации, состояние Session и сброс соединения в пул. Выполняй ввод-вывод на ограниченном исполнителе. Действие возвращается в Gatling после SQL и проверки результата, что позволяет сохранить последовательность и записать один результат `jdbc/sql`. Для одиночной операции из примера получение соединения и освобождение ресурсов входят в замер; установи такую же границу, как в JMX.

При проверке на доступной БД сравни возвращаемое значение и его потребителя, проверку пустой выборки, отказ драйвера или тайм-аут, фиксацию и откат (если предусмотрены исходником). Сверь запись InfluxDB для SQL и отсутствие записи для feeder. Если использована тестовая БД с другим драйвером, отдельно проверь семантику целевого драйвера.
