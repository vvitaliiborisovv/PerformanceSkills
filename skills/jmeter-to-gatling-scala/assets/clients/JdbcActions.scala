package example

import io.gatling.core.action.builder.ActionBuilder
import io.gatling.core.session.Session

object JdbcActions {
  // Включи проверку результата в run. При отказе выброси исключение без исходных данных.
  def jdbc(name: String)(run: Session => Session): ActionBuilder =
    ClientAction.blocking(name, "jdbc", "sql")(run)
}
