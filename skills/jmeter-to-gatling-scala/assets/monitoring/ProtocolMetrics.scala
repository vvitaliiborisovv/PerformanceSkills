package io.gatling.core.monitoring {
  import io.gatling.commons.stats.Status
  import io.gatling.core.CoreComponents
  import io.gatling.core.action.builder.ActionBuilder
  import io.gatling.core.actor.ActorRef
  import io.gatling.core.controller.Controller
  import io.gatling.core.session.GroupBlock
  import io.gatling.core.stats.StatsEngine
  import io.gatling.core.structure.{ChainBuilder, ScenarioContext}

  object NativeResults {
    type Response = (String, List[String], String, Double, Boolean) => Unit

    def capture(chain: ChainBuilder, onResult: Response): ActionBuilder = (ctx, next) => {
      val core = ctx.coreComponents
      val scoped = new CoreComponents(core.actorSystem, core.eventLoopGroup, core.controller, core.throttler,
        new ScopedStats(core.statsEngine, onResult), core.clock, core.exit, core.configuration)
      chain.build(new ScenarioContext(scoped, ctx.protocolComponentsRegistry, ctx.pauseType, ctx.throttled), next)
    }

    private final class ScopedStats(delegate: StatsEngine, onResult: Response) extends StatsEngine {
      import io.gatling.commons.stats.KO
      import Controller.Command.StopLoadGenerator.Reason

      override def start(): Unit = delegate.start()
      override def stop(controller: ActorRef[Controller.Command], reason: Reason): Unit = delegate.stop(controller, reason)
      override def logUserStart(scenario: String): Unit = delegate.logUserStart(scenario)
      override def logUserEnd(scenario: String): Unit = delegate.logUserEnd(scenario)
      override def logGroupEnd(scenario: String, group: GroupBlock, exited: Long): Unit =
        delegate.logGroupEnd(scenario, group, exited)

      override def logResponse(
          scenario: String,
          groups: List[String],
          name: String,
          started: Long,
          ended: Long,
          status: Status,
          code: Option[String],
          message: Option[String]
      ): Unit = {
        delegate.logResponse(scenario, groups, name, started, ended, status, code, message)
        // A native WS/SSE lifecycle sample can use Long.MinValue as a sentinel.
        if (ended >= started) onResult(scenario, groups, name, (ended - started).toDouble, status == KO)
      }

      override def logRequestCrash(scenario: String, groups: List[String], name: String, error: String): Unit = {
        delegate.logRequestCrash(scenario, groups, name, error)
        onResult(scenario, groups, name, 0.0, true)
      }
    }
  }
}

package example {
  import io.gatling.core.Predef._
  import io.gatling.core.monitoring.NativeResults
  import io.gatling.core.structure.ChainBuilder

  object ProtocolMetrics {
    def websocket(connect: String, awaits: Seq[String], sends: Seq[String] = Nil)(chain: ChainBuilder): ChainBuilder =
      capture("websocket", connect, awaits, sends)(chain)

    def sse(connect: String, awaits: Seq[String])(chain: ChainBuilder): ChainBuilder =
      capture("sse", connect, awaits, Nil)(chain)

    private def capture(protocol: String, connect: String, awaits: Seq[String], sends: Seq[String])(
        chain: ChainBuilder
    ): ChainBuilder = {
      val entries = Seq(connect -> "connect") ++ awaits.map(_ -> "await") ++ sends.map(_ -> "send")
      val operations = entries.toMap
      require(operations.size == entries.size, "Имена подключения, отправок и ожиданий внутри потока должны различаться")
      exec(NativeResults.capture(chain, (scenario, groups, name, elapsed, failed) =>
        operations.get(name).foreach(operation =>
          LiveMetrics.nativeOperation(protocol, operation, scenario, groups, name, elapsed, failed))))
    }
  }
}
