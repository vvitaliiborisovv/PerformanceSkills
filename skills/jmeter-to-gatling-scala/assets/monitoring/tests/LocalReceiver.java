import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyStore;
import java.util.concurrent.Executors;

class LocalReceiver {
    public static void main(String[] args) throws Exception {
        Path root = Path.of(args[0]);
        KeyStore keys = KeyStore.getInstance(root.resolve("local.p12").toFile(), "localtest".toCharArray());
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keys, "localtest".toCharArray());
        SSLContext tls = SSLContext.getInstance("TLS");
        tls.init(kmf.getKeyManagers(), null, null);

        HttpsServer server = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(tls));
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/ok", exchange -> reply(exchange, 200));
        server.createContext("/bad", exchange -> reply(exchange, 503));
        server.createContext("/api/v2/write", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String query = exchange.getRequestURI().getRawQuery();
            if (!exchange.getRequestMethod().equals("POST")
                    || !"Token test-token-local-only".equals(exchange.getRequestHeaders().getFirst("Authorization"))
                    || query == null || !query.contains("org=local+org") || !query.contains("precision=ns")) {
                reply(exchange, 400);
            } else if (query.contains("bucket=reject")) {
                reply(exchange, 503);
            } else if (query.contains("bucket=overflow")) {
                try {
                    Thread.sleep(600);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                reply(exchange, 204);
            } else if (query.contains("bucket=local+bucket")) {
                synchronized (root) {
                    Files.writeString(root.resolve("points.txt"), body + "\n", StandardOpenOption.CREATE,
                            StandardOpenOption.APPEND);
                }
                reply(exchange, 204);
            } else {
                reply(exchange, 400);
            }
        });
        server.start();
        Files.writeString(root.resolve("port"), Integer.toString(server.getAddress().getPort()));
    }

    private static void reply(HttpExchange exchange, int status) throws java.io.IOException {
        exchange.sendResponseHeaders(status, -1);
        exchange.close();
    }
}
