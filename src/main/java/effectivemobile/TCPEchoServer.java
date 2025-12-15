package effectivemobile;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.logging.Logger;

public class TCPEchoServer {

    private static final Logger log = Logger.getLogger(TCPEchoServer.class.getName());

    private final int port;
    private final int clientTimeoutMillis;
    private volatile boolean running = true;
    private ServerSocket server;
    private final ExecutorService pool;

    public TCPEchoServer(int port, int clientTimeoutMillis, int maxThreads) {
        this.port = port;
        this.clientTimeoutMillis = clientTimeoutMillis;
        this.pool = new ThreadPoolExecutor(
                Runtime.getRuntime().availableProcessors(),
                maxThreads,
                60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>()
        );
    }

    public void start() throws IOException {
        server = new ServerSocket(port);
        log.info("Сервер-эхо стартанул на порте: " + port);
        while (running) {
            try {
                Socket client = server.accept();
                client.setSoTimeout(clientTimeoutMillis);
                pool.submit(() -> handleClient(client));
            } catch (IOException e) {
                if (running) {
                    log.log(Level.SEVERE, "Ошибка при accept()", e);
                } else {
                    log.info("Сервер остановился");
                }
            }
        }
    }

    public void stop() {
        running = false;
        try {
            if (server != null && !server.isClosed()) {
                server.close();
            }
        } catch (IOException e) {
            log.log(Level.WARNING, "Ошибка при закрытии сокета", e);
        }
        pool.shutdown();
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                log.warning("Не все задачи завершились, принудительное завершение");
                pool.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            pool.shutdownNow();
        }
        log.info("Сервер-эхо стопнулся");
    }

    private void handleClient(Socket client) {
        log.info("Подключился клиент " + client.getRemoteSocketAddress());
        try (client;
             InputStream in = client.getInputStream();
             OutputStream out = client.getOutputStream()) {

            byte[] buffer = new byte[1024];
            int read;
            while ((read = in.read(buffer)) != -1) {
                out.write(buffer, 0 , read);
                out.flush();
            }
        } catch (IOException e) {
            log.log(Level.SEVERE, "Ошибка клиента " + client.getRemoteSocketAddress(), e);
        } finally {
            log.info("Клиент " + client.getRemoteSocketAddress() + " отключился");
        }
    }

    public static void main(String[] args) throws IOException {
        int port = 7070;
        int timeout = 30_000;
        int maxThreads = 100;
        TCPEchoServer server = new TCPEchoServer(port, timeout, maxThreads);
        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "shutdown-hook"));
        server.start();
    }
}