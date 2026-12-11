package server;

import io.vertx.core.Vertx;
import io.vertx.core.net.NetServer;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

public class VertxTcpServer implements HttpServer {

    private Vertx vertx;
    private NetServer netServer;
    private TcpServerHandler connectionHandler;
    private volatile int currentPort;

    @Override
    public synchronized void doStart(int port) {
        if (netServer != null || vertx != null) {
            stop();
        }
        vertx = Vertx.vertx();
        connectionHandler = new TcpServerHandler();
        netServer = vertx.createNetServer();
        netServer.connectHandler(connectionHandler);
        currentPort = port;
        netServer.listen(port, result -> {
            if (result.succeeded()) {
                System.out.println("TCP server started on port " + port);
            } else {
                System.err.println("Failed to start TCP server: " + result.cause());
            }
        });
    }

    /** 第三阶段：不再执行新业务请求，长连接上的新请求会收到 SERVER_DRAINING。 */
    public void beginDraining() {
        TcpServerHandler handler = connectionHandler;
        if (handler != null) {
            handler.beginDraining();
        }
    }

    public boolean awaitInFlightRequests(long timeoutMillis) throws InterruptedException {
        TcpServerHandler handler = connectionHandler;
        return handler == null || handler.awaitInFlightRequests(timeoutMillis);
    }

    public long getInFlightRequestCount() {
        TcpServerHandler handler = connectionHandler;
        return handler == null ? 0L : handler.getInFlightRequestCount();
    }

    public int getActiveConnectionCount() {
        TcpServerHandler handler = connectionHandler;
        return handler == null ? 0 : handler.getActiveConnectionCount();
    }

    public long getRejectedDuringDrainCount() {
        TcpServerHandler handler = connectionHandler;
        return handler == null ? 0L : handler.getRejectedDuringDrainCount();
    }

    /** 第四阶段：关闭监听端口、所有复用长连接以及 Vert.x EventLoop。 */
    public synchronized CompletableFuture<Void> stopAsync() {
        final NetServer serverToClose = netServer;
        final Vertx vertxToClose = vertx;
        final TcpServerHandler handlerToClose = connectionHandler;
        netServer = null;
        vertx = null;
        connectionHandler = null;

        if (handlerToClose != null) {
            handlerToClose.beginDraining();
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();

        Runnable closeConnections = () -> {
            CompletableFuture<Void> closeFuture = handlerToClose == null
                    ? CompletableFuture.completedFuture(null)
                    : handlerToClose.closeConnections();
            closeFuture.whenComplete((ignored, connectionFailure) -> {
                if (connectionFailure != null) {
                    firstFailure.compareAndSet(null, connectionFailure);
                }
                closeVertx(vertxToClose, firstFailure, result);
            });
        };

        if (serverToClose == null) {
            closeConnections.run();
        } else {
            serverToClose.close(closeResult -> {
                if (closeResult.failed()) {
                    firstFailure.compareAndSet(null, closeResult.cause());
                }
                closeConnections.run();
            });
        }
        return result;
    }

    private void closeVertx(Vertx vertxToClose,
                            AtomicReference<Throwable> firstFailure,
                            CompletableFuture<Void> result) {
        if (vertxToClose == null) {
            completeStop(firstFailure.get(), result);
            return;
        }
        vertxToClose.close(closeResult -> {
            if (closeResult.failed()) {
                firstFailure.compareAndSet(null, closeResult.cause());
            }
            completeStop(firstFailure.get(), result);
        });
    }

    private void completeStop(Throwable failure, CompletableFuture<Void> result) {
        if (failure == null) {
            System.out.println("TCP server stopped from port " + currentPort);
            result.complete(null);
        } else {
            result.completeExceptionally(failure);
        }
    }

    public boolean stop(long timeoutMillis) throws InterruptedException {
        try {
            stopAsync().get(Math.max(1L, timeoutMillis), TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException exception) {
            return false;
        } catch (ExecutionException exception) {
            throw new IllegalStateException("停止 RPC TCP 服务失败", exception.getCause());
        }
    }

    public void stop() {
        try {
            if (!stop(5000L)) {
                System.err.println("RPC TCP 服务停止超时");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            System.err.println("RPC TCP 服务停止被中断");
        }
    }

    public int getCurrentPort() {
        return currentPort;
    }
}
