package server.tcp;

import backpressure.IoBackpressureException;
import backpressure.WriteQueueWaterMarkController;
import cn.hutool.core.util.IdUtil;
import config.RpcApplication;
import config.RpcConfig;
import filter.RpcDeadlineExceededException;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetClientOptions;
import io.vertx.core.net.NetSocket;
import lifecycle.ServerDrainingException;
import model.ServiceMetaInfo;
import protocol.ProtocolEndpointRole;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageDecoder;
import protocol.ProtocolMessageEncoder;
import protocol.ProtocolMessageStatusEnum;
import ratelimit.RateLimitExceededException;
import timer.HashedWheelTimer;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 统一的 Vert.x TCP 客户端传输引擎。
 *
 * <p>集中管理单一 Vert.x EventLoop、NetClient、连接池、单连接多路复用、
 * 写队列高低水位背压、哈希时间轮超时控制以及 Header-First 孤儿响应丢弃；
 * Java 动态代理与 Protobuf 跨语言客户端仅作为薄门面通过 {@link ConnectionSpec}
 * 注入建连策略与帧编解码逻辑。</p>
 */
public final class VertxTcpTransport {

    private static final Object RUNTIME_LOCK = new Object();
    private static volatile TransportRuntime runtime;

    private VertxTcpTransport() {
    }

    /**
     * 发送一次 RPC 请求并等待响应消息。
     */
    public static ProtocolMessage<?> send(ServiceMetaInfo serviceMetaInfo,
                                          ConnectionSpec spec,
                                          RequestMessageFactory messageFactory,
                                          long deadlineEpochMillis)
            throws InterruptedException, ExecutionException {
        TransportRuntime activeRuntime = ensureRuntime();
        RpcConfig config = RpcApplication.getRpcConfig();
        TransportConnection connection = getConnection(activeRuntime, serviceMetaInfo, spec).get();
        try {
            connection.writeQueueWaterMark.ensureWritable(connection.poolKey);
        } catch (IoBackpressureException exception) {
            // 高水位时不创建 requestId/Future/时间轮任务，直接让上层换实例或快速失败。
            throw new ExecutionException(exception);
        }

        TimeoutBudget budget = resolveTimeoutBudget(config, deadlineEpochMillis);
        long requestId = IdUtil.getSnowflakeNextId();
        ProtocolMessage<?> message = messageFactory.create(connection.capability, requestId);

        CompletableFuture<ProtocolMessage<?>> responseFuture = new CompletableFuture<>();
        connection.pendingRequests.put(requestId, responseFuture);
        HashedWheelTimer.Timeout timeout = scheduleTimeout(
                activeRuntime.timeoutWheel,
                connection,
                requestId,
                responseFuture,
                budget.timeoutMillis,
                "RPC 请求超时",
                budget.limitedByDeadline);
        responseFuture.whenComplete((ignored, throwable) -> timeout.cancel());

        try {
            write(connection, message, requestId, responseFuture);
            return responseFuture.get();
        } catch (InterruptedException e) {
            connection.pendingRequests.remove(requestId, responseFuture);
            responseFuture.completeExceptionally(e);
            Thread.currentThread().interrupt();
            throw e;
        }
    }

    /**
     * 校验客户端通用错误状态码（限流、Deadline、优雅下线），命中则抛出标准异常。
     */
    static void checkCommonStatus(ProtocolMessageStatusEnum status, String message)
            throws ExecutionException {
        if (status == ProtocolMessageStatusEnum.RATE_LIMITED) {
            throw new ExecutionException(new RateLimitExceededException(message));
        }
        if (status == ProtocolMessageStatusEnum.DEADLINE_EXCEEDED) {
            throw new ExecutionException(new RpcDeadlineExceededException(message));
        }
        if (status == ProtocolMessageStatusEnum.SERVER_DRAINING) {
            throw new ExecutionException(new ServerDrainingException(message));
        }
    }

    static TimeoutBudget resolveTimeoutBudget(RpcConfig config, long deadlineEpochMillis)
            throws ExecutionException {
        long configuredTimeout = config != null && config.getRequestTimeoutMillis() > 0L
                ? config.getRequestTimeoutMillis() : 5000L;
        long requestTimeout = configuredTimeout;
        boolean limitedByDeadline = false;
        if (deadlineEpochMillis > 0L) {
            long remaining = deadlineEpochMillis - System.currentTimeMillis();
            if (remaining <= 0L) {
                throw new ExecutionException(new RpcDeadlineExceededException(
                        "RPC 请求发送前 Deadline 已到期"));
            }
            if (remaining < requestTimeout) {
                requestTimeout = Math.max(1L, remaining);
                limitedByDeadline = true;
            }
        }
        return new TimeoutBudget(requestTimeout, limitedByDeadline);
    }

    /**
     * 清理全部复用连接（配置变更或测试重置时调用）。
     */
    public static void clearConnections() {
        clearConnections(null);
    }

    /**
     * 按连接池命名空间前缀清理连接；prefix 为 null 时清理全部连接。
     */
    public static void clearConnections(String poolKeyPrefix) {
        TransportRuntime current = runtime;
        if (current == null) {
            return;
        }
        for (Map.Entry<String, CompletableFuture<TransportConnection>> entry
                : current.connectionPool.entrySet()) {
            if (poolKeyPrefix == null || entry.getKey().startsWith(poolKeyPrefix)) {
                if (current.connectionPool.remove(entry.getKey(), entry.getValue())) {
                    entry.getValue().whenComplete((connection, throwable) -> {
                        if (connection != null) {
                            connection.close(new IllegalStateException("RPC 连接池已刷新"));
                        }
                    });
                }
            }
        }
    }

    /**
     * 关闭当前客户端传输运行时（连接池、NetClient、Vert.x EventLoop 和时间轮）。
     * 如后续有新请求进入，传输层会按需重新初始化。
     */
    public static CompletableFuture<Void> shutdown() {
        final TransportRuntime toClose;
        synchronized (RUNTIME_LOCK) {
            toClose = runtime;
            runtime = null;
        }
        if (toClose == null) {
            return CompletableFuture.completedFuture(null);
        }
        return toClose.close();
    }

    static int getConnectionCount(String poolKeyPrefix) {
        TransportRuntime current = runtime;
        if (current == null) {
            return 0;
        }
        if (poolKeyPrefix == null) {
            return current.connectionPool.size();
        }
        int count = 0;
        for (String key : current.connectionPool.keySet()) {
            if (key.startsWith(poolKeyPrefix)) {
                count++;
            }
        }
        return count;
    }

    static long getPendingTimeoutCount() {
        TransportRuntime current = runtime;
        return current == null ? 0L : current.timeoutWheel.pendingTimeouts();
    }

    static int getPendingRequestCount(String poolKeyPrefix) {
        TransportRuntime current = runtime;
        if (current == null) {
            return 0;
        }
        int count = 0;
        for (Map.Entry<String, CompletableFuture<TransportConnection>> entry
                : current.connectionPool.entrySet()) {
            if (poolKeyPrefix == null || entry.getKey().startsWith(poolKeyPrefix)) {
                CompletableFuture<TransportConnection> future = entry.getValue();
                if (future.isDone() && !future.isCompletedExceptionally()) {
                    count += future.join().pendingRequests.size();
                }
            }
        }
        return count;
    }

    private static TransportRuntime ensureRuntime() {
        TransportRuntime current = runtime;
        if (current != null) {
            return current;
        }
        synchronized (RUNTIME_LOCK) {
            if (runtime == null) {
                runtime = new TransportRuntime();
            }
            return runtime;
        }
    }

    private static CompletableFuture<TransportConnection> getConnection(
            TransportRuntime activeRuntime,
            ServiceMetaInfo serviceMetaInfo,
            ConnectionSpec spec) {
        String poolKey = spec.poolKey();
        while (true) {
            CompletableFuture<TransportConnection> existing = activeRuntime.connectionPool.get(poolKey);
            if (existing != null) {
                return existing;
            }
            CompletableFuture<TransportConnection> created = new CompletableFuture<>();
            if (activeRuntime.connectionPool.putIfAbsent(poolKey, created) != null) {
                continue;
            }
            connect(activeRuntime, serviceMetaInfo, spec, poolKey, created);
            return created;
        }
    }

    private static void connect(TransportRuntime activeRuntime,
                                ServiceMetaInfo serviceMetaInfo,
                                ConnectionSpec spec,
                                String poolKey,
                                CompletableFuture<TransportConnection> connectionFuture) {
        activeRuntime.netClient.connect(
                serviceMetaInfo.getServicePort(),
                serviceMetaInfo.getServiceHost(),
                result -> {
                    if (result.failed()) {
                        activeRuntime.connectionPool.remove(poolKey, connectionFuture);
                        connectionFuture.completeExceptionally(new IllegalStateException(
                                "连接 RPC 服务失败: " + serviceMetaInfo.getServiceHost()
                                        + ":" + serviceMetaInfo.getServicePort(), result.cause()));
                        return;
                    }

                    final TransportConnection connection;
                    try {
                        connection = new TransportConnection(
                                activeRuntime,
                                poolKey,
                                result.result(),
                                RpcApplication.getRpcConfig());
                    } catch (RuntimeException exception) {
                        activeRuntime.connectionPool.remove(poolKey, connectionFuture);
                        result.result().close();
                        connectionFuture.completeExceptionally(exception);
                        return;
                    }

                    installHandlers(connection, spec.endpointRole());
                    spec.handshake(connection).whenComplete((capability, throwable) -> {
                        if (throwable != null) {
                            activeRuntime.connectionPool.remove(poolKey, connectionFuture);
                            connection.close(throwable);
                            connectionFuture.completeExceptionally(throwable);
                            return;
                        }
                        connection.capability = capability;
                        connectionFuture.complete(connection);
                    });
                });
    }

    private static void installHandlers(TransportConnection connection,
                                        ProtocolEndpointRole endpointRole) {
        TcpBufferHandlerWrapper wrapper = new TcpBufferHandlerWrapper(
                endpointRole,
                buffer -> {
                    CompletableFuture<ProtocolMessage<?>> future = null;
                    try {
                        // 先只解析 16B Header，用 requestId 取出等待中的 Future；未命中（如已超时）直接丢弃，跳过 Body 反序列化
                        ProtocolMessage.Header header = ProtocolMessageDecoder.decodeHeader(buffer);
                        future = connection.pendingRequests.remove(header.getRequestId());
                        if (future == null) {
                            return;
                        }
                        ProtocolMessage<?> message = ProtocolMessageDecoder.decodeBody(header, buffer);
                        future.complete(message);
                    } catch (Exception e) {
                        if (future != null) {
                            future.completeExceptionally(e);
                        }
                        connection.close(e);
                    }
                });
        connection.socket.handler(buffer -> {
            try {
                wrapper.handle(buffer);
            } catch (RuntimeException e) {
                connection.close(e);
            }
        });
        connection.socket.exceptionHandler(connection::close);
        connection.socket.closeHandler(ignored -> connection.close(
                new IllegalStateException("RPC TCP 连接已关闭")));
    }

    static void write(TransportConnection connection,
                      ProtocolMessage<?> message,
                      long requestId,
                      CompletableFuture<ProtocolMessage<?>> responseFuture) {
        final Buffer encoded;
        try {
            encoded = ProtocolMessageEncoder.encode(message);
        } catch (IOException | RuntimeException e) {
            connection.pendingRequests.remove(requestId, responseFuture);
            responseFuture.completeExceptionally(e);
            return;
        }
        try {
            // 覆盖并发调用在首次预检后、真正写入前达到高水位的竞态。
            connection.writeQueueWaterMark.ensureWritable(connection.poolKey);
        } catch (IoBackpressureException exception) {
            connection.pendingRequests.remove(requestId, responseFuture);
            responseFuture.completeExceptionally(exception);
            return;
        }
        connection.socket.write(encoded, result -> {
            if (result.failed()) {
                connection.pendingRequests.remove(requestId, responseFuture);
                responseFuture.completeExceptionally(result.cause());
                connection.close(result.cause());
            }
        });
    }

    private static HashedWheelTimer.Timeout scheduleTimeout(
            HashedWheelTimer wheel,
            TransportConnection connection,
            long requestId,
            CompletableFuture<ProtocolMessage<?>> future,
            long timeoutMillis,
            String message,
            boolean deadlineExceeded) {
        long effectiveTimeout = timeoutMillis > 0 ? timeoutMillis : 5000L;
        return wheel.schedule(() -> {
            if (connection.pendingRequests.remove(requestId, future)) {
                Throwable timeoutFailure = deadlineExceeded
                        ? new RpcDeadlineExceededException(
                        "RPC Deadline 已到期, requestId=" + requestId)
                        : new TimeoutException(message + ", requestId=" + requestId);
                future.completeExceptionally(timeoutFailure);
            }
        }, effectiveTimeout, TimeUnit.MILLISECONDS);
    }

    interface ConnectionSpec {

        String poolKey();

        ProtocolEndpointRole endpointRole();

        CompletableFuture<NegotiatedCapability> handshake(TransportConnection connection);
    }

    @FunctionalInterface
    interface RequestMessageFactory {

        ProtocolMessage<?> create(NegotiatedCapability capability, long requestId);
    }

    static final class NegotiatedCapability {
        final byte protocolVersion;
        final byte serializer;
        final boolean negotiated;

        NegotiatedCapability(byte protocolVersion, byte serializer, boolean negotiated) {
            this.protocolVersion = protocolVersion;
            this.serializer = serializer;
            this.negotiated = negotiated;
        }
    }

    static final class TimeoutBudget {
        final long timeoutMillis;
        final boolean limitedByDeadline;

        TimeoutBudget(long timeoutMillis, boolean limitedByDeadline) {
            this.timeoutMillis = timeoutMillis;
            this.limitedByDeadline = limitedByDeadline;
        }
    }

    static final class TransportConnection {

        private final TransportRuntime owner;
        private final String poolKey;
        private final NetSocket socket;
        private final WriteQueueWaterMarkController writeQueueWaterMark;
        private final Map<Long, CompletableFuture<ProtocolMessage<?>>> pendingRequests =
                new ConcurrentHashMap<>();
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private volatile NegotiatedCapability capability;

        private TransportConnection(TransportRuntime owner,
                                    String poolKey,
                                    NetSocket socket,
                                    RpcConfig config) {
            this.owner = owner;
            this.poolKey = poolKey;
            this.socket = socket;
            this.writeQueueWaterMark = new WriteQueueWaterMarkController(
                    socket,
                    config.isIoBackpressureEnabled(),
                    config.getClientWriteQueueHighWaterMarkBytes(),
                    false);
        }

        CompletableFuture<ProtocolMessage<?>> sendControlMessage(ProtocolMessage<?> message,
                                                                 long requestId,
                                                                 long timeoutMillis,
                                                                 String timeoutMessage) {
            CompletableFuture<ProtocolMessage<?>> responseFuture = new CompletableFuture<>();
            pendingRequests.put(requestId, responseFuture);
            HashedWheelTimer.Timeout timeout = scheduleTimeout(
                    owner.timeoutWheel,
                    this,
                    requestId,
                    responseFuture,
                    timeoutMillis,
                    timeoutMessage,
                    false);
            responseFuture.whenComplete((ignored, throwable) -> timeout.cancel());
            write(this, message, requestId, responseFuture);
            return responseFuture;
        }

        private void close(Throwable cause) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            writeQueueWaterMark.close();
            owner.connectionPool.remove(poolKey);
            Throwable actualCause = cause == null
                    ? new IllegalStateException("RPC TCP 连接已关闭")
                    : cause;
            for (CompletableFuture<ProtocolMessage<?>> future : pendingRequests.values()) {
                future.completeExceptionally(actualCause);
            }
            pendingRequests.clear();
            socket.close();
        }
    }

    private static final class TransportRuntime {

        private final Vertx vertx;
        private final NetClient netClient;
        private final Map<String, CompletableFuture<TransportConnection>> connectionPool =
                new ConcurrentHashMap<>();
        private final HashedWheelTimer timeoutWheel;

        private TransportRuntime() {
            this.vertx = Vertx.vertx();
            this.netClient = this.vertx.createNetClient(
                    new NetClientOptions().setTcpKeepAlive(true));
            this.timeoutWheel = new HashedWheelTimer(
                    50L, TimeUnit.MILLISECONDS, 512, "rpc-client-timeout-wheel");
        }

        private CompletableFuture<Void> close() {
            for (CompletableFuture<TransportConnection> future : connectionPool.values()) {
                future.whenComplete((connection, throwable) -> {
                    if (connection != null) {
                        connection.close(new IllegalStateException("RPC 客户端已关闭"));
                    }
                });
            }
            connectionPool.clear();

            CompletableFuture<Void> result = new CompletableFuture<>();
            netClient.close().onComplete(netClientResult ->
                    vertx.close().onComplete(vertxResult -> {
                        timeoutWheel.close();
                        if (netClientResult.failed()) {
                            result.completeExceptionally(netClientResult.cause());
                        } else if (vertxResult.failed()) {
                            result.completeExceptionally(vertxResult.cause());
                        } else {
                            result.complete(null);
                        }
                    }));
            return result;
        }
    }
}
