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
import model.RpcRequest;
import model.RpcResponse;
import model.ServiceMetaInfo;
import protocol.ProtocolConstant;
import protocol.ProtocolEndpointRole;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageDecoder;
import protocol.ProtocolMessageEncoder;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.ProtocolNegotiationException;
import protocol.ProtocolNegotiationRequest;
import protocol.ProtocolNegotiationResponse;
import protocol.ProtocolNegotiator;
import ratelimit.RateLimitExceededException;
import timer.HashedWheelTimer;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Vert.x TCP 客户端。按服务地址和协商能力复用长连接，并通过 requestId
 * 关联同一连接上并发的请求和响应。
 */
public final class VertxTcpClient {

    private static final Vertx VERTX = Vertx.vertx();
    private static final NetClient NET_CLIENT = VERTX.createNetClient(
            new NetClientOptions().setTcpKeepAlive(true));
    private static final Map<String, CompletableFuture<ConnectionContext>> CONNECTION_POOL =
            new ConcurrentHashMap<>();
    private static final HashedWheelTimer TIMEOUT_WHEEL = new HashedWheelTimer(
            50L, TimeUnit.MILLISECONDS, 512, "rpc-v1-timeout-wheel");

    private VertxTcpClient() {
    }

    public static RpcResponse doRequest(RpcRequest rpcRequest, ServiceMetaInfo serviceMetaInfo)
            throws InterruptedException, ExecutionException {
        RpcConfig config = RpcApplication.getRpcConfig();
        List<String> serializers = ProtocolNegotiator.getCommonSerializers(
                ProtocolNegotiator.getClientPreferredSerializers(config),
                serviceMetaInfo.getSupportedSerializers());
        List<Byte> versions = ProtocolNegotiator.getCommonProtocolVersions(
                ProtocolNegotiator.getSupportedProtocolVersions(config),
                serviceMetaInfo.getSupportedProtocolVersions());
        if (serializers.isEmpty() || versions.isEmpty()) {
            throw new ProtocolNegotiationException(
                    "消费者与服务提供者没有共同的协议版本或序列化方式");
        }

        ConnectionContext context = getConnection(serviceMetaInfo, serializers, versions).get();
        try {
            context.writeQueueWaterMark.ensureWritable(context.poolKey);
        } catch (IoBackpressureException exception) {
            // 高水位时不创建 requestId/Future/时间轮任务，直接让上层换实例或快速失败。
            throw new ExecutionException(exception);
        }
        long configuredTimeout = config.getRequestTimeoutMillis() > 0L
                ? config.getRequestTimeoutMillis() : 5000L;
        long requestTimeout = configuredTimeout;
        boolean limitedByDeadline = false;
        if (rpcRequest.getDeadlineEpochMillis() > 0L) {
            long remaining = rpcRequest.getDeadlineEpochMillis() - System.currentTimeMillis();
            if (remaining <= 0L) {
                throw new ExecutionException(new RpcDeadlineExceededException(
                        "RPC 请求发送前 Deadline 已到期"));
            }
            if (remaining < requestTimeout) {
                requestTimeout = Math.max(1L, remaining);
                limitedByDeadline = true;
            }
        }
        long requestId = IdUtil.getSnowflakeNextId();
        ProtocolMessage<RpcRequest> message = new ProtocolMessage<>();
        ProtocolMessage.Header header = newHeader(
                context.protocolVersion,
                context.serializer,
                ProtocolMessageTypeEnum.REQUEST,
                requestId);
        message.setHeader(header);
        message.setBody(rpcRequest);

        CompletableFuture<ProtocolMessage<?>> responseFuture = new CompletableFuture<>();
        context.pendingRequests.put(requestId, responseFuture);
        HashedWheelTimer.Timeout timeout = scheduleTimeout(
                context,
                requestId,
                responseFuture,
                requestTimeout,
                "RPC 请求超时",
                limitedByDeadline);
        responseFuture.whenComplete((ignored, throwable) -> timeout.cancel());

        try {
            write(context, message, requestId, responseFuture);
            ProtocolMessage<?> responseMessage = responseFuture.get();
            if (ProtocolMessageTypeEnum.getEnumByKey(responseMessage.getHeader().getType())
                    != ProtocolMessageTypeEnum.RESPONSE
                    || !(responseMessage.getBody() instanceof RpcResponse)) {
                throw new ExecutionException(new IllegalStateException("收到非法 RPC 响应"));
            }
            RpcResponse rpcResponse = (RpcResponse) responseMessage.getBody();
            ProtocolMessageStatusEnum responseStatus = ProtocolMessageStatusEnum.getEnumByValue(
                    responseMessage.getHeader().getStatus());
            if (responseStatus == ProtocolMessageStatusEnum.RATE_LIMITED) {
                throw new ExecutionException(new RateLimitExceededException(
                        rpcResponse.getMessage()));
            }
            if (responseStatus == ProtocolMessageStatusEnum.DEADLINE_EXCEEDED) {
                throw new ExecutionException(new RpcDeadlineExceededException(
                        rpcResponse.getMessage()));
            }
            if (responseStatus == ProtocolMessageStatusEnum.SERVER_DRAINING) {
                throw new ExecutionException(new ServerDrainingException(
                        rpcResponse.getMessage()));
            }
            if (responseStatus != ProtocolMessageStatusEnum.OK) {
                throw new ExecutionException(new IllegalStateException(
                        "RPC 服务端调用失败: " + rpcResponse.getMessage(), rpcResponse.getException()));
            }
            return rpcResponse;
        } catch (InterruptedException e) {
            context.pendingRequests.remove(requestId, responseFuture);
            responseFuture.completeExceptionally(e);
            Thread.currentThread().interrupt();
            throw e;
        }
    }

    private static CompletableFuture<ConnectionContext> getConnection(ServiceMetaInfo serviceMetaInfo,
                                                                       List<String> serializers,
                                                                       List<Byte> versions) {
        boolean providerDeclaredCapabilities =
                serviceMetaInfo.getSupportedSerializers() != null
                        && !serviceMetaInfo.getSupportedSerializers().isEmpty()
                        && serviceMetaInfo.getSupportedProtocolVersions() != null
                        && !serviceMetaInfo.getSupportedProtocolVersions().isEmpty();
        String poolKey = serviceMetaInfo.getServiceHost() + ":" + serviceMetaInfo.getServicePort()
                + "|" + ProtocolNegotiator.joinSerializers(serializers)
                + "|" + ProtocolNegotiator.joinProtocolVersions(versions)
                + "|" + (providerDeclaredCapabilities ? "negotiated" : "legacy");

        while (true) {
            CompletableFuture<ConnectionContext> existing = CONNECTION_POOL.get(poolKey);
            if (existing != null) {
                return existing;
            }

            CompletableFuture<ConnectionContext> created = new CompletableFuture<>();
            if (CONNECTION_POOL.putIfAbsent(poolKey, created) != null) {
                continue;
            }
            connect(serviceMetaInfo, serializers, versions, poolKey, created);
            return created;
        }
    }

    private static void connect(ServiceMetaInfo serviceMetaInfo,
                                List<String> serializers,
                                List<Byte> versions,
                                String poolKey,
                                CompletableFuture<ConnectionContext> connectionFuture) {
        NET_CLIENT.connect(serviceMetaInfo.getServicePort(), serviceMetaInfo.getServiceHost(), result -> {
            if (result.failed()) {
                CONNECTION_POOL.remove(poolKey, connectionFuture);
                connectionFuture.completeExceptionally(new IllegalStateException(
                        "连接 RPC 服务失败: " + serviceMetaInfo.getServiceHost()
                                + ":" + serviceMetaInfo.getServicePort(), result.cause()));
                return;
            }

            final ConnectionContext context;
            try {
                context = new ConnectionContext(
                        poolKey, result.result(), RpcApplication.getRpcConfig());
            } catch (RuntimeException exception) {
                CONNECTION_POOL.remove(poolKey, connectionFuture);
                result.result().close();
                connectionFuture.completeExceptionally(exception);
                return;
            }
            installHandlers(context);
            boolean providerDeclaredCapabilities =
                    serviceMetaInfo.getSupportedSerializers() != null
                            && !serviceMetaInfo.getSupportedSerializers().isEmpty()
                            && serviceMetaInfo.getSupportedProtocolVersions() != null
                            && !serviceMetaInfo.getSupportedProtocolVersions().isEmpty();
            if (!providerDeclaredCapabilities) {
                // 滚动升级兼容：旧提供者没有能力元数据，也不认识 NEGOTIATE 消息。
                context.protocolVersion = versions.get(0);
                context.serializer = ProtocolNegotiator.toSerializerIds(serializers).get(0);
                connectionFuture.complete(context);
                return;
            }
            negotiate(context, serializers, versions).whenComplete((ignored, throwable) -> {
                if (throwable != null) {
                    CONNECTION_POOL.remove(poolKey, connectionFuture);
                    context.close(throwable);
                    connectionFuture.completeExceptionally(throwable);
                    return;
                }
                connectionFuture.complete(context);
            });
        });
    }

    private static void installHandlers(ConnectionContext context) {
        TcpBufferHandlerWrapper wrapper = new TcpBufferHandlerWrapper(
                ProtocolEndpointRole.CLIENT,
                buffer -> {
                    CompletableFuture<ProtocolMessage<?>> future = null;
                    try {
                        // 先只解析 16B Header，用 requestId 取出等待中的 Future；未命中（如已超时）直接丢弃，跳过 Body 反序列化
                        ProtocolMessage.Header header = ProtocolMessageDecoder.decodeHeader(buffer);
                        future = context.pendingRequests.remove(header.getRequestId());
                        if (future == null) {
                            return;
                        }
                        ProtocolMessage<?> message = ProtocolMessageDecoder.decodeBody(header, buffer);
                        future.complete(message);
                    } catch (Exception e) {
                        if (future != null) {
                            future.completeExceptionally(e);
                        }
                        context.close(e);
                    }
                });
        context.socket.handler(buffer -> {
            try {
                wrapper.handle(buffer);
            } catch (RuntimeException e) {
                context.close(e);
            }
        });
        context.socket.exceptionHandler(context::close);
        context.socket.closeHandler(ignored -> context.close(
                new IllegalStateException("RPC TCP 连接已关闭")));
    }

    private static CompletableFuture<ProtocolNegotiationResponse> negotiate(ConnectionContext context,
                                                                              List<String> serializers,
                                                                              List<Byte> versions) {
        List<Byte> serializerIds = ProtocolNegotiator.toSerializerIds(serializers);
        long requestId = IdUtil.getSnowflakeNextId();
        ProtocolNegotiationRequest request = new ProtocolNegotiationRequest(versions, serializerIds);
        ProtocolMessage<ProtocolNegotiationRequest> message = new ProtocolMessage<>();
        message.setHeader(newHeader(
                ProtocolConstant.PROTOCOL_VERSION,
                (byte) 0,
                ProtocolMessageTypeEnum.NEGOTIATE,
                requestId));
        message.setBody(request);

        CompletableFuture<ProtocolMessage<?>> responseFuture = new CompletableFuture<>();
        context.pendingRequests.put(requestId, responseFuture);
        RpcConfig config = RpcApplication.getRpcConfig();
        HashedWheelTimer.Timeout timeout = scheduleTimeout(
                context,
                requestId,
                responseFuture,
                config.getNegotiationTimeoutMillis(),
                "RPC 连接协商超时",
                false);
        responseFuture.whenComplete((ignored, throwable) -> timeout.cancel());
        write(context, message, requestId, responseFuture);

        return responseFuture.handle((responseMessage, throwable) -> {
            if (throwable != null) {
                ProtocolNegotiationException existing =
                        ProtocolNegotiationException.find(throwable);
                if (existing != null) {
                    throw existing;
                }
                throw new ProtocolNegotiationException(
                        "RPC 连接能力协商失败", unwrapCompletionFailure(throwable));
            }
            if (ProtocolMessageTypeEnum.getEnumByKey(responseMessage.getHeader().getType())
                    != ProtocolMessageTypeEnum.NEGOTIATE_ACK
                    || !(responseMessage.getBody() instanceof ProtocolNegotiationResponse)) {
                throw new ProtocolNegotiationException("收到非法的协商响应");
            }
            ProtocolNegotiationResponse response =
                    (ProtocolNegotiationResponse) responseMessage.getBody();
            if (!response.isAccepted()) {
                throw new ProtocolNegotiationException(
                        "服务端拒绝协商: " + response.getMessage());
            }
            if (!versions.contains(response.getProtocolVersion())
                    || !serializerIds.contains(response.getSerializer())) {
                throw new ProtocolNegotiationException(
                        "服务端返回了客户端未声明的协议能力");
            }
            context.protocolVersion = response.getProtocolVersion();
            context.serializer = response.getSerializer();
            context.negotiated = true;
            return response;
        });
    }

    private static Throwable unwrapCompletionFailure(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof java.util.concurrent.CompletionException
                || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static void write(ConnectionContext context,
                              ProtocolMessage<?> message,
                              long requestId,
                              CompletableFuture<ProtocolMessage<?>> responseFuture) {
        final Buffer encoded;
        try {
            encoded = ProtocolMessageEncoder.encode(message);
        } catch (IOException | RuntimeException e) {
            context.pendingRequests.remove(requestId, responseFuture);
            responseFuture.completeExceptionally(e);
            return;
        }
        try {
            // 覆盖并发调用在首次预检后、真正写入前达到高水位的竞态。
            context.writeQueueWaterMark.ensureWritable(context.poolKey);
        } catch (IoBackpressureException exception) {
            context.pendingRequests.remove(requestId, responseFuture);
            responseFuture.completeExceptionally(exception);
            return;
        }
        context.socket.write(encoded, result -> {
            if (result.failed()) {
                context.pendingRequests.remove(requestId, responseFuture);
                responseFuture.completeExceptionally(result.cause());
                context.close(result.cause());
            }
        });
    }

    private static HashedWheelTimer.Timeout scheduleTimeout(
            ConnectionContext context,
            long requestId,
            CompletableFuture<ProtocolMessage<?>> future,
            long timeoutMillis,
            String message,
            boolean deadlineExceeded) {
        long effectiveTimeout = timeoutMillis > 0 ? timeoutMillis : 5000L;
        return TIMEOUT_WHEEL.schedule(() -> {
            if (context.pendingRequests.remove(requestId, future)) {
                Throwable timeoutFailure = deadlineExceeded
                        ? new RpcDeadlineExceededException(
                        "RPC Deadline 已到期, requestId=" + requestId)
                        : new TimeoutException(message + ", requestId=" + requestId);
                future.completeExceptionally(timeoutFailure);
            }
        }, effectiveTimeout, TimeUnit.MILLISECONDS);
    }

    private static ProtocolMessage.Header newHeader(byte version,
                                                    byte serializer,
                                                    ProtocolMessageTypeEnum type,
                                                    long requestId) {
        ProtocolMessage.Header header = new ProtocolMessage.Header();
        header.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
        header.setVersion(version);
        header.setSerializer(serializer);
        header.setType((byte) type.getKey());
        header.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
        header.setRequestId(requestId);
        return header;
    }

    /**
     * 配置或服务元数据变更时主动清理连接，下次请求会重新握手。
     */
    public static void clearConnections() {
        for (CompletableFuture<ConnectionContext> future : CONNECTION_POOL.values()) {
            future.whenComplete((context, throwable) -> {
                if (context != null) {
                    context.close(new IllegalStateException("RPC 连接池已刷新"));
                }
            });
        }
        CONNECTION_POOL.clear();
    }

    /**
     * 消费端进程退出时释放连接池、NetClient 和 Vert.x 线程。
     * 该方法调用后客户端不可再次使用。
     */
    public static CompletableFuture<Void> shutdown() {
        CompletableFuture<Void> result = new CompletableFuture<>();
        clearConnections();
        NET_CLIENT.close().onComplete(netClientResult ->
                VERTX.close().onComplete(vertxResult -> {
                    TIMEOUT_WHEEL.close();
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

    static int getConnectionCount() {
        return CONNECTION_POOL.size();
    }

    static long getPendingTimeoutCount() {
        return TIMEOUT_WHEEL.pendingTimeouts();
    }

    static int getPendingRequestCount() {
        int count = 0;
        for (CompletableFuture<ConnectionContext> future : CONNECTION_POOL.values()) {
            if (future.isDone() && !future.isCompletedExceptionally()) {
                count += future.join().pendingRequests.size();
            }
        }
        return count;
    }

    private static final class ConnectionContext {

        private final String poolKey;
        private final NetSocket socket;
        private final WriteQueueWaterMarkController writeQueueWaterMark;
        private final Map<Long, CompletableFuture<ProtocolMessage<?>>> pendingRequests =
                new ConcurrentHashMap<>();
        private final AtomicBoolean closed = new AtomicBoolean(false);
        private volatile boolean negotiated;
        private volatile byte protocolVersion;
        private volatile byte serializer;

        private ConnectionContext(String poolKey, NetSocket socket, RpcConfig config) {
            this.poolKey = poolKey;
            this.socket = socket;
            this.writeQueueWaterMark = new WriteQueueWaterMarkController(
                    socket,
                    config.isIoBackpressureEnabled(),
                    config.getClientWriteQueueHighWaterMarkBytes(),
                    false);
        }

        private void close(Throwable cause) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            writeQueueWaterMark.close();
            CONNECTION_POOL.remove(poolKey);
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
}
