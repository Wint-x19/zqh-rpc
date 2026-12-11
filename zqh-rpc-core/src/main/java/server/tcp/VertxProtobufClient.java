package server.tcp;

import backpressure.IoBackpressureException;
import backpressure.WriteQueueWaterMarkController;
import cn.hutool.core.util.IdUtil;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import config.RpcApplication;
import config.RpcConfig;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetClient;
import io.vertx.core.net.NetClientOptions;
import io.vertx.core.net.NetSocket;
import lifecycle.ServerDrainingException;
import model.ServiceMetaInfo;
import protocol.ProtocolConstant;
import protocol.ProtocolEndpointRole;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageDecoder;
import protocol.ProtocolMessageEncoder;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.v2.ProtocolV2Support;
import protocol.v2.generated.RpcRequestEnvelope;
import protocol.v2.generated.RpcResponseEnvelope;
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
 * Wheel-RPC V2 Protobuf 客户端。连接按 host:port 复用，请求按 requestId 复用同一 TCP 连接。
 */
public final class VertxProtobufClient {

    private static final Vertx VERTX = Vertx.vertx();
    private static final NetClient NET_CLIENT = VERTX.createNetClient(
            new NetClientOptions().setTcpKeepAlive(true));
    private static final Map<String, CompletableFuture<ConnectionContext>> CONNECTION_POOL =
            new ConcurrentHashMap<>();
    private static final HashedWheelTimer TIMEOUT_WHEEL = new HashedWheelTimer(
            50L, TimeUnit.MILLISECONDS, 512, "rpc-v2-timeout-wheel");

    private VertxProtobufClient() {
    }

    public static <Resp extends Message> Resp doRequest(
            ServiceMetaInfo serviceMetaInfo,
            String service,
            String method,
            Message request,
            Resp responsePrototype) throws InterruptedException, ExecutionException {
        validateArguments(serviceMetaInfo, service, method, request, responsePrototype);
        ConnectionContext context = getConnection(serviceMetaInfo).get();
        try {
            context.writeQueueWaterMark.ensureWritable(context.poolKey);
        } catch (IoBackpressureException exception) {
            // 高水位时不创建 requestId/Future/时间轮任务，直接让上层换实例或快速失败。
            throw new ExecutionException(exception);
        }
        long requestId = IdUtil.getSnowflakeNextId();

        long timeoutMillis = RpcApplication.getRpcConfig().getRequestTimeoutMillis();
        long effectiveTimeout = timeoutMillis > 0L ? timeoutMillis : 5000L;
        long now = System.currentTimeMillis();
        long deadline = now > Long.MAX_VALUE - effectiveTimeout
                ? Long.MAX_VALUE : now + effectiveTimeout;
        RpcRequestEnvelope requestEnvelope = RpcRequestEnvelope.newBuilder()
                .setService(service)
                .setMethod(method)
                .setRequestType(request.getDescriptorForType().getFullName())
                .setPayload(request.toByteString())
                .setSchemaVersion(ProtocolV2Support.SCHEMA_VERSION_V1)
                .putAttachments("rpc-deadline-epoch-ms", Long.toString(deadline))
                .build();
        ProtocolMessage<RpcRequestEnvelope> message = new ProtocolMessage<>();
        message.setHeader(newHeader(ProtocolMessageTypeEnum.REQUEST, requestId));
        message.setBody(requestEnvelope);

        CompletableFuture<ProtocolMessage<?>> responseFuture = new CompletableFuture<>();
        context.pendingRequests.put(requestId, responseFuture);
        HashedWheelTimer.Timeout timeout =
                scheduleTimeout(context, requestId, responseFuture, effectiveTimeout);
        responseFuture.whenComplete((ignored, throwable) -> timeout.cancel());

        try {
            write(context, message, requestId, responseFuture);
            ProtocolMessage<?> responseMessage = responseFuture.get();
            if (!(responseMessage.getBody() instanceof RpcResponseEnvelope)
                    || ProtocolMessageTypeEnum.getEnumByKey(responseMessage.getHeader().getType())
                    != ProtocolMessageTypeEnum.RESPONSE) {
                throw new ExecutionException(new IllegalStateException("收到非法 V2 RPC 响应"));
            }
            RpcResponseEnvelope response = (RpcResponseEnvelope) responseMessage.getBody();
            if (responseMessage.getHeader().getStatus()
                    == (byte) ProtocolMessageStatusEnum.RATE_LIMITED.getValue()
                    || response.getStatus() == RpcResponseEnvelope.Status.RATE_LIMITED) {
                throw new ExecutionException(new RateLimitExceededException(response.getMessage()));
            }
            if (responseMessage.getHeader().getStatus()
                    == (byte) ProtocolMessageStatusEnum.DEADLINE_EXCEEDED.getValue()
                    || response.getStatus() == RpcResponseEnvelope.Status.DEADLINE_EXCEEDED) {
                throw new ExecutionException(new filter.RpcDeadlineExceededException(
                        response.getMessage()));
            }
            if (responseMessage.getHeader().getStatus()
                    == (byte) ProtocolMessageStatusEnum.SERVER_DRAINING.getValue()
                    || response.getStatus() == RpcResponseEnvelope.Status.SERVER_DRAINING) {
                throw new ExecutionException(new ServerDrainingException(
                        response.getMessage()));
            }
            if (responseMessage.getHeader().getStatus()
                    != (byte) ProtocolMessageStatusEnum.OK.getValue()
                    || response.getStatus() != RpcResponseEnvelope.Status.OK) {
                throw new ExecutionException(new ProtobufRpcException(
                        response.getStatus(), response.getMessage()));
            }
            if (!ProtocolV2Support.SCHEMA_VERSION_V1.equals(response.getSchemaVersion())) {
                throw new ExecutionException(new IllegalStateException(
                        "V2 响应 Schema 版本不匹配: " + response.getSchemaVersion()));
            }

            String expectedType = responsePrototype.getDescriptorForType().getFullName();
            if (!expectedType.equals(response.getResponseType())) {
                throw new ExecutionException(new IllegalStateException(
                        "V2 响应类型不匹配, expected=" + expectedType
                                + ", actual=" + response.getResponseType()));
            }
            return parseResponse(responsePrototype, response);
        } catch (InterruptedException e) {
            context.pendingRequests.remove(requestId, responseFuture);
            responseFuture.completeExceptionally(e);
            Thread.currentThread().interrupt();
            throw e;
        }
    }

    @SuppressWarnings("unchecked")
    private static <Resp extends Message> Resp parseResponse(
            Resp responsePrototype,
            RpcResponseEnvelope response) throws ExecutionException {
        try {
            Parser<? extends Message> parser = responsePrototype.getParserForType();
            return (Resp) parser.parseFrom(response.getPayload());
        } catch (IOException e) {
            throw new ExecutionException("无法解析 V2 RPC 响应", e);
        }
    }

    private static void validateArguments(ServiceMetaInfo metaInfo,
                                          String service,
                                          String method,
                                          Message request,
                                          Message responsePrototype) {
        if (metaInfo == null || metaInfo.getServiceHost() == null || metaInfo.getServicePort() == null) {
            throw new IllegalArgumentException("服务地址不完整");
        }
        if (service == null || service.trim().isEmpty()
                || method == null || method.trim().isEmpty()) {
            throw new IllegalArgumentException("service 和 method 不能为空");
        }
        if (request == null || responsePrototype == null) {
            throw new IllegalArgumentException("请求和响应原型不能为空");
        }
        boolean declaredV2Metadata = metaInfo.getSupportedWireProtocols() != null
                && !metaInfo.getSupportedWireProtocols().isEmpty();
        if (declaredV2Metadata && !ProtocolV2Support.isCompatible(metaInfo)) {
            throw new IllegalStateException("服务实例不支持 wheel-rpc-v2/protobuf/protobuf-binary");
        }
    }

    private static CompletableFuture<ConnectionContext> getConnection(ServiceMetaInfo metaInfo) {
        String poolKey = metaInfo.getServiceHost() + ":" + metaInfo.getServicePort();
        while (true) {
            CompletableFuture<ConnectionContext> existing = CONNECTION_POOL.get(poolKey);
            if (existing != null) {
                return existing;
            }
            CompletableFuture<ConnectionContext> created = new CompletableFuture<>();
            if (CONNECTION_POOL.putIfAbsent(poolKey, created) != null) {
                continue;
            }
            NET_CLIENT.connect(metaInfo.getServicePort(), metaInfo.getServiceHost(), result -> {
                if (result.failed()) {
                    CONNECTION_POOL.remove(poolKey, created);
                    created.completeExceptionally(new IllegalStateException(
                            "连接 V2 RPC 服务失败: " + poolKey, result.cause()));
                    return;
                }
                final ConnectionContext context;
                try {
                    context = new ConnectionContext(
                            poolKey, result.result(), RpcApplication.getRpcConfig());
                } catch (RuntimeException exception) {
                    CONNECTION_POOL.remove(poolKey, created);
                    result.result().close();
                    created.completeExceptionally(exception);
                    return;
                }
                installHandlers(context);
                created.complete(context);
            });
            return created;
        }
    }

    private static void installHandlers(ConnectionContext context) {
        TcpBufferHandlerWrapper wrapper = new TcpBufferHandlerWrapper(
                ProtocolEndpointRole.PROTOBUF_CLIENT,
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
                new IllegalStateException("V2 RPC TCP 连接已关闭")));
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
            long timeoutMillis) {
        long effectiveTimeout = timeoutMillis > 0 ? timeoutMillis : 5000L;
        return TIMEOUT_WHEEL.schedule(() -> {
            if (context.pendingRequests.remove(requestId, future)) {
                future.completeExceptionally(new TimeoutException(
                        "V2 RPC 请求超时, requestId=" + requestId));
            }
        }, effectiveTimeout, TimeUnit.MILLISECONDS);
    }

    private static ProtocolMessage.Header newHeader(ProtocolMessageTypeEnum type, long requestId) {
        ProtocolMessage.Header header = new ProtocolMessage.Header();
        header.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
        header.setVersion(ProtocolConstant.PROTOCOL_VERSION);
        header.setSerializer(ProtocolV2Support.CODEC_PROTOBUF_BINARY_ID);
        header.setType((byte) type.getKey());
        header.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
        header.setRequestId(requestId);
        return header;
    }

    public static void clearConnections() {
        for (CompletableFuture<ConnectionContext> future : CONNECTION_POOL.values()) {
            future.whenComplete((context, throwable) -> {
                if (context != null) {
                    context.close(new IllegalStateException("V2 RPC 连接池已刷新"));
                }
            });
        }
        CONNECTION_POOL.clear();
    }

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

    private static final class ConnectionContext {

        private final String poolKey;
        private final NetSocket socket;
        private final WriteQueueWaterMarkController writeQueueWaterMark;
        private final Map<Long, CompletableFuture<ProtocolMessage<?>>> pendingRequests =
                new ConcurrentHashMap<>();
        private final AtomicBoolean closed = new AtomicBoolean(false);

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
                    ? new IllegalStateException("V2 RPC TCP 连接已关闭")
                    : cause;
            for (CompletableFuture<ProtocolMessage<?>> future : pendingRequests.values()) {
                future.completeExceptionally(actualCause);
            }
            pendingRequests.clear();
            socket.close();
        }
    }
}
