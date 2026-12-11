package server;

import backpressure.WriteQueueWaterMarkController;
import com.google.protobuf.Message;
import config.RpcApplication;
import config.RpcConfig;
import filter.RpcDeadlineExceededException;
import filter.provider.ProviderFilterContext;
import filter.provider.ProviderFilterPipeline;
import io.vertx.core.Handler;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetSocket;
import lifecycle.InFlightRequestTracker;
import model.RpcRequest;
import model.RpcResponse;
import protocol.ProtocolConstant;
import protocol.ProtocolEndpointRole;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageDecoder;
import protocol.ProtocolMessageEncoder;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.ProtocolNegotiationRequest;
import protocol.ProtocolNegotiationResponse;
import protocol.ProtocolNegotiator;
import protocol.v2.ProtobufServiceRegistry;
import protocol.v2.ProtocolV2Support;
import protocol.v2.generated.RpcRequestEnvelope;
import protocol.v2.generated.RpcResponseEnvelope;
import registry.LocalRegistry;
import ratelimit.RateLimitExceededException;
import server.tcp.TcpBufferHandlerWrapper;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * TCP 服务端连接处理器。每条连接仅协商一次，后续可复用处理多个并发请求。
 */
public class TcpServerHandler implements Handler<NetSocket> {

    private final InFlightRequestTracker requestTracker = new InFlightRequestTracker();
    private final Set<NetSocket> connections = ConcurrentHashMap.newKeySet();
    private final java.util.concurrent.atomic.AtomicLong rejectedDuringDrain =
            new java.util.concurrent.atomic.AtomicLong();

    @Override
    public void handle(NetSocket netSocket) {
        RpcConfig config = RpcApplication.getRpcConfig();
        final ConnectionState state;
        try {
            state = new ConnectionState(new WriteQueueWaterMarkController(
                    netSocket,
                    config.isIoBackpressureEnabled(),
                    config.getServerWriteQueueHighWaterMarkBytes(),
                    true));
        } catch (RuntimeException exception) {
            System.err.println("RPC 服务端写队列水位配置非法: " + exception.getMessage());
            netSocket.close();
            return;
        }
        connections.add(netSocket);
        TcpBufferHandlerWrapper wrapper = new TcpBufferHandlerWrapper(
                ProtocolEndpointRole.SERVER,
                buffer -> handleMessage(netSocket, state, buffer));
        netSocket.handler(buffer -> {
            try {
                wrapper.handle(buffer);
            } catch (RuntimeException e) {
                System.err.println("RPC TCP 协议头校验失败: " + e.getMessage());
                state.close();
                netSocket.close();
            }
        });
        netSocket.exceptionHandler(throwable -> {
            System.err.println("RPC TCP 连接异常: " + throwable.getMessage());
            state.close();
            netSocket.close();
        });
        netSocket.closeHandler(ignored -> {
            state.close();
            connections.remove(netSocket);
        });
    }

    private void handleMessage(NetSocket socket, ConnectionState state, Buffer buffer) {
        try {
            // 第一步：仅解析 16B Header，排空、心跳和能力不匹配均无需反序列化 Body
            ProtocolMessage.Header header = ProtocolMessageDecoder.decodeHeader(buffer);
            ProtocolMessageTypeEnum type = ProtocolMessageTypeEnum.getEnumByKey(header.getType());
            if (type == ProtocolMessageTypeEnum.HEART_BEAT) {
                return;
            }
            if (type == ProtocolMessageTypeEnum.NEGOTIATE) {
                ProtocolMessage<?> protocolMessage = ProtocolMessageDecoder.decodeBody(header, buffer);
                handleNegotiation(socket, state, protocolMessage);
                return;
            }
            if (header.getSerializer() == ProtocolV2Support.CODEC_PROTOBUF_BINARY_ID) {
                if (type != ProtocolMessageTypeEnum.REQUEST) {
                    throw new IllegalArgumentException("服务端收到非法 Protobuf 消息类型: " + type);
                }
                if (!requestTracker.tryAcquire()) {
                    rejectedDuringDrain.incrementAndGet();
                    // 排空期间仅凭 16B Header 直接零反序列化回复 SERVER_DRAINING
                    sendV2Draining(socket, state, header);
                    return;
                }
                try {
                    ProtocolMessage<?> protocolMessage = ProtocolMessageDecoder.decodeBody(header, buffer);
                    if (!(protocolMessage.getBody() instanceof RpcRequestEnvelope)) {
                        throw new IllegalArgumentException("服务端收到非法 Protobuf 消息体");
                    }
                    handleV2Request(
                            socket, state, castV2Request(protocolMessage), requestTracker::release);
                } catch (Exception exception) {
                    requestTracker.release();
                    throw exception;
                }
                return;
            }
            if (type != ProtocolMessageTypeEnum.REQUEST) {
                throw new IllegalArgumentException("服务端收到非法消息类型: " + type);
            }
            if (!requestTracker.tryAcquire()) {
                rejectedDuringDrain.incrementAndGet();
                // 排空期间仅凭 16B Header 直接零反序列化回复 SERVER_DRAINING
                sendV1Draining(socket, state, header);
                return;
            }
            if (!ensureConnectionCapability(state, header)) {
                // 能力不匹配时仅凭 16B Header 直接零反序列化回复 BAD_REQUEST
                try {
                    sendError(socket, state, header,
                            "请求使用的协议版本或序列化方式与连接协商结果不一致",
                            requestTracker::release);
                } catch (Exception exception) {
                    requestTracker.release();
                    throw exception;
                }
                return;
            }
            try {
                ProtocolMessage<?> protocolMessage = ProtocolMessageDecoder.decodeBody(header, buffer);
                if (!(protocolMessage.getBody() instanceof RpcRequest)) {
                    throw new IllegalArgumentException("服务端收到非法消息体");
                }
                handleRequest(
                        socket, state, castRequest(protocolMessage), requestTracker::release);
            } catch (Exception exception) {
                requestTracker.release();
                throw exception;
            }
        } catch (Exception e) {
            System.err.println("RPC 协议消息处理失败: " + e.getMessage());
            socket.close();
        }
    }

    @SuppressWarnings("unchecked")
    private ProtocolMessage<RpcRequest> castRequest(ProtocolMessage<?> message) {
        return (ProtocolMessage<RpcRequest>) message;
    }

    @SuppressWarnings("unchecked")
    private ProtocolMessage<RpcRequestEnvelope> castV2Request(ProtocolMessage<?> message) {
        return (ProtocolMessage<RpcRequestEnvelope>) message;
    }

    private void handleV2Request(NetSocket socket,
                                 ConnectionState state,
                                 ProtocolMessage<RpcRequestEnvelope> message,
                                 Runnable requestCompleted) throws Exception {
        RpcResponseEnvelope.Builder response = RpcResponseEnvelope.newBuilder();
        ProtocolMessageStatusEnum headerStatus = ProtocolMessageStatusEnum.OK;
        try {
            if (!ProtocolV2Support.SCHEMA_VERSION_V1.equals(
                    message.getBody().getSchemaVersion())) {
                throw new IllegalArgumentException("不支持的 V2 Schema 版本: "
                        + message.getBody().getSchemaVersion());
            }
            RpcRequestEnvelope request = message.getBody();
            ProviderFilterContext filterContext = new ProviderFilterContext(
                    request.getService(),
                    request.getMethod(),
                    message.getHeader().getRequestId(),
                    parseDeadline(request));
            Message result = (Message) ProviderFilterPipeline.invoke(
                    filterContext,
                    ignored -> ProtobufServiceRegistry.invoke(request));
            response.setStatus(RpcResponseEnvelope.Status.OK)
                    .setMessage("ok")
                    .setSchemaVersion(ProtocolV2Support.SCHEMA_VERSION_V1)
                    .setResponseType(result.getDescriptorForType().getFullName())
                    .setPayload(result.toByteString());
        } catch (RateLimitExceededException e) {
            response.setStatus(RpcResponseEnvelope.Status.RATE_LIMITED)
                    .setSchemaVersion(ProtocolV2Support.SCHEMA_VERSION_V1)
                    .setMessage(safeMessage(e));
            headerStatus = ProtocolMessageStatusEnum.RATE_LIMITED;
        } catch (RpcDeadlineExceededException e) {
            response.setStatus(RpcResponseEnvelope.Status.DEADLINE_EXCEEDED)
                    .setSchemaVersion(ProtocolV2Support.SCHEMA_VERSION_V1)
                    .setMessage(safeMessage(e));
            headerStatus = ProtocolMessageStatusEnum.DEADLINE_EXCEEDED;
        } catch (NoSuchElementException e) {
            response.setStatus(RpcResponseEnvelope.Status.NOT_FOUND)
                    .setSchemaVersion(ProtocolV2Support.SCHEMA_VERSION_V1)
                    .setMessage(safeMessage(e));
            headerStatus = ProtocolMessageStatusEnum.BAD_REQUEST;
        } catch (IllegalArgumentException e) {
            response.setStatus(RpcResponseEnvelope.Status.BAD_REQUEST)
                    .setSchemaVersion(ProtocolV2Support.SCHEMA_VERSION_V1)
                    .setMessage(safeMessage(e));
            headerStatus = ProtocolMessageStatusEnum.BAD_REQUEST;
        } catch (Exception e) {
            response.setStatus(RpcResponseEnvelope.Status.INTERNAL_ERROR)
                    .setSchemaVersion(ProtocolV2Support.SCHEMA_VERSION_V1)
                    .setMessage(safeMessage(e));
            headerStatus = ProtocolMessageStatusEnum.BAD_RESPONSE;
        }

        ProtocolMessage<RpcResponseEnvelope> responseMessage = new ProtocolMessage<>();
        responseMessage.setHeader(newHeader(
                ProtocolConstant.PROTOCOL_VERSION,
                ProtocolV2Support.CODEC_PROTOBUF_BINARY_ID,
                ProtocolMessageTypeEnum.RESPONSE,
                headerStatus,
                message.getHeader().getRequestId()));
        responseMessage.setBody(response.build());
        write(socket, state, responseMessage, false, requestCompleted);
    }

    private String safeMessage(Exception exception) {
        String message = exception.getMessage();
        return message == null || message.trim().isEmpty()
                ? exception.getClass().getSimpleName()
                : message;
    }

    private long parseDeadline(RpcRequestEnvelope request) {
        String value = request.getAttachmentsMap().get("rpc-deadline-epoch-ms");
        if (value == null || value.trim().isEmpty()) {
            return 0L;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("V2 Deadline 格式非法", exception);
        }
    }

    private void sendV2Draining(NetSocket socket,
                                ConnectionState state,
                                ProtocolMessage.Header requestHeader) throws Exception {
        RpcResponseEnvelope response = RpcResponseEnvelope.newBuilder()
                .setStatus(RpcResponseEnvelope.Status.SERVER_DRAINING)
                .setSchemaVersion(ProtocolV2Support.SCHEMA_VERSION_V1)
                .setMessage("服务实例正在优雅下线，请切换其他实例")
                .build();
        ProtocolMessage<RpcResponseEnvelope> responseMessage = new ProtocolMessage<>();
        responseMessage.setHeader(newHeader(
                ProtocolConstant.PROTOCOL_VERSION,
                ProtocolV2Support.CODEC_PROTOBUF_BINARY_ID,
                ProtocolMessageTypeEnum.RESPONSE,
                ProtocolMessageStatusEnum.SERVER_DRAINING,
                requestHeader.getRequestId()));
        responseMessage.setBody(response);
        write(socket, state, responseMessage);
    }

    private void sendV1Draining(NetSocket socket,
                                ConnectionState state,
                                ProtocolMessage.Header requestHeader) throws Exception {
        RpcResponse response = RpcResponse.builder()
                .message("服务实例正在优雅下线，请切换其他实例")
                .build();
        ProtocolMessage<RpcResponse> responseMessage = new ProtocolMessage<>();
        responseMessage.setHeader(newHeader(
                state.negotiated ? state.protocolVersion : requestHeader.getVersion(),
                state.negotiated ? state.serializer : requestHeader.getSerializer(),
                ProtocolMessageTypeEnum.RESPONSE,
                ProtocolMessageStatusEnum.SERVER_DRAINING,
                requestHeader.getRequestId()));
        responseMessage.setBody(response);
        write(socket, state, responseMessage);
    }

    private void handleNegotiation(NetSocket socket,
                                   ConnectionState state,
                                   ProtocolMessage<?> message) throws Exception {
        if (!(message.getBody() instanceof ProtocolNegotiationRequest)) {
            throw new IllegalArgumentException("协商消息体类型非法");
        }
        ProtocolNegotiationRequest request = (ProtocolNegotiationRequest) message.getBody();
        RpcConfig config = RpcApplication.getRpcConfig();
        List<Byte> serverVersions = ProtocolNegotiator.getSupportedProtocolVersions(config);
        List<Byte> serverSerializers = ProtocolNegotiator.toSerializerIds(
                ProtocolNegotiator.getSupportedSerializers(config));

        Byte selectedVersion = ProtocolNegotiator.selectFirstCommonByte(
                request.getProtocolVersions(), serverVersions);
        Byte selectedSerializer = ProtocolNegotiator.selectFirstCommonByte(
                request.getSerializers(), serverSerializers);
        boolean accepted = selectedVersion != null && selectedSerializer != null;
        String resultMessage = accepted
                ? "ok"
                : "没有共同的协议版本或序列化方式";

        if (accepted) {
            state.negotiated = true;
            state.protocolVersion = selectedVersion;
            state.serializer = selectedSerializer;
        }

        ProtocolNegotiationResponse response = new ProtocolNegotiationResponse(
                accepted,
                accepted ? selectedVersion : ProtocolConstant.PROTOCOL_VERSION,
                accepted ? selectedSerializer : (byte) 0,
                resultMessage);
        ProtocolMessage<ProtocolNegotiationResponse> responseMessage = new ProtocolMessage<>();
        responseMessage.setHeader(newHeader(
                response.getProtocolVersion(),
                response.getSerializer(),
                ProtocolMessageTypeEnum.NEGOTIATE_ACK,
                accepted ? ProtocolMessageStatusEnum.OK : ProtocolMessageStatusEnum.BAD_REQUEST,
                message.getHeader().getRequestId()));
        responseMessage.setBody(response);
        write(socket, state, responseMessage, !accepted);
    }

    private void handleRequest(NetSocket socket,
                               ConnectionState state,
                               ProtocolMessage<RpcRequest> message,
                               Runnable requestCompleted) throws Exception {
        ProtocolMessage.Header requestHeader = message.getHeader();

        RpcResponse response;
        ProtocolMessageStatusEnum status;
        try {
            RpcRequest rpcRequest = message.getBody();
            ProviderFilterContext filterContext = new ProviderFilterContext(
                    rpcRequest.getServiceName(),
                    rpcRequest.getMethodName(),
                    requestHeader.getRequestId(),
                    rpcRequest.getDeadlineEpochMillis());
            MethodInvocationResult invocationResult = (MethodInvocationResult)
                    ProviderFilterPipeline.invoke(
                            filterContext,
                            ignored -> invokeJavaMethod(rpcRequest));
            response = RpcResponse.builder()
                    .data(invocationResult.result)
                    .dataType(invocationResult.returnType)
                    .message("ok")
                    .build();
            status = ProtocolMessageStatusEnum.OK;
        } catch (RateLimitExceededException e) {
            response = RpcResponse.builder().message(safeMessage(e)).build();
            status = ProtocolMessageStatusEnum.RATE_LIMITED;
        } catch (RpcDeadlineExceededException e) {
            response = RpcResponse.builder().message(safeMessage(e)).build();
            status = ProtocolMessageStatusEnum.DEADLINE_EXCEEDED;
        } catch (IllegalArgumentException e) {
            response = RpcResponse.builder().message(safeMessage(e)).build();
            status = ProtocolMessageStatusEnum.BAD_REQUEST;
        } catch (Exception e) {
            Throwable cause = e instanceof InvocationTargetException
                    && ((InvocationTargetException) e).getTargetException() != null
                    ? ((InvocationTargetException) e).getTargetException()
                    : e;
            response = RpcResponse.builder()
                    .message(cause.getMessage())
                    .build();
            status = ProtocolMessageStatusEnum.BAD_RESPONSE;
        }

        ProtocolMessage<RpcResponse> responseMessage = new ProtocolMessage<>();
        responseMessage.setHeader(newHeader(
                state.protocolVersion,
                state.serializer,
                ProtocolMessageTypeEnum.RESPONSE,
                status,
                requestHeader.getRequestId()));
        responseMessage.setBody(response);
        write(socket, state, responseMessage, false, requestCompleted);
    }

    private MethodInvocationResult invokeJavaMethod(RpcRequest rpcRequest) throws Exception {
        Class<?> implClass = LocalRegistry.get(rpcRequest.getServiceName());
        if (implClass == null) {
            throw new IllegalStateException("未找到本地服务: " + rpcRequest.getServiceName());
        }
        Method method = implClass.getMethod(
                rpcRequest.getMethodName(), rpcRequest.getParameterTypes());
        Object result = method.invoke(implClass.newInstance(), rpcRequest.getArgs());
        return new MethodInvocationResult(result, method.getReturnType());
    }

    private boolean ensureConnectionCapability(ConnectionState state, ProtocolMessage.Header requestHeader) {
        RpcConfig config = RpcApplication.getRpcConfig();
        List<Byte> serverVersions = ProtocolNegotiator.getSupportedProtocolVersions(config);
        List<Byte> serverSerializers = ProtocolNegotiator.toSerializerIds(
                ProtocolNegotiator.getSupportedSerializers(config));

        if (!state.negotiated) {
            // 兼容滚动升级期间未实现握手的旧客户端。
            if (!serverVersions.contains(requestHeader.getVersion())
                    || !serverSerializers.contains(requestHeader.getSerializer())) {
                return false;
            }
            state.protocolVersion = requestHeader.getVersion();
            state.serializer = requestHeader.getSerializer();
            return true;
        }
        return serverVersions.contains(state.protocolVersion)
                && serverSerializers.contains(state.serializer)
                && state.protocolVersion == requestHeader.getVersion()
                && state.serializer == requestHeader.getSerializer();
    }

    private void sendError(NetSocket socket,
                           ConnectionState state,
                           ProtocolMessage.Header requestHeader,
                           String errorMessage,
                           Runnable requestCompleted) throws Exception {
        RpcResponse response = RpcResponse.builder()
                .message(errorMessage)
                .build();
        ProtocolMessage<RpcResponse> responseMessage = new ProtocolMessage<>();
        responseMessage.setHeader(newHeader(
                state.negotiated ? state.protocolVersion : requestHeader.getVersion(),
                state.negotiated ? state.serializer : requestHeader.getSerializer(),
                ProtocolMessageTypeEnum.RESPONSE,
                ProtocolMessageStatusEnum.BAD_REQUEST,
                requestHeader.getRequestId()));
        responseMessage.setBody(response);
        write(socket, state, responseMessage, false, requestCompleted);
    }

    private ProtocolMessage.Header newHeader(byte version,
                                             byte serializer,
                                             ProtocolMessageTypeEnum type,
                                             ProtocolMessageStatusEnum status,
                                             long requestId) {
        ProtocolMessage.Header header = new ProtocolMessage.Header();
        header.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
        header.setVersion(version);
        header.setSerializer(serializer);
        header.setType((byte) type.getKey());
        header.setStatus((byte) status.getValue());
        header.setRequestId(requestId);
        return header;
    }

    private void write(NetSocket socket,
                       ConnectionState state,
                       ProtocolMessage<?> message) throws Exception {
        write(socket, state, message, false);
    }

    private void write(NetSocket socket,
                       ConnectionState state,
                       ProtocolMessage<?> message,
                       boolean closeAfterWrite) throws Exception {
        write(socket, state, message, closeAfterWrite, null);
    }

    private void write(NetSocket socket,
                       ConnectionState state,
                       ProtocolMessage<?> message,
                       boolean closeAfterWrite,
                       Runnable writeCompleted) throws Exception {
        Buffer encoded = ProtocolMessageEncoder.encode(message);
        socket.write(encoded, result -> {
            try {
                if (result.failed()) {
                    System.err.println("RPC 响应发送失败: " + result.cause().getMessage());
                }
                if (result.failed() || closeAfterWrite) {
                    socket.close();
                }
            } finally {
                if (writeCompleted != null) {
                    writeCompleted.run();
                }
            }
        });
        try {
            state.writeQueueWaterMark.afterWrite();
        } catch (RuntimeException exception) {
            // 响应已提交给 Netty，不能向上传播后再次释放同一个在途请求许可。
            System.err.println("RPC 写队列背压状态更新失败: " + exception.getMessage());
        }
    }

    /** 第三阶段：拒绝后续业务请求，但继续处理握手和心跳并返回可识别的 draining 状态。 */
    public void beginDraining() {
        requestTracker.stopAcceptingRequests();
    }

    public boolean awaitInFlightRequests(long timeoutMillis) throws InterruptedException {
        return requestTracker.awaitDrained(Math.max(0L, timeoutMillis), TimeUnit.MILLISECONDS);
    }

    public long getInFlightRequestCount() {
        return requestTracker.getInFlightRequests();
    }

    public int getActiveConnectionCount() {
        return connections.size();
    }

    public long getRejectedDuringDrainCount() {
        return rejectedDuringDrain.get();
    }

    /** 第四阶段：关闭仍然复用中的长连接。 */
    public CompletableFuture<Void> closeConnections() {
        List<NetSocket> snapshot = new ArrayList<>(connections);
        if (snapshot.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        AtomicInteger remaining = new AtomicInteger(snapshot.size());
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        for (NetSocket socket : snapshot) {
            socket.close(closeResult -> {
                if (closeResult.failed()) {
                    firstFailure.compareAndSet(null, closeResult.cause());
                }
                if (remaining.decrementAndGet() == 0) {
                    Throwable failure = firstFailure.get();
                    if (failure == null) {
                        result.complete(null);
                    } else {
                        result.completeExceptionally(failure);
                    }
                }
            });
        }
        return result;
    }

    private static final class ConnectionState {
        private final WriteQueueWaterMarkController writeQueueWaterMark;
        private boolean negotiated;
        private byte protocolVersion;
        private byte serializer;

        private ConnectionState(WriteQueueWaterMarkController writeQueueWaterMark) {
            this.writeQueueWaterMark = writeQueueWaterMark;
        }

        private void close() {
            writeQueueWaterMark.close();
        }
    }

    private static final class MethodInvocationResult {
        private final Object result;
        private final Class<?> returnType;

        private MethodInvocationResult(Object result, Class<?> returnType) {
            this.result = result;
            this.returnType = returnType;
        }
    }
}
