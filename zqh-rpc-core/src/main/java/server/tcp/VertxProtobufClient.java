package server.tcp;

import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import config.RpcApplication;
import filter.RpcDeadlineExceededException;
import lifecycle.ServerDrainingException;
import model.ServiceMetaInfo;
import protocol.ProtocolConstant;
import protocol.ProtocolEndpointRole;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.protobuf.ProtobufProtocolSupport;
import protocol.protobuf.generated.RpcRequestEnvelope;
import protocol.protobuf.generated.RpcResponseEnvelope;
import ratelimit.RateLimitExceededException;

import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Protobuf 跨语言模式 TCP 客户端门面。
 *
 * <p>底层传输能力全部复用于 {@link VertxTcpTransport}，本类仅负责 Protobuf
 * Envelope 组装、类型/Schema 校验与响应反序列化。</p>
 */
public final class VertxProtobufClient {

    private static final String POOL_PREFIX = "protobuf|";
    private static final VertxTcpTransport.NegotiatedCapability FIXED_PROTOBUF_CAPABILITY =
            new VertxTcpTransport.NegotiatedCapability(
                    ProtocolConstant.PROTOCOL_VERSION,
                    ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID,
                    false);

    private VertxProtobufClient() {
    }

    public static <Resp extends Message> Resp doRequest(
            ServiceMetaInfo serviceMetaInfo,
            String service,
            String method,
            Message request,
            Resp responsePrototype) throws InterruptedException, ExecutionException {
        return doRequest(serviceMetaInfo, service, method, request, responsePrototype, 0L);
    }

    public static <Resp extends Message> Resp doRequest(
            ServiceMetaInfo serviceMetaInfo,
            String service,
            String method,
            Message request,
            Resp responsePrototype,
            long deadlineEpochMillis) throws InterruptedException, ExecutionException {
        validateArguments(serviceMetaInfo, service, method, request, responsePrototype);
        long effectiveDeadline = resolveEnvelopeDeadline(deadlineEpochMillis);

        RpcRequestEnvelope requestEnvelope = RpcRequestEnvelope.newBuilder()
                .setService(service)
                .setMethod(method)
                .setRequestType(request.getDescriptorForType().getFullName())
                .setPayload(request.toByteString())
                .setSchemaVersion(ProtobufProtocolSupport.SCHEMA_VERSION_1)
                .putAttachments("rpc-deadline-epoch-ms", Long.toString(effectiveDeadline))
                .build();

        VertxTcpTransport.ConnectionSpec spec = new ProtobufConnectionSpec(serviceMetaInfo);
        ProtocolMessage<?> responseMessage = VertxTcpTransport.send(
                serviceMetaInfo,
                spec,
                (capability, requestId) -> new ProtocolMessage<>(
                        newHeader(ProtocolMessageTypeEnum.REQUEST, requestId),
                        requestEnvelope),
                deadlineEpochMillis);

        if (!(responseMessage.getBody() instanceof RpcResponseEnvelope)
                || ProtocolMessageTypeEnum.getEnumByKey(responseMessage.getHeader().getType())
                != ProtocolMessageTypeEnum.RESPONSE) {
            throw new ExecutionException(new IllegalStateException("收到非法 Protobuf RPC 响应"));
        }
        RpcResponseEnvelope response = (RpcResponseEnvelope) responseMessage.getBody();
        ProtocolMessageStatusEnum headerStatus = ProtocolMessageStatusEnum.getEnumByValue(
                responseMessage.getHeader().getStatus());
        if (headerStatus == ProtocolMessageStatusEnum.RATE_LIMITED
                || response.getStatus() == RpcResponseEnvelope.Status.RATE_LIMITED) {
            throw new ExecutionException(new RateLimitExceededException(response.getMessage()));
        }
        if (headerStatus == ProtocolMessageStatusEnum.DEADLINE_EXCEEDED
                || response.getStatus() == RpcResponseEnvelope.Status.DEADLINE_EXCEEDED) {
            throw new ExecutionException(new RpcDeadlineExceededException(response.getMessage()));
        }
        if (headerStatus == ProtocolMessageStatusEnum.SERVER_DRAINING
                || response.getStatus() == RpcResponseEnvelope.Status.SERVER_DRAINING) {
            throw new ExecutionException(new ServerDrainingException(response.getMessage()));
        }
        if (headerStatus != ProtocolMessageStatusEnum.OK
                || response.getStatus() != RpcResponseEnvelope.Status.OK) {
            throw new ExecutionException(new ProtobufRpcException(
                    response.getStatus(), response.getMessage()));
        }
        if (!ProtobufProtocolSupport.SCHEMA_VERSION_1.equals(response.getSchemaVersion())) {
            throw new ExecutionException(new IllegalStateException(
                    "Protobuf 响应 Schema 版本不匹配: " + response.getSchemaVersion()));
        }

        String expectedType = responsePrototype.getDescriptorForType().getFullName();
        if (!expectedType.equals(response.getResponseType())) {
            throw new ExecutionException(new IllegalStateException(
                    "Protobuf 响应类型不匹配, expected=" + expectedType
                            + ", actual=" + response.getResponseType()));
        }
        return parseResponse(responsePrototype, response);
    }

    public static void clearConnections() {
        VertxTcpTransport.clearConnections(POOL_PREFIX);
    }

    public static CompletableFuture<Void> shutdown() {
        return VertxTcpTransport.shutdown();
    }

    static int getConnectionCount() {
        return VertxTcpTransport.getConnectionCount(POOL_PREFIX);
    }

    static long getPendingTimeoutCount() {
        return VertxTcpTransport.getPendingTimeoutCount();
    }

    private static long resolveEnvelopeDeadline(long deadlineEpochMillis) {
        if (deadlineEpochMillis > 0L) {
            return deadlineEpochMillis;
        }
        long timeoutMillis = RpcApplication.getRpcConfig().getRequestTimeoutMillis();
        long effectiveTimeout = timeoutMillis > 0L ? timeoutMillis : 5000L;
        long now = System.currentTimeMillis();
        return now > Long.MAX_VALUE - effectiveTimeout ? Long.MAX_VALUE : now + effectiveTimeout;
    }

    @SuppressWarnings("unchecked")
    private static <Resp extends Message> Resp parseResponse(
            Resp responsePrototype,
            RpcResponseEnvelope response) throws ExecutionException {
        try {
            Parser<? extends Message> parser = responsePrototype.getParserForType();
            return (Resp) parser.parseFrom(response.getPayload());
        } catch (IOException e) {
            throw new ExecutionException("无法解析 Protobuf RPC 响应", e);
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
        boolean declaredMetadata = metaInfo.getSupportedWireProtocols() != null
                && !metaInfo.getSupportedWireProtocols().isEmpty();
        if (declaredMetadata && !ProtobufProtocolSupport.isCompatible(metaInfo)) {
            throw new IllegalStateException("服务实例不支持 wheel-rpc-protobuf/protobuf/protobuf-binary");
        }
    }

    private static ProtocolMessage.Header newHeader(ProtocolMessageTypeEnum type, long requestId) {
        ProtocolMessage.Header header = new ProtocolMessage.Header();
        header.setMagic(ProtocolConstant.PROTOCOL_MAGIC);
        header.setVersion(ProtocolConstant.PROTOCOL_VERSION);
        header.setSerializer(ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID);
        header.setType((byte) type.getKey());
        header.setStatus((byte) ProtocolMessageStatusEnum.OK.getValue());
        header.setRequestId(requestId);
        return header;
    }

    private static final class ProtobufConnectionSpec implements VertxTcpTransport.ConnectionSpec {

        private final String poolKey;

        private ProtobufConnectionSpec(ServiceMetaInfo metaInfo) {
            this.poolKey = POOL_PREFIX
                    + metaInfo.getServiceHost() + ":" + metaInfo.getServicePort();
        }

        @Override
        public String poolKey() {
            return poolKey;
        }

        @Override
        public ProtocolEndpointRole endpointRole() {
            return ProtocolEndpointRole.PROTOBUF_CLIENT;
        }

        @Override
        public CompletableFuture<VertxTcpTransport.NegotiatedCapability> handshake(
                VertxTcpTransport.TransportConnection connection) {
            return CompletableFuture.completedFuture(FIXED_PROTOBUF_CAPABILITY);
        }
    }
}
