package server.tcp;

import cn.hutool.core.util.IdUtil;
import config.RpcApplication;
import config.RpcConfig;
import model.RpcRequest;
import model.RpcResponse;
import model.ServiceMetaInfo;
import protocol.ProtocolConstant;
import protocol.ProtocolEndpointRole;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.ProtocolNegotiationException;
import protocol.ProtocolNegotiationRequest;
import protocol.ProtocolNegotiationResponse;
import protocol.ProtocolNegotiator;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * Java 动态代理模式 TCP 客户端门面。
 *
 * <p>底层连接池、多路复用、时间轮超时、写队列背压与孤儿响应丢弃全部委托给
 * {@link VertxTcpTransport}，本类仅负责能力协商策略、请求帧构造与响应解包。</p>
 */
public final class VertxTcpClient {

    private static final String POOL_PREFIX = "java|";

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

        boolean providerDeclaredCapabilities =
                serviceMetaInfo.getSupportedSerializers() != null
                        && !serviceMetaInfo.getSupportedSerializers().isEmpty()
                        && serviceMetaInfo.getSupportedProtocolVersions() != null
                        && !serviceMetaInfo.getSupportedProtocolVersions().isEmpty();

        VertxTcpTransport.ConnectionSpec spec = new JavaConnectionSpec(
                serviceMetaInfo, serializers, versions, providerDeclaredCapabilities);

        ProtocolMessage<?> responseMessage = VertxTcpTransport.send(
                serviceMetaInfo,
                spec,
                (capability, requestId) -> new ProtocolMessage<>(
                        newHeader(capability.protocolVersion, capability.serializer,
                                ProtocolMessageTypeEnum.REQUEST, requestId),
                        rpcRequest),
                rpcRequest.getDeadlineEpochMillis());

        if (ProtocolMessageTypeEnum.getEnumByKey(responseMessage.getHeader().getType())
                != ProtocolMessageTypeEnum.RESPONSE
                || !(responseMessage.getBody() instanceof RpcResponse)) {
            throw new ExecutionException(new IllegalStateException("收到非法 RPC 响应"));
        }
        RpcResponse rpcResponse = (RpcResponse) responseMessage.getBody();
        ProtocolMessageStatusEnum responseStatus = ProtocolMessageStatusEnum.getEnumByValue(
                responseMessage.getHeader().getStatus());
        VertxTcpTransport.checkCommonStatus(responseStatus, rpcResponse.getMessage());
        if (responseStatus != ProtocolMessageStatusEnum.OK) {
            throw new ExecutionException(new IllegalStateException(
                    "RPC 服务端调用失败: " + rpcResponse.getMessage(), rpcResponse.getException()));
        }
        return rpcResponse;
    }

    /**
     * 配置或服务元数据变更时主动清理 Java 链路连接，下次请求会重新握手。
     */
    public static void clearConnections() {
        VertxTcpTransport.clearConnections(POOL_PREFIX);
    }

    /**
     * 消费端进程退出时释放底层传输资源。
     */
    public static CompletableFuture<Void> shutdown() {
        return VertxTcpTransport.shutdown();
    }

    static int getConnectionCount() {
        return VertxTcpTransport.getConnectionCount(POOL_PREFIX);
    }

    static long getPendingTimeoutCount() {
        return VertxTcpTransport.getPendingTimeoutCount();
    }

    static int getPendingRequestCount() {
        return VertxTcpTransport.getPendingRequestCount(POOL_PREFIX);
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

    private static Throwable unwrapCompletionFailure(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static final class JavaConnectionSpec implements VertxTcpTransport.ConnectionSpec {

        private final String poolKey;
        private final List<String> serializers;
        private final List<Byte> versions;
        private final boolean providerDeclaredCapabilities;

        private JavaConnectionSpec(ServiceMetaInfo serviceMetaInfo,
                                   List<String> serializers,
                                   List<Byte> versions,
                                   boolean providerDeclaredCapabilities) {
            this.serializers = serializers;
            this.versions = versions;
            this.providerDeclaredCapabilities = providerDeclaredCapabilities;
            this.poolKey = POOL_PREFIX
                    + serviceMetaInfo.getServiceHost() + ":" + serviceMetaInfo.getServicePort()
                    + "|" + ProtocolNegotiator.joinSerializers(serializers)
                    + "|" + ProtocolNegotiator.joinProtocolVersions(versions)
                    + "|" + (providerDeclaredCapabilities ? "negotiated" : "legacy");
        }

        @Override
        public String poolKey() {
            return poolKey;
        }

        @Override
        public ProtocolEndpointRole endpointRole() {
            return ProtocolEndpointRole.CLIENT;
        }

        @Override
        public CompletableFuture<VertxTcpTransport.NegotiatedCapability> handshake(
                VertxTcpTransport.TransportConnection connection) {
            List<Byte> serializerIds = ProtocolNegotiator.toSerializerIds(serializers);
            if (!providerDeclaredCapabilities) {
                // 滚动升级兼容：旧提供者没有能力元数据，也不认识 NEGOTIATE 消息。
                return CompletableFuture.completedFuture(new VertxTcpTransport.NegotiatedCapability(
                        versions.get(0), serializerIds.get(0), false));
            }
            long requestId = IdUtil.getSnowflakeNextId();
            ProtocolNegotiationRequest request = new ProtocolNegotiationRequest(versions, serializerIds);
            ProtocolMessage<ProtocolNegotiationRequest> message = new ProtocolMessage<>(
                    newHeader(ProtocolConstant.PROTOCOL_VERSION, (byte) 0,
                            ProtocolMessageTypeEnum.NEGOTIATE, requestId),
                    request);
            RpcConfig config = RpcApplication.getRpcConfig();
            return connection.sendControlMessage(
                    message, requestId, config.getNegotiationTimeoutMillis(), "RPC 连接协商超时")
                    .handle((responseMessage, throwable) -> {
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
                        return new VertxTcpTransport.NegotiatedCapability(
                                response.getProtocolVersion(), response.getSerializer(), true);
                    });
        }
    }
}
