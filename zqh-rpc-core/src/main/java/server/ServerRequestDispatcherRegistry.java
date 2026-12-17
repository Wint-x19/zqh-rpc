package server;

import com.google.protobuf.Message;
import config.RpcApplication;
import config.RpcConfig;
import filter.RpcDeadlineExceededException;
import filter.provider.ProviderFilterContext;
import filter.provider.ProviderFilterPipeline;
import model.RpcRequest;
import model.RpcResponse;
import protocol.ProtocolConstant;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageSerializerEnum;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.ProtocolNegotiator;
import protocol.protobuf.ProtobufProtocolSupport;
import protocol.protobuf.ProtobufServiceRegistry;
import protocol.protobuf.generated.RpcRequestEnvelope;
import protocol.protobuf.generated.RpcResponseEnvelope;
import ratelimit.RateLimitExceededException;
import registry.LocalRegistry;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * 服务端内置请求分发器注册表（Java 动态代理模式 / Protobuf 跨语言模式）。
 */
final class ServerRequestDispatcherRegistry {

    private static final List<ServerRequestDispatcher> DISPATCHERS = Collections.unmodifiableList(Arrays.asList(
            new ProtobufRequestDispatcher(),
            new JavaRequestDispatcher()));

    private ServerRequestDispatcherRegistry() {
    }

    static ServerRequestDispatcher resolve(byte serializerId) {
        for (ServerRequestDispatcher dispatcher : DISPATCHERS) {
            if (dispatcher.supports(serializerId)) {
                return dispatcher;
            }
        }
        throw new IllegalArgumentException("未找到支持该编码的服务端分发器: " + serializerId);
    }

    static ProtocolMessage.Header newHeader(byte version,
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

    private static String safeMessage(Exception exception) {
        String message = exception.getMessage();
        return message == null || message.trim().isEmpty()
                ? exception.getClass().getSimpleName()
                : message;
    }

    private static final class JavaRequestDispatcher implements ServerRequestDispatcher {

        @Override
        public boolean supports(byte serializerId) {
            return ProtocolMessageSerializerEnum.getEnumByKey(serializerId) != null;
        }

        @Override
        public boolean validateConnectionCapability(TcpServerHandler.ConnectionState state,
                                                    ProtocolMessage.Header requestHeader) {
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

        @Override
        public ProtocolMessage<?> buildDrainingResponse(TcpServerHandler.ConnectionState state,
                                                        ProtocolMessage.Header requestHeader) {
            return buildStatusResponse(state, requestHeader,
                    ProtocolMessageStatusEnum.SERVER_DRAINING,
                    "服务实例正在优雅下线，请切换其他实例");
        }

        @Override
        public ProtocolMessage<?> buildCapabilityMismatchResponse(TcpServerHandler.ConnectionState state,
                                                                  ProtocolMessage.Header requestHeader) {
            return buildStatusResponse(state, requestHeader,
                    ProtocolMessageStatusEnum.BAD_REQUEST,
                    "请求使用的协议版本或序列化方式与连接协商结果不一致");
        }

        @Override
        public ProtocolMessage<?> buildOverloadResponse(TcpServerHandler.ConnectionState state,
                                                        ProtocolMessage.Header requestHeader,
                                                        String message) {
            return buildStatusResponse(state, requestHeader,
                    ProtocolMessageStatusEnum.RATE_LIMITED,
                    message);
        }

        @Override
        public ProtocolMessage<?> handleBusinessRequest(TcpServerHandler.ConnectionState state,
                                                        ProtocolMessage<?> requestMessage) {
            if (!(requestMessage.getBody() instanceof RpcRequest)) {
                throw new IllegalArgumentException("服务端收到非法消息体");
            }
            ProtocolMessage.Header requestHeader = requestMessage.getHeader();
            RpcRequest rpcRequest = (RpcRequest) requestMessage.getBody();

            RpcResponse response;
            ProtocolMessageStatusEnum status;
            try {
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

            return new ProtocolMessage<>(
                    newHeader(
                            state.protocolVersion,
                            state.serializer,
                            ProtocolMessageTypeEnum.RESPONSE,
                            status,
                            requestHeader.getRequestId()),
                    response);
        }

        private ProtocolMessage<RpcResponse> buildStatusResponse(TcpServerHandler.ConnectionState state,
                                                                 ProtocolMessage.Header requestHeader,
                                                                 ProtocolMessageStatusEnum status,
                                                                 String message) {
            RpcResponse response = RpcResponse.builder()
                    .message(message)
                    .build();
            return new ProtocolMessage<>(
                    newHeader(
                            state.negotiated ? state.protocolVersion : requestHeader.getVersion(),
                            state.negotiated ? state.serializer : requestHeader.getSerializer(),
                            ProtocolMessageTypeEnum.RESPONSE,
                            status,
                            requestHeader.getRequestId()),
                    response);
        }

        private MethodInvocationResult invokeJavaMethod(RpcRequest rpcRequest) throws Exception {
            Object serviceInstance = LocalRegistry.getServiceInstance(rpcRequest.getServiceName());
            if (serviceInstance == null) {
                throw new IllegalStateException("未找到本地服务: " + rpcRequest.getServiceName());
            }
            Method method = LocalRegistry.getMethod(
                    rpcRequest.getServiceName(),
                    rpcRequest.getMethodName(),
                    rpcRequest.getParameterTypes());
            Object result = method.invoke(serviceInstance, rpcRequest.getArgs());
            return new MethodInvocationResult(result, method.getReturnType());
        }
    }

    private static final class ProtobufRequestDispatcher implements ServerRequestDispatcher {

        @Override
        public boolean supports(byte serializerId) {
            return serializerId == ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID;
        }

        @Override
        public boolean validateConnectionCapability(TcpServerHandler.ConnectionState state,
                                                    ProtocolMessage.Header requestHeader) {
            // Protobuf 链路固定使用 version=1 与 codec=4，已在 16B Header 校验通过。
            return true;
        }

        @Override
        public ProtocolMessage<?> buildDrainingResponse(TcpServerHandler.ConnectionState state,
                                                        ProtocolMessage.Header requestHeader) {
            return buildEnvelopeResponse(
                    requestHeader.getRequestId(),
                    ProtocolMessageStatusEnum.SERVER_DRAINING,
                    RpcResponseEnvelope.Status.SERVER_DRAINING,
                    "服务实例正在优雅下线，请切换其他实例");
        }

        @Override
        public ProtocolMessage<?> buildCapabilityMismatchResponse(TcpServerHandler.ConnectionState state,
                                                                  ProtocolMessage.Header requestHeader) {
            return buildEnvelopeResponse(
                    requestHeader.getRequestId(),
                    ProtocolMessageStatusEnum.BAD_REQUEST,
                    RpcResponseEnvelope.Status.BAD_REQUEST,
                    "Protobuf 请求能力不匹配");
        }

        @Override
        public ProtocolMessage<?> buildOverloadResponse(TcpServerHandler.ConnectionState state,
                                                        ProtocolMessage.Header requestHeader,
                                                        String message) {
            return buildEnvelopeResponse(
                    requestHeader.getRequestId(),
                    ProtocolMessageStatusEnum.RATE_LIMITED,
                    RpcResponseEnvelope.Status.RATE_LIMITED,
                    message);
        }

        @Override
        public ProtocolMessage<?> handleBusinessRequest(TcpServerHandler.ConnectionState state,
                                                        ProtocolMessage<?> requestMessage) {
            if (!(requestMessage.getBody() instanceof RpcRequestEnvelope)) {
                throw new IllegalArgumentException("服务端收到非法 Protobuf 消息体");
            }
            ProtocolMessage.Header requestHeader = requestMessage.getHeader();
            RpcRequestEnvelope request = (RpcRequestEnvelope) requestMessage.getBody();
            RpcResponseEnvelope.Builder response = RpcResponseEnvelope.newBuilder();
            ProtocolMessageStatusEnum headerStatus = ProtocolMessageStatusEnum.OK;
            try {
                if (!ProtobufProtocolSupport.SCHEMA_VERSION_1.equals(request.getSchemaVersion())) {
                    throw new IllegalArgumentException("不支持的 Protobuf Schema 版本: "
                            + request.getSchemaVersion());
                }
                ProviderFilterContext filterContext = new ProviderFilterContext(
                        request.getService(),
                        request.getMethod(),
                        requestHeader.getRequestId(),
                        parseDeadline(request));
                Message result = (Message) ProviderFilterPipeline.invoke(
                        filterContext,
                        ignored -> ProtobufServiceRegistry.invoke(request));
                response.setStatus(RpcResponseEnvelope.Status.OK)
                        .setMessage("ok")
                        .setSchemaVersion(ProtobufProtocolSupport.SCHEMA_VERSION_1)
                        .setResponseType(result.getDescriptorForType().getFullName())
                        .setPayload(result.toByteString());
            } catch (RateLimitExceededException e) {
                response.setStatus(RpcResponseEnvelope.Status.RATE_LIMITED)
                        .setSchemaVersion(ProtobufProtocolSupport.SCHEMA_VERSION_1)
                        .setMessage(safeMessage(e));
                headerStatus = ProtocolMessageStatusEnum.RATE_LIMITED;
            } catch (RpcDeadlineExceededException e) {
                response.setStatus(RpcResponseEnvelope.Status.DEADLINE_EXCEEDED)
                        .setSchemaVersion(ProtobufProtocolSupport.SCHEMA_VERSION_1)
                        .setMessage(safeMessage(e));
                headerStatus = ProtocolMessageStatusEnum.DEADLINE_EXCEEDED;
            } catch (NoSuchElementException e) {
                response.setStatus(RpcResponseEnvelope.Status.NOT_FOUND)
                        .setSchemaVersion(ProtobufProtocolSupport.SCHEMA_VERSION_1)
                        .setMessage(safeMessage(e));
                headerStatus = ProtocolMessageStatusEnum.BAD_REQUEST;
            } catch (IllegalArgumentException e) {
                response.setStatus(RpcResponseEnvelope.Status.BAD_REQUEST)
                        .setSchemaVersion(ProtobufProtocolSupport.SCHEMA_VERSION_1)
                        .setMessage(safeMessage(e));
                headerStatus = ProtocolMessageStatusEnum.BAD_REQUEST;
            } catch (Exception e) {
                response.setStatus(RpcResponseEnvelope.Status.INTERNAL_ERROR)
                        .setSchemaVersion(ProtobufProtocolSupport.SCHEMA_VERSION_1)
                        .setMessage(safeMessage(e));
                headerStatus = ProtocolMessageStatusEnum.BAD_RESPONSE;
            }

            return new ProtocolMessage<>(
                    newHeader(
                            ProtocolConstant.PROTOCOL_VERSION,
                            ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID,
                            ProtocolMessageTypeEnum.RESPONSE,
                            headerStatus,
                            requestHeader.getRequestId()),
                    response.build());
        }

        private ProtocolMessage<RpcResponseEnvelope> buildEnvelopeResponse(long requestId,
                                                                           ProtocolMessageStatusEnum headerStatus,
                                                                           RpcResponseEnvelope.Status bodyStatus,
                                                                           String message) {
            RpcResponseEnvelope response = RpcResponseEnvelope.newBuilder()
                    .setStatus(bodyStatus)
                    .setSchemaVersion(ProtobufProtocolSupport.SCHEMA_VERSION_1)
                    .setMessage(message)
                    .build();
            return new ProtocolMessage<>(
                    newHeader(
                            ProtocolConstant.PROTOCOL_VERSION,
                            ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID,
                            ProtocolMessageTypeEnum.RESPONSE,
                            headerStatus,
                            requestId),
                    response);
        }

        private long parseDeadline(RpcRequestEnvelope request) {
            String value = request.getAttachmentsMap().get("rpc-deadline-epoch-ms");
            if (value == null || value.trim().isEmpty()) {
                return 0L;
            }
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException exception) {
                throw new IllegalArgumentException("Protobuf Deadline 格式非法", exception);
            }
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
