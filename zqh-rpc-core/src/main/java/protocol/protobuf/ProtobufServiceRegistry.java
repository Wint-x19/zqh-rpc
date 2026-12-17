package protocol.protobuf;

import com.google.protobuf.Descriptors;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import protocol.protobuf.generated.RpcRequestEnvelope;

import java.util.HashSet;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Protobuf 跨语言本地方法表。网络请求只传 service/method/type/payload，不传 Java Class。
 */
public final class ProtobufServiceRegistry {

    private static final Map<String, MethodBinding<?, ?>> METHODS = new ConcurrentHashMap<>();

    private ProtobufServiceRegistry() {
    }

    @SuppressWarnings("unchecked")
    public static <Req extends Message, Resp extends Message> void register(
            String service,
            String method,
            Req requestPrototype,
            Resp responsePrototype,
            ProtobufServiceHandler<Req, Resp> handler) {
        requireText(service, "service");
        requireText(method, "method");
        if (requestPrototype == null || responsePrototype == null || handler == null) {
            throw new IllegalArgumentException("请求原型、响应原型和 handler 不能为空");
        }
        String key = key(service, method);
        Parser<Req> parser = (Parser<Req>) requestPrototype.getParserForType();
        MethodBinding<Req, Resp> binding = new MethodBinding<>(
                requestPrototype.getDescriptorForType().getFullName(),
                responsePrototype.getDescriptorForType().getFullName(),
                parser,
                handler);
        MethodBinding<?, ?> previous = METHODS.putIfAbsent(key, binding);
        if (previous != null) {
            throw new IllegalStateException("Protobuf 服务方法已注册: " + key);
        }
    }

    public static <Req extends Message, Resp extends Message> void register(
            Descriptors.MethodDescriptor methodDescriptor,
            Req requestPrototype,
            Resp responsePrototype,
            ProtobufServiceHandler<Req, Resp> handler) {
        if (methodDescriptor == null) {
            throw new IllegalArgumentException("methodDescriptor 不能为空");
        }
        if (requestPrototype == null || responsePrototype == null || handler == null) {
            throw new IllegalArgumentException("请求原型、响应原型和 handler 不能为空");
        }
        String requestType = requestPrototype.getDescriptorForType().getFullName();
        String responseType = responsePrototype.getDescriptorForType().getFullName();
        if (!methodDescriptor.getInputType().getFullName().equals(requestType)
                || !methodDescriptor.getOutputType().getFullName().equals(responseType)) {
            throw new IllegalArgumentException("处理器的请求/响应类型与 Protobuf 方法描述不一致");
        }
        register(
                methodDescriptor.getService().getFullName(),
                methodDescriptor.getName(),
                requestPrototype,
                responsePrototype,
                handler);
    }

    public static Message invoke(RpcRequestEnvelope request) throws Exception {
        String key = key(request.getService(), request.getMethod());
        MethodBinding<?, ?> binding = METHODS.get(key);
        if (binding == null) {
            throw new NoSuchElementException("未找到 Protobuf 服务方法: " + key);
        }
        if (!binding.requestType.equals(request.getRequestType())) {
            throw new IllegalArgumentException("请求类型不匹配, expected="
                    + binding.requestType + ", actual=" + request.getRequestType());
        }
        return binding.invoke(request.getPayload().toByteArray());
    }

    public static void remove(String service, String method) {
        METHODS.remove(key(service, method));
    }

    public static void clear() {
        METHODS.clear();
    }

    public static Set<String> services() {
        Set<String> services = new HashSet<>();
        for (String methodKey : METHODS.keySet()) {
            int separator = methodKey.lastIndexOf('/');
            if (separator > 0) {
                services.add(methodKey.substring(0, separator));
            }
        }
        return services;
    }

    static int size() {
        return METHODS.size();
    }

    private static String key(String service, String method) {
        return service + "/" + method;
    }

    private static void requireText(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " 不能为空");
        }
    }

    private static final class MethodBinding<Req extends Message, Resp extends Message> {

        private final String requestType;
        private final String responseType;
        private final Parser<Req> parser;
        private final ProtobufServiceHandler<Req, Resp> handler;

        private MethodBinding(String requestType,
                              String responseType,
                              Parser<Req> parser,
                              ProtobufServiceHandler<Req, Resp> handler) {
            this.requestType = requestType;
            this.responseType = responseType;
            this.parser = parser;
            this.handler = handler;
        }

        private Resp invoke(byte[] payload) throws Exception {
            final Req request;
            try {
                request = parser.parseFrom(payload);
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalArgumentException("Protobuf payload 解析失败", e);
            }
            Resp response = handler.handle(request);
            if (response == null) {
                throw new IllegalStateException("Protobuf 服务处理器不能返回 null");
            }
            if (!responseType.equals(response.getDescriptorForType().getFullName())) {
                throw new IllegalStateException("Protobuf 处理器返回类型不匹配, expected="
                        + responseType + ", actual="
                        + response.getDescriptorForType().getFullName());
            }
            return response;
        }
    }
}
