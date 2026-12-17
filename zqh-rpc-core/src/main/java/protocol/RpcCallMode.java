package protocol;

/**
 * 统一线协议（version=1）下的 RPC 调用模式。
 */
public enum RpcCallMode {

    /**
     * Java 动态代理调用模式（serializer = 0..3，支持连接级能力协商）。
     */
    JAVA_PROXY,

    /**
     * Protobuf IDL 跨语言调用模式（serializer = 4，固定 Protobuf Binary）。
     */
    PROTOBUF
}
