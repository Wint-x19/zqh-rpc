package protocol;

/**
 * 协议帧接收端角色，用于在读完 16 字节协议头后校验消息方向和协议组合规则。
 */
public enum ProtocolEndpointRole {

    /**
     * 服务端：仅接收 REQUEST、NEGOTIATE、HEART_BEAT。
     */
    SERVER,

    /**
     * Java 序列化客户端：仅接收 RESPONSE（非 Protobuf）、NEGOTIATE_ACK、HEART_BEAT。
     */
    CLIENT,

    /**
     * Protobuf 客户端：仅接收使用 Protobuf Codec 的 RESPONSE。
     */
    PROTOBUF_CLIENT,

    /**
     * 不限制收发角色方向（仅校验魔数、版本、枚举合法性与 V2 组合规则）。
     */
    ANY
}
