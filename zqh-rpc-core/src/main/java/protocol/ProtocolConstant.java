package protocol;

/**
 * 协议常量
 *
 * @author <a href="https://github.com/liyupi">程序员鱼皮</a>
 * @from <a href="https://yupi.icu">编程导航学习圈</a>
 * @learn <a href="https://codefather.cn">鱼皮的编程宝典</a>
 */
public interface ProtocolConstant {

    /**
     * 消息头长度
     */
    int MESSAGE_HEADER_LENGTH = 17;

    /**
     * 单条消息体上限，防止非法长度导致内存风险。
     */
    int MAX_BODY_LENGTH = 8 * 1024 * 1024;

    /**
     * 协议魔数
     */
    byte PROTOCOL_MAGIC = 0x1;

    /**
     * 协议版本号
     */
    byte PROTOCOL_VERSION = 0x1;

    /**
     * 跨语言 Protobuf 协议版本。V1 仍保留 Java 对象序列化链路。
     */
    byte PROTOCOL_VERSION_V2 = 0x2;
}
