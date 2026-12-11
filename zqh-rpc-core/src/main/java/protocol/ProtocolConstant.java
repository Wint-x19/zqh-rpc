package protocol;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/**
 * 协议常量
 *
 * @author <a href="https://github.com/liyupi">程序员鱼皮</a>
 * @from <a href="https://yupi.icu">编程导航学习圈</a>
 * @learn <a href="https://codefather.cn">鱼皮的编程宝典</a>
 */
public interface ProtocolConstant {

    /**
     * 消息头长度（16 字节对齐布局）
     * [0] magic (1B)
     * [1] version(高4bit) | type(低4bit) (1B)
     * [2] serializer (1B)
     * [3] status (1B)
     * [4..7] bodyLength (4B, 4字节对齐)
     * [8..15] requestId (8B, 8字节对齐)
     */
    int MESSAGE_HEADER_LENGTH = 16;

    /**
     * bodyLength 字段在消息头中的字节偏移（4 字节对齐）
     */
    int BODY_LENGTH_OFFSET = 4;

    /**
     * requestId 字段在消息头中的字节偏移（8 字节对齐）
     */
    int REQUEST_ID_OFFSET = 8;

    /**
     * 单条消息体上限，防止非法长度导致内存风险。
     */
    int MAX_BODY_LENGTH = 8 * 1024 * 1024;

    /**
     * 协议魔数
     */
    byte PROTOCOL_MAGIC = 0x1;

    /**
     * 新协议版本号（4 bit，取值范围 0~15），不兼容旧版 17 字节 V1/V2 协议。
     */
    byte PROTOCOL_VERSION = 0x1;

    /**
     * 当前支持的合法协议版本集合。
     */
    Set<Byte> SUPPORTED_PROTOCOL_VERSIONS = Collections.unmodifiableSet(
            new HashSet<>(Collections.singletonList(PROTOCOL_VERSION)));

    /**
     * 判断协议版本是否合法。
     */
    static boolean isSupportedVersion(byte version) {
        return SUPPORTED_PROTOCOL_VERSIONS.contains(version);
    }
}
