package server.tcp;


import io.vertx.core.Handler;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.parsetools.RecordParser;
import protocol.ProtocolConstant;
import protocol.ProtocolEndpointRole;
import protocol.ProtocolMessageSerializerEnum;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.protobuf.ProtobufProtocolSupport;

/**
 * 装饰者模式（使用 recordParser 对原有的 buffer 处理能力进行增强）
 */
public class TcpBufferHandlerWrapper implements Handler<Buffer> {

    private final RecordParser recordParser;

    public TcpBufferHandlerWrapper(Handler<Buffer> bufferHandler) {
        this(ProtocolEndpointRole.ANY, bufferHandler);
    }

    public TcpBufferHandlerWrapper(ProtocolEndpointRole endpointRole, Handler<Buffer> bufferHandler) {
        ProtocolEndpointRole role = endpointRole == null ? ProtocolEndpointRole.ANY : endpointRole;
        recordParser = initRecordParser(role, bufferHandler);
    }

    @Override
    public void handle(Buffer buffer) {
        recordParser.handle(buffer);
    }

    private RecordParser initRecordParser(ProtocolEndpointRole endpointRole, Handler<Buffer> bufferHandler) {
        // 构造 parser
        RecordParser parser = RecordParser.newFixed(ProtocolConstant.MESSAGE_HEADER_LENGTH);

        parser.setOutput(new Handler<Buffer>() {
            // 初始化
            int size = -1;
            // 一次完整的读取（头 + 体）
            Buffer resultBuffer = Buffer.buffer();

            @Override
            public void handle(Buffer buffer) {
                if (-1 == size) {
                    // 读完 16 字节协议头后立即完成头部合法性校验，避免先缓冲数 MB 消息体
                    validateHeaderBeforeBody(buffer, endpointRole);
                    // 读取消息体长度（偏移 4，4 字节对齐）
                    size = buffer.getInt(ProtocolConstant.BODY_LENGTH_OFFSET);
                    if (size < 0 || size > ProtocolConstant.MAX_BODY_LENGTH) {
                        throw new IllegalArgumentException("消息体长度非法: " + size);
                    }
                    // 写入头信息到结果
                    resultBuffer.appendBuffer(buffer);
                    if (size == 0) {
                        bufferHandler.handle(resultBuffer);
                        parser.fixedSizeMode(ProtocolConstant.MESSAGE_HEADER_LENGTH);
                        size = -1;
                        resultBuffer = Buffer.buffer();
                    } else {
                        parser.fixedSizeMode(size);
                    }
                } else {
                    // 写入体信息到结果
                    resultBuffer.appendBuffer(buffer);
                    // 已拼接为完整 Buffer，执行处理
                    bufferHandler.handle(resultBuffer);
                    // 重置一轮
                    parser.fixedSizeMode(ProtocolConstant.MESSAGE_HEADER_LENGTH);
                    size = -1;
                    resultBuffer = Buffer.buffer();
                }
            }
        });

        return parser;
    }

    private static void validateHeaderBeforeBody(Buffer headerBuffer, ProtocolEndpointRole endpointRole) {
        // 1. 校验魔数
        byte magic = headerBuffer.getByte(0);
        if (magic != ProtocolConstant.PROTOCOL_MAGIC) {
            throw new IllegalArgumentException("消息 magic 非法: " + magic);
        }

        // 2. 校验协议版本是否在合法版本集合内
        byte versionAndType = headerBuffer.getByte(1);
        byte version = (byte) ((versionAndType >>> 4) & 0x0F);
        if (!ProtocolConstant.isSupportedVersion(version)) {
            throw new IllegalArgumentException("不支持的协议版本: " + version);
        }

        // 3. 校验消息类型与状态枚举值
        byte typeKey = (byte) (versionAndType & 0x0F);
        ProtocolMessageTypeEnum messageType = ProtocolMessageTypeEnum.getEnumByKey(typeKey);
        if (messageType == null) {
            throw new IllegalArgumentException("未知的消息类型: " + typeKey);
        }
        byte serializer = headerBuffer.getByte(2);
        byte statusValue = headerBuffer.getByte(3);
        if (ProtocolMessageStatusEnum.getEnumByValue(statusValue) == null) {
            throw new IllegalArgumentException("未知的消息状态: " + statusValue);
        }

        // 4. 校验序列化器枚举值与 Protobuf 组合规则
        boolean isProtobufCodec = serializer == ProtobufProtocolSupport.CODEC_PROTOBUF_BINARY_ID;
        if (isProtobufCodec
                && messageType != ProtocolMessageTypeEnum.REQUEST
                && messageType != ProtocolMessageTypeEnum.RESPONSE) {
            throw new IllegalArgumentException("Protobuf 协议仅支持 REQUEST/RESPONSE 消息类型: " + messageType);
        }
        if ((messageType == ProtocolMessageTypeEnum.REQUEST || messageType == ProtocolMessageTypeEnum.RESPONSE)
                && !isProtobufCodec
                && ProtocolMessageSerializerEnum.getEnumByKey(serializer) == null) {
            throw new IllegalArgumentException("未知的序列化器类型: " + serializer);
        }

        // 5. 校验收发角色方向与端点组合约束
        switch (endpointRole) {
            case SERVER:
                if (messageType != ProtocolMessageTypeEnum.REQUEST
                        && messageType != ProtocolMessageTypeEnum.NEGOTIATE
                        && messageType != ProtocolMessageTypeEnum.HEART_BEAT) {
                    throw new IllegalArgumentException("服务端拒绝非法方向消息类型: " + messageType);
                }
                break;
            case CLIENT:
                if (messageType != ProtocolMessageTypeEnum.RESPONSE
                        && messageType != ProtocolMessageTypeEnum.NEGOTIATE_ACK
                        && messageType != ProtocolMessageTypeEnum.HEART_BEAT) {
                    throw new IllegalArgumentException("客户端拒绝非法方向消息类型: " + messageType);
                }
                if (messageType == ProtocolMessageTypeEnum.RESPONSE && isProtobufCodec) {
                    throw new IllegalArgumentException("Java 客户端不接收 Protobuf 响应帧");
                }
                break;
            case PROTOBUF_CLIENT:
                if (messageType != ProtocolMessageTypeEnum.RESPONSE || !isProtobufCodec) {
                    throw new IllegalArgumentException(
                            "Protobuf 客户端仅接收 Protobuf RESPONSE 帧, type="
                                    + messageType + ", serializer=" + serializer);
                }
                break;
            case ANY:
            default:
                break;
        }
    }
}
