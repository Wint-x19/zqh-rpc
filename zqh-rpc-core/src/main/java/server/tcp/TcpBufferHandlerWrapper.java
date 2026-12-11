package server.tcp;


import io.vertx.core.Handler;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.parsetools.RecordParser;
import protocol.ProtocolConstant;

/**
 * 装饰者模式（使用 recordParser 对原有的 buffer 处理能力进行增强）
 */
public class TcpBufferHandlerWrapper implements Handler<Buffer> {

    private final RecordParser recordParser;

    public TcpBufferHandlerWrapper(Handler<Buffer> bufferHandler) {
        recordParser = initRecordParser(bufferHandler);
    }

    @Override
    public void handle(Buffer buffer) {
        recordParser.handle(buffer);
    }

    private RecordParser initRecordParser(Handler<Buffer> bufferHandler) {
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
                    // 读完 16 字节协议头后先校验 magic，非法魔数立刻抛异常断连，不等消息体
                    byte magic = buffer.getByte(0);
                    if (magic != ProtocolConstant.PROTOCOL_MAGIC) {
                        throw new IllegalArgumentException("消息 magic 非法: " + magic);
                    }
                    // 校验协议版本是否在合法版本集合中，不等消息体
                    byte versionAndType = buffer.getByte(1);
                    byte version = (byte) ((versionAndType >>> 4) & 0x0F);
                    if (!ProtocolConstant.isSupportedVersion(version)) {
                        throw new IllegalArgumentException("不支持的协议版本: " + version);
                    }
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
}
