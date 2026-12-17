package protocol.protobuf;

import com.google.protobuf.Message;

/**
 * Protobuf 跨语言服务处理器。调用方可以是 Java、Python 或任意支持 Protobuf 的语言。
 */
@FunctionalInterface
public interface ProtobufServiceHandler<Req extends Message, Resp extends Message> {

    Resp handle(Req request) throws Exception;
}
