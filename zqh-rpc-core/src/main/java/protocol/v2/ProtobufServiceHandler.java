package protocol.v2;

import com.google.protobuf.Message;

/**
 * V2 服务处理器。业务实现可以是 Java、Python 或任意支持 Protobuf 的语言。
 */
@FunctionalInterface
public interface ProtobufServiceHandler<Req extends Message, Resp extends Message> {

    Resp handle(Req request) throws Exception;
}
