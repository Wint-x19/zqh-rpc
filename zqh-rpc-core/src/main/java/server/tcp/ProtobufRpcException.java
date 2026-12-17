package server.tcp;

import protocol.protobuf.generated.RpcResponseEnvelope;

/**
 * 语言无关的 Protobuf RPC 错误，不携带服务端 Java Exception 对象。
 */
public class ProtobufRpcException extends RuntimeException {

    private final RpcResponseEnvelope.Status status;

    public ProtobufRpcException(RpcResponseEnvelope.Status status, String message) {
        super(message);
        this.status = status;
    }

    public RpcResponseEnvelope.Status getStatus() {
        return status;
    }
}
