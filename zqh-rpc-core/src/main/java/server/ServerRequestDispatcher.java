package server;

import protocol.ProtocolMessage;

/**
 * 服务端请求分发策略：按消息头 serializer/codec 隔离 Java 动态代理与 Protobuf 跨语言处理差异，
 * 共享 TcpServerHandler 的排空快拒、在途计数、过滤链与写队列背压主干。
 */
interface ServerRequestDispatcher {

    boolean supports(byte serializerId);

    boolean validateConnectionCapability(TcpServerHandler.ConnectionState state,
                                         ProtocolMessage.Header requestHeader);

    ProtocolMessage<?> buildDrainingResponse(TcpServerHandler.ConnectionState state,
                                             ProtocolMessage.Header requestHeader);

    ProtocolMessage<?> buildCapabilityMismatchResponse(TcpServerHandler.ConnectionState state,
                                                       ProtocolMessage.Header requestHeader);

    ProtocolMessage<?> buildOverloadResponse(TcpServerHandler.ConnectionState state,
                                             ProtocolMessage.Header requestHeader,
                                             String message);

    ProtocolMessage<?> handleBusinessRequest(TcpServerHandler.ConnectionState state,
                                             ProtocolMessage<?> requestMessage);
}
