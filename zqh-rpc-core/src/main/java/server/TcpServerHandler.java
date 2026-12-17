package server;

import backpressure.WriteQueueWaterMarkController;
import config.RpcApplication;
import config.RpcConfig;
import io.vertx.core.Context;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.net.NetSocket;
import lifecycle.InFlightRequestTracker;
import protocol.ProtocolConstant;
import protocol.ProtocolEndpointRole;
import protocol.ProtocolMessage;
import protocol.ProtocolMessageDecoder;
import protocol.ProtocolMessageEncoder;
import protocol.ProtocolMessageStatusEnum;
import protocol.ProtocolMessageTypeEnum;
import protocol.ProtocolNegotiationRequest;
import protocol.ProtocolNegotiationResponse;
import protocol.ProtocolNegotiator;
import server.tcp.TcpBufferHandlerWrapper;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * TCP 服务端连接处理器。
 *
 * <p>统一承载 16B Header-First 排空/能力快拒、在途请求计数、连接级写队列背压与策略化请求分发；
 * 当 {@code serverWorkerThreads == 0} 时在 EventLoop 直跑保持微秒级延迟，
 * 当 {@code serverWorkerThreads > 0} 时将业务调用投递到有界工作线程池隔离阻塞 IO。</p>
 */
public class TcpServerHandler implements Handler<NetSocket> {

    private final InFlightRequestTracker requestTracker = new InFlightRequestTracker();
    private final Set<NetSocket> connections = ConcurrentHashMap.newKeySet();
    private final AtomicLong rejectedDuringDrain = new AtomicLong();
    private final ExecutorService businessExecutor;

    public TcpServerHandler() {
        this(createWorkerExecutor(RpcApplication.getRpcConfig()));
    }

    TcpServerHandler(ExecutorService businessExecutor) {
        this.businessExecutor = businessExecutor;
    }

    private static ExecutorService createWorkerExecutor(RpcConfig config) {
        if (config == null || config.getServerWorkerThreads() <= 0) {
            return null;
        }
        int threads = config.getServerWorkerThreads();
        int queueCapacity = Math.max(1, config.getServerWorkerQueueCapacity());
        AtomicInteger threadIndex = new AtomicInteger(1);
        ThreadFactory factory = runnable -> {
            Thread thread = new Thread(runnable, "rpc-server-worker-" + threadIndex.getAndIncrement());
            thread.setDaemon(true);
            return thread;
        };
        return new ThreadPoolExecutor(
                threads,
                threads,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                factory,
                new ThreadPoolExecutor.AbortPolicy());
    }

    @Override
    public void handle(NetSocket netSocket) {
        RpcConfig config = RpcApplication.getRpcConfig();
        final ConnectionState state;
        try {
            state = new ConnectionState(
                    Vertx.currentContext(),
                    new WriteQueueWaterMarkController(
                            netSocket,
                            config.isIoBackpressureEnabled(),
                            config.getServerWriteQueueHighWaterMarkBytes(),
                            true));
        } catch (RuntimeException exception) {
            System.err.println("RPC 服务端写队列水位配置非法: " + exception.getMessage());
            netSocket.close();
            return;
        }
        connections.add(netSocket);
        TcpBufferHandlerWrapper wrapper = new TcpBufferHandlerWrapper(
                ProtocolEndpointRole.SERVER,
                buffer -> handleMessage(netSocket, state, buffer));
        netSocket.handler(buffer -> {
            try {
                wrapper.handle(buffer);
            } catch (RuntimeException e) {
                System.err.println("RPC TCP 协议头校验失败: " + e.getMessage());
                state.close();
                netSocket.close();
            }
        });
        netSocket.exceptionHandler(throwable -> {
            System.err.println("RPC TCP 连接异常: " + throwable.getMessage());
            state.close();
            netSocket.close();
        });
        netSocket.closeHandler(ignored -> {
            state.close();
            connections.remove(netSocket);
        });
    }

    private void handleMessage(NetSocket socket, ConnectionState state, Buffer buffer) {
        try {
            // 第一步：仅解析 16B Header，排空、心跳和能力不匹配均无需反序列化 Body
            ProtocolMessage.Header header = ProtocolMessageDecoder.decodeHeader(buffer);
            ProtocolMessageTypeEnum type = ProtocolMessageTypeEnum.getEnumByKey(header.getType());
            if (type == ProtocolMessageTypeEnum.HEART_BEAT) {
                return;
            }
            if (type == ProtocolMessageTypeEnum.NEGOTIATE) {
                ProtocolMessage<?> protocolMessage = ProtocolMessageDecoder.decodeBody(header, buffer);
                handleNegotiation(socket, state, protocolMessage);
                return;
            }
            if (type != ProtocolMessageTypeEnum.REQUEST) {
                throw new IllegalArgumentException("服务端收到非法消息类型: " + type);
            }

            ServerRequestDispatcher dispatcher =
                    ServerRequestDispatcherRegistry.resolve(header.getSerializer());
            if (!requestTracker.tryAcquire()) {
                rejectedDuringDrain.incrementAndGet();
                // 排空期间仅凭 16B Header 直接零反序列化回复 SERVER_DRAINING
                write(socket, state, dispatcher.buildDrainingResponse(state, header));
                return;
            }
            if (!dispatcher.validateConnectionCapability(state, header)) {
                // 能力不匹配时仅凭 16B Header 直接零反序列化回复 BAD_REQUEST
                try {
                    write(socket, state,
                            dispatcher.buildCapabilityMismatchResponse(state, header),
                            false,
                            requestTracker::release);
                } catch (Exception exception) {
                    requestTracker.release();
                    throw exception;
                }
                return;
            }

            try {
                ProtocolMessage<?> protocolMessage = ProtocolMessageDecoder.decodeBody(header, buffer);
                executeRequest(socket, state, dispatcher, protocolMessage);
            } catch (Exception exception) {
                requestTracker.release();
                throw exception;
            }
        } catch (Exception e) {
            System.err.println("RPC 协议消息处理失败: " + e.getMessage());
            socket.close();
        }
    }

    private void executeRequest(NetSocket socket,
                                ConnectionState state,
                                ServerRequestDispatcher dispatcher,
                                ProtocolMessage<?> requestMessage) throws Exception {
        if (businessExecutor == null) {
            ProtocolMessage<?> responseMessage = dispatcher.handleBusinessRequest(state, requestMessage);
            write(socket, state, responseMessage, false, requestTracker::release);
            return;
        }
        try {
            businessExecutor.execute(() -> {
                try {
                    ProtocolMessage<?> responseMessage =
                            dispatcher.handleBusinessRequest(state, requestMessage);
                    writeOnEventLoop(socket, state, responseMessage, requestTracker::release);
                } catch (Exception exception) {
                    requestTracker.release();
                    System.err.println("RPC 工作线程处理请求失败: " + exception.getMessage());
                    socket.close();
                }
            });
        } catch (RejectedExecutionException rejected) {
            ProtocolMessage<?> overload = dispatcher.buildOverloadResponse(
                    state, requestMessage.getHeader(), "服务端业务线程池已满，请稍后重试");
            write(socket, state, overload, false, requestTracker::release);
        }
    }

    private void writeOnEventLoop(NetSocket socket,
                                  ConnectionState state,
                                  ProtocolMessage<?> responseMessage,
                                  Runnable writeCompleted) {
        Runnable task = () -> {
            try {
                write(socket, state, responseMessage, false, writeCompleted);
            } catch (Exception exception) {
                writeCompleted.run();
                System.err.println("RPC 响应编码失败: " + exception.getMessage());
                socket.close();
            }
        };
        if (state.vertxContext != null) {
            state.vertxContext.runOnContext(ignored -> task.run());
        } else {
            task.run();
        }
    }

    private void handleNegotiation(NetSocket socket,
                                   ConnectionState state,
                                   ProtocolMessage<?> message) throws Exception {
        if (!(message.getBody() instanceof ProtocolNegotiationRequest)) {
            throw new IllegalArgumentException("协商消息体类型非法");
        }
        ProtocolNegotiationRequest request = (ProtocolNegotiationRequest) message.getBody();
        RpcConfig config = RpcApplication.getRpcConfig();
        List<Byte> serverVersions = ProtocolNegotiator.getSupportedProtocolVersions(config);
        List<Byte> serverSerializers = ProtocolNegotiator.toSerializerIds(
                ProtocolNegotiator.getSupportedSerializers(config));

        Byte selectedVersion = ProtocolNegotiator.selectFirstCommonByte(
                request.getProtocolVersions(), serverVersions);
        Byte selectedSerializer = ProtocolNegotiator.selectFirstCommonByte(
                request.getSerializers(), serverSerializers);
        boolean accepted = selectedVersion != null && selectedSerializer != null;
        String resultMessage = accepted ? "ok" : "没有共同的协议版本或序列化方式";

        if (accepted) {
            state.negotiated = true;
            state.protocolVersion = selectedVersion;
            state.serializer = selectedSerializer;
        }

        ProtocolNegotiationResponse response = new ProtocolNegotiationResponse(
                accepted,
                accepted ? selectedVersion : ProtocolConstant.PROTOCOL_VERSION,
                accepted ? selectedSerializer : (byte) 0,
                resultMessage);
        ProtocolMessage<ProtocolNegotiationResponse> responseMessage = new ProtocolMessage<>(
                ServerRequestDispatcherRegistry.newHeader(
                        response.getProtocolVersion(),
                        response.getSerializer(),
                        ProtocolMessageTypeEnum.NEGOTIATE_ACK,
                        accepted ? ProtocolMessageStatusEnum.OK : ProtocolMessageStatusEnum.BAD_REQUEST,
                        message.getHeader().getRequestId()),
                response);
        write(socket, state, responseMessage, !accepted);
    }

    private void write(NetSocket socket,
                       ConnectionState state,
                       ProtocolMessage<?> message) throws Exception {
        write(socket, state, message, false);
    }

    private void write(NetSocket socket,
                       ConnectionState state,
                       ProtocolMessage<?> message,
                       boolean closeAfterWrite) throws Exception {
        write(socket, state, message, closeAfterWrite, null);
    }

    private void write(NetSocket socket,
                       ConnectionState state,
                       ProtocolMessage<?> message,
                       boolean closeAfterWrite,
                       Runnable writeCompleted) throws Exception {
        Buffer encoded = ProtocolMessageEncoder.encode(message);
        socket.write(encoded, result -> {
            try {
                if (result.failed()) {
                    System.err.println("RPC 响应发送失败: " + result.cause().getMessage());
                }
                if (result.failed() || closeAfterWrite) {
                    socket.close();
                }
            } finally {
                if (writeCompleted != null) {
                    writeCompleted.run();
                }
            }
        });
        try {
            state.writeQueueWaterMark.afterWrite();
        } catch (RuntimeException exception) {
            // 响应已提交给 Netty，不能向上传播后再次释放同一个在途请求许可。
            System.err.println("RPC 写队列背压状态更新失败: " + exception.getMessage());
        }
    }

    /** 第三阶段：拒绝后续业务请求，但继续处理握手和心跳并返回可识别的 draining 状态。 */
    public void beginDraining() {
        requestTracker.stopAcceptingRequests();
    }

    public boolean awaitInFlightRequests(long timeoutMillis) throws InterruptedException {
        return requestTracker.awaitDrained(Math.max(0L, timeoutMillis), TimeUnit.MILLISECONDS);
    }

    public long getInFlightRequestCount() {
        return requestTracker.getInFlightRequests();
    }

    public int getActiveConnectionCount() {
        return connections.size();
    }

    public long getRejectedDuringDrainCount() {
        return rejectedDuringDrain.get();
    }

    /** 第四阶段：关闭仍然复用中的长连接并停止可选业务线程池。 */
    public CompletableFuture<Void> closeConnections() {
        shutdownWorkerPool();
        List<NetSocket> snapshot = new ArrayList<>(connections);
        if (snapshot.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        AtomicInteger remaining = new AtomicInteger(snapshot.size());
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        for (NetSocket socket : snapshot) {
            socket.close(closeResult -> {
                if (closeResult.failed()) {
                    firstFailure.compareAndSet(null, closeResult.cause());
                }
                if (remaining.decrementAndGet() == 0) {
                    Throwable failure = firstFailure.get();
                    if (failure == null) {
                        result.complete(null);
                    } else {
                        result.completeExceptionally(failure);
                    }
                }
            });
        }
        return result;
    }

    void shutdownWorkerPool() {
        if (businessExecutor != null && !businessExecutor.isShutdown()) {
            businessExecutor.shutdown();
        }
    }

    static final class ConnectionState {
        final Context vertxContext;
        final WriteQueueWaterMarkController writeQueueWaterMark;
        boolean negotiated;
        byte protocolVersion;
        byte serializer;

        private ConnectionState(Context vertxContext,
                                WriteQueueWaterMarkController writeQueueWaterMark) {
            this.vertxContext = vertxContext;
            this.writeQueueWaterMark = writeQueueWaterMark;
        }

        private void close() {
            writeQueueWaterMark.close();
        }
    }
}
