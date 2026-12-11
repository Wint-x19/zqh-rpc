package backpressure;

import io.vertx.core.net.NetSocket;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 连接级写缓冲水位控制器。
 *
 * <p>Vert.x 会把 {@code setWriteQueueMaxSize(high)} 映射为 Netty 的
 * {@code WriteBufferWaterMark(low=high/2, high=high)}。服务端到达高水位时
 * 暂停读取新请求，降到低水位后由 drainHandler 恢复；客户端只读取水位
 * 状态并快速拒绝新请求，避免继续堆积 pending Future。</p>
 */
public final class WriteQueueWaterMarkController {

    private final Transport transport;
    private final boolean enabled;
    private final boolean pauseReadsWhenFull;
    private final AtomicBoolean readsPaused = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public WriteQueueWaterMarkController(NetSocket socket,
                                         boolean enabled,
                                         int highWaterMarkBytes,
                                         boolean pauseReadsWhenFull) {
        this(new NetSocketTransport(socket), enabled, highWaterMarkBytes, pauseReadsWhenFull);
    }

    WriteQueueWaterMarkController(Transport transport,
                                  boolean enabled,
                                  int highWaterMarkBytes,
                                  boolean pauseReadsWhenFull) {
        if (transport == null) {
            throw new IllegalArgumentException("写队列传输对象不能为空");
        }
        if (enabled && highWaterMarkBytes <= 0) {
            throw new IllegalArgumentException("写队列高水位必须大于 0");
        }
        this.transport = transport;
        this.enabled = enabled;
        this.pauseReadsWhenFull = pauseReadsWhenFull;
        if (enabled) {
            transport.setWriteQueueMaxSize(highWaterMarkBytes);
            if (pauseReadsWhenFull) {
                transport.drainHandler(this::onDrain);
            }
        }
    }

    /** 当前连接是否已达到 Netty 写缓冲高水位。 */
    public boolean isWriteQueueFull() {
        return enabled && !closed.get() && transport.writeQueueFull();
    }

    /**
     * 客户端发包前调用。若连接已过载，立即失败且不进入 pendingRequests。
     */
    public void ensureWritable(String connectionName) {
        if (isWriteQueueFull()) {
            throw new IoBackpressureException(
                    "RPC 客户端写队列达到高水位: " + connectionName);
        }
    }

    /**
     * 服务端每次排队写响应后调用；高水位时暂停该连接继续读取请求。
     */
    public void afterWrite() {
        if (!enabled || !pauseReadsWhenFull || closed.get() || !transport.writeQueueFull()) {
            return;
        }
        if (readsPaused.compareAndSet(false, true)) {
            transport.pauseReads();
            // 防止“检查到满”与“真正暂停”之间恰好已经排空而错过 drain 事件。
            if (!transport.writeQueueFull() && readsPaused.compareAndSet(true, false)) {
                transport.resumeReads();
            }
        }
    }

    public void close() {
        closed.set(true);
        readsPaused.set(false);
    }

    boolean areReadsPaused() {
        return readsPaused.get();
    }

    private void onDrain() {
        if (!closed.get() && pauseReadsWhenFull
                && readsPaused.compareAndSet(true, false)) {
            transport.resumeReads();
        }
    }

    interface Transport {
        void setWriteQueueMaxSize(int maxSize);

        boolean writeQueueFull();

        void drainHandler(Runnable handler);

        void pauseReads();

        void resumeReads();
    }

    private static final class NetSocketTransport implements Transport {
        private final NetSocket socket;

        private NetSocketTransport(NetSocket socket) {
            if (socket == null) {
                throw new IllegalArgumentException("NetSocket 不能为空");
            }
            this.socket = socket;
        }

        @Override
        public void setWriteQueueMaxSize(int maxSize) {
            socket.setWriteQueueMaxSize(maxSize);
        }

        @Override
        public boolean writeQueueFull() {
            return socket.writeQueueFull();
        }

        @Override
        public void drainHandler(Runnable handler) {
            socket.drainHandler(ignored -> handler.run());
        }

        @Override
        public void pauseReads() {
            socket.pause();
        }

        @Override
        public void resumeReads() {
            socket.resume();
        }
    }
}
