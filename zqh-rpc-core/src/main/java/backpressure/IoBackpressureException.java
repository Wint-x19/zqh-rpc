package backpressure;

/**
 * 客户端连接的 Netty 写缓冲已达到高水位时快速失败。
 *
 * <p>这是本地过载保护，不代表服务端业务失败，因此不应触发同节点重试，
 * 也不应计入服务实例的熔断失败率。</p>
 */
public class IoBackpressureException extends RuntimeException {

    public IoBackpressureException(String message) {
        super(message);
    }

    public IoBackpressureException(String message, Throwable cause) {
        super(message, cause);
    }
}
