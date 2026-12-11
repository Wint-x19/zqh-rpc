package lifecycle;

/** 服务实例正在优雅下线，调用方应改选其他实例。 */
public class ServerDrainingException extends RuntimeException {

    public ServerDrainingException(String message) {
        super(message);
    }

    public ServerDrainingException(String message, Throwable cause) {
        super(message, cause);
    }
}
