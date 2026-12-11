package protocol;

import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * 连接能力协商失败。消费端可据此跳过当前实例，避免将业务异常误判为选址失败。
 */
public class ProtocolNegotiationException extends RuntimeException {

    public ProtocolNegotiationException(String message) {
        super(message);
    }

    public ProtocolNegotiationException(String message, Throwable cause) {
        super(message, cause);
    }

    public static boolean isCausedBy(Throwable throwable) {
        return find(throwable) != null;
    }

    public static ProtocolNegotiationException find(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof ProtocolNegotiationException) {
                return (ProtocolNegotiationException) current;
            }
            if ((current instanceof ExecutionException
                    || current instanceof CompletionException)
                    && current.getCause() != null) {
                current = current.getCause();
            } else {
                current = current.getCause();
            }
        }
        return null;
    }
}
