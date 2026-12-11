package filter;

import java.util.concurrent.TimeoutException;

public class RpcDeadlineExceededException extends TimeoutException {

    public RpcDeadlineExceededException(String message) {
        super(message);
    }
}
