package filter.provider;

public final class ProviderFilterContext {

    private final String serviceName;
    private final String methodName;
    private final long requestId;
    private final long deadlineEpochMillis;

    public ProviderFilterContext(String serviceName,
                                 String methodName,
                                 long requestId,
                                 long deadlineEpochMillis) {
        validateText(serviceName, "serviceName", 512);
        validateText(methodName, "methodName", 256);
        this.serviceName = serviceName;
        this.methodName = methodName;
        this.requestId = requestId;
        this.deadlineEpochMillis = deadlineEpochMillis;
    }

    public String getServiceName() {
        return serviceName;
    }

    public String getMethodName() {
        return methodName;
    }

    public long getRequestId() {
        return requestId;
    }

    public long getDeadlineEpochMillis() {
        return deadlineEpochMillis;
    }

    public String methodKey() {
        return serviceName + "#" + methodName;
    }

    private static void validateText(String value, String field, int maxLength) {
        if (value == null || value.trim().isEmpty() || value.length() > maxLength) {
            throw new IllegalArgumentException(
                    field + " 不能为空且长度不能超过 " + maxLength);
        }
    }
}
