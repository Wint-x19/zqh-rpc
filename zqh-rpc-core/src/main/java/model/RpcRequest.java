package model;

import constant.RpcConstant;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
public class RpcRequest implements Serializable {
    // 名称
    private String serviceName;
    // 方法
    private String methodName;
    // 参数类型
    private Class<?>[] parameterTypes;
    // 参数列表
    private Object[] args;
    // 服务版本
    private String serviceVersion = RpcConstant.DEFAULT_SERVICE_VERSION;
    // 绝对截止时间（Unix 毫秒），0 表示由消费端配置生成。
    private long deadlineEpochMillis;
    // 只有幂等调用才允许进入重试过滤器。
    private boolean idempotent;
}
