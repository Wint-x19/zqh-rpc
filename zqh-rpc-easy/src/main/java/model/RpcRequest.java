package model;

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
}
