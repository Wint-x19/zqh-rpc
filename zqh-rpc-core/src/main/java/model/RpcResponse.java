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
public class RpcResponse implements Serializable {
    // 数据
    private Object data;
    // 类型
    private Class<?> dataType;
    // 信息
    private String message;
    // 异常
    private  Exception exception;
}
