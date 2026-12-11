package proxy;

import lombok.Data;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;

@Data
@Slf4j
public class MockServiceProxy implements InvocationHandler {
    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {

        Class<?> methodReturnType = method.getReturnType();
        log.info("mock invoke{}",method.getName());
        // 这边的mock的逻辑是根据返回的类型去定义返回的值
        return getDefaultObject(methodReturnType);
    }
    // mock  的处理逻辑
    private Object getDefaultObject(Class<?> type) {
        // 处理基本数据类型
        if (type.isPrimitive()) {
            if (type == boolean.class) {
                return false;      // boolean → false
            } else if (type == short.class) {
                return (short) 0;  // short → 0
            } else if (type == int.class) {
                return 0;          // int → 0
            } else if (type == long.class) {
                return 0L;         // long → 0L
            }
        }
        // 对象类型返回 null
        return null;
    }
}
