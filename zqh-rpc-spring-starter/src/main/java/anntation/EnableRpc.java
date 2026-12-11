package anntation;


import bootstrap.RpcConsumerBootstrap;
import bootstrap.RpcInitBootstrap;
import bootstrap.RpcProviderBootstrap;
import org.springframework.context.annotation.Import;


import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Import({RpcConsumerBootstrap.class, RpcInitBootstrap.class, RpcProviderBootstrap.class})
public @interface EnableRpc {
    /**
     * 是否需要启动server
     */
    boolean needServer() default true;
}
