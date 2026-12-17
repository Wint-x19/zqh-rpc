package bootstrap;

import anntation.RpcService;
import config.RegistryConfig;
import config.RpcApplication;
import config.RpcConfig;
import lombok.extern.slf4j.Slf4j;
import lifecycle.ProviderShutdownManager;
import model.ServiceMetaInfo;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.DisposableBean;
import protocol.ProtocolNegotiator;
import registry.LocalRegistry;
import registry.Registry;
import registry.RegistryFactory;

/**
 * Rpc 服务提供者启动
 *
 * @author <a href="https://github.com/liyupi">程序员鱼皮</a>
 * @learn <a href="https://codefather.cn">程序员鱼皮的编程宝典</a>
 * @from <a href="https://yupi.icu">编程导航知识星球</a>
 */
@Slf4j
public class RpcProviderBootstrap implements BeanPostProcessor, DisposableBean {

    /**
     * Bean 初始化后执行，注册服务
     *
     * @param bean
     * @param beanName
     * @return
     * @throws BeansException
     */
    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        Class<?> beanClass = bean.getClass();
        RpcService rpcService = beanClass.getAnnotation(RpcService.class);
        if(rpcService != null){
            // 1、获取服务的信息
            Class<?> interfaceClass = rpcService.interfaceClass();
            if(interfaceClass == void.class){
                interfaceClass = beanClass.getInterfaces()[0];
            }
            String serviceName = interfaceClass.getName();
            String serviceVersion = rpcService.serviceVersion();
            // 2、注册服务
            // 注册本地（直接注册 Spring 容器管理的 Bean 单例，保留依赖注入）
            LocalRegistry.register(serviceName, bean);
            // 注册服务到注册中心
            final RpcConfig rpcConfig = RpcApplication.getRpcConfig();
            RegistryConfig registryConfig = rpcConfig.getRegistryConfig();
            Registry registry = RegistryFactory.getInstance(registryConfig.getRegistry());
            ServiceMetaInfo serviceMetaInfo = new ServiceMetaInfo();
            serviceMetaInfo.setServiceName(serviceName);
            serviceMetaInfo.setServiceVersion(serviceVersion);
            serviceMetaInfo.setServiceHost(rpcConfig.getServerHost());
            serviceMetaInfo.setServicePort(rpcConfig.getServerPort());
            ProtocolNegotiator.applyProviderCapabilities(serviceMetaInfo, rpcConfig);
            try {
                registry.register(serviceMetaInfo);
                ProviderShutdownManager.getInstance().trackRegisteredService(serviceMetaInfo);
            } catch (Exception e) {
                throw new RuntimeException("服务注册失败");
            }
        }
        return BeanPostProcessor.super.postProcessAfterInitialization(bean, beanName);
    }

    /** Spring 容器关闭时同样进入四阶段流程，和 JVM Hook 通过单例状态保证只执行一次。 */
    @Override
    public void destroy() {
        ProviderShutdownManager.getInstance().shutdown();
    }
}
