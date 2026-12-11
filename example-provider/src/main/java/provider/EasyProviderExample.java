package provider;

import bootstrap.ProviderBootstrap;
import bootstrap.ServiceRegisterInfo;
import common.service.UserService;
import config.RpcApplication;
import registry.LocalRegistry;
import server.HttpServer;
import server.VertxHttpServer;

import java.util.ArrayList;
import java.util.List;

/**
 * 简易服务提供者示例
 */
public class EasyProviderExample {
    public static void main(String[] args) {
        List<ServiceRegisterInfo<?>> serviceRegisterInfoList = new ArrayList<>();
        ServiceRegisterInfo serviceRegisterInfo = new ServiceRegisterInfo(UserService.class.getName(), UserServiceImpl.class);
        serviceRegisterInfoList.add(serviceRegisterInfo);
        ProviderBootstrap.init(serviceRegisterInfoList);
    }
}
