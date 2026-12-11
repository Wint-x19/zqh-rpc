package consumer;

import common.model.User;
import common.service.UserService;
import config.RpcApplication;
import config.RpcConfig;
import proxy.ServiceProxyFactory;
import registry.Registry;
import registry.RegistryFactory;
import server.tcp.VertxTcpClient;
import utils.ConfigUtils;

public class ConsumerExample {
    public static void main(String[] args) {

        ConsumerBootstrap.init();
//        RpcConfig rpc = ConfigUtils.loadConfig(RpcConfig.class, "rpc");
//        System.out.println(rpc);
        // 静态代理
//        UserService userService = new UserServiceProxy();
        // 动态代理
        UserService userService = ServiceProxyFactory.getProxy(UserService.class);
        User user = new User();
        user.setName("zqh");

        User newUser = userService.getUser(user);
        if(newUser==null){
            System.out.println("user == null");
        }else{
            System.out.println(newUser.getName());
        }
        // 显式销毁注册中心，停止 Etcd Watch 心跳并释放资源
        try {
            Registry registry = RegistryFactory.getInstance(RpcApplication.getRpcConfig().getRegistryConfig().getRegistry());
            registry.destroy();
        } catch (Exception ignored) {}
        try {
            VertxTcpClient.shutdown().get();
        } catch (Exception ignored) {}
    }
}
