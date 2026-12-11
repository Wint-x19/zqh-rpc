package consumer;

import common.model.User;
import common.service.UserService;
import proxy.ServiceProxyFactory;

public class EasyConsumerExample {
    public static void main(String[] args) {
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

    }
}
