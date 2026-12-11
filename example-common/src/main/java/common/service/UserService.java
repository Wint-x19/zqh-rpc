package common.service;


import common.model.User;
import protocol.annotation.RpcIdempotent;

/**
 * 用户服务
 */
public interface UserService {

    /**
     * 获取用户
     *
     * @param user
     * @return
     */
    @RpcIdempotent
    User getUser(User user);

    /**
     * huoqu shuzi
     */
    default Long getNumber(){
        return 1L;
    }
}
