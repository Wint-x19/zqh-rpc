package filter;

@FunctionalInterface
public interface RpcInvocation<C, R> {

    R invoke(C context) throws Exception;
}
