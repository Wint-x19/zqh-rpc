package filter;

@FunctionalInterface
public interface RpcFilter<C, R> {

    R filter(C context, RpcFilterChain<C, R> chain) throws Exception;
}
