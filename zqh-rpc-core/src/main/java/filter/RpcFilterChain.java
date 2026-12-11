package filter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 不可变责任链。next 链可重复执行，便于负载均衡和重试过滤器再次调用后续节点。
 */
public final class RpcFilterChain<C, R> {

    private final List<RpcFilter<C, R>> filters;
    private final RpcInvocation<C, R> terminal;
    private final int index;

    private RpcFilterChain(List<RpcFilter<C, R>> filters,
                           RpcInvocation<C, R> terminal,
                           int index) {
        this.filters = filters;
        this.terminal = terminal;
        this.index = index;
    }

    public static <C, R> RpcFilterChain<C, R> of(
            List<RpcFilter<C, R>> filters,
            RpcInvocation<C, R> terminal) {
        if (filters == null || terminal == null) {
            throw new IllegalArgumentException("filters 和 terminal 不能为空");
        }
        List<RpcFilter<C, R>> snapshot = Collections.unmodifiableList(
                new ArrayList<>(filters));
        return new RpcFilterChain<>(snapshot, terminal, 0);
    }

    public R proceed(C context) throws Exception {
        if (index >= filters.size()) {
            return terminal.invoke(context);
        }
        RpcFilter<C, R> current = filters.get(index);
        RpcFilterChain<C, R> next = new RpcFilterChain<>(filters, terminal, index + 1);
        return current.filter(context, next);
    }
}
