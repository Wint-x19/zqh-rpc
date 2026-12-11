package filter;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

public final class ExceptionClassifier {

    private ExceptionClassifier() {
    }

    public static boolean hasCause(Throwable throwable, Class<? extends Throwable> type) {
        if (type == null) {
            return false;
        }
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        Throwable current = throwable;
        while (current != null && seen.add(current)) {
            if (type.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
