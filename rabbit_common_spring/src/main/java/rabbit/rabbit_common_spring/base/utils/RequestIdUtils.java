package rabbit.rabbit_common_spring.base.utils;

import java.util.UUID;

public class RequestIdUtils {
    public static String resolve(String requestId) {
        if (requestId == null || requestId.isBlank()) {
            return UUID.randomUUID().toString();
        }

        return requestId;
    }
}
