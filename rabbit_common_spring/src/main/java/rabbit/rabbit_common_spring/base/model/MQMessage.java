package rabbit.rabbit_common_spring.base.model;

import rabbit.rabbit_common_spring.base.utils.RequestIdUtils;

import java.time.LocalDateTime;

public class MQMessage<T> {
    private String requestId;
    private int retryCount;
    private LocalDateTime createdAt;
    private T payload;

    public MQMessage() {
    }

    public MQMessage(String requestId, T payload) {
        this.requestId = RequestIdUtils.resolve(requestId);
        this.retryCount = 0;
        this.createdAt = LocalDateTime.now();
        this.payload = payload;
    }

    public String getRequestId() {
        return requestId;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public T getPayload() {
        return payload;
    }

    public void setRequestId(String requestId) {
        this.requestId = requestId;
    }

    public void setRetryCount(int retryCount) {
        this.retryCount = retryCount;
    }

    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }

    public void setPayload(T payload) {
        this.payload = payload;
    }
}
