package objectstorelite.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public record LockResponse(
        @JsonProperty("granted") boolean granted,
        @JsonProperty("reason") String reason
) {
    @JsonCreator
    public LockResponse {
    }

    public static LockResponse ok() {
        return new LockResponse(true, null);
    }

    public static LockResponse denied(String reason) {
        return new LockResponse(false, reason);
    }
}
