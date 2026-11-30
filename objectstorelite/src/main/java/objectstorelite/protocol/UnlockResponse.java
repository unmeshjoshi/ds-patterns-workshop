package objectstorelite.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public record UnlockResponse(
        @JsonProperty("success") boolean success
) {
    @JsonCreator
    public UnlockResponse {
    }

    public static UnlockResponse ok() {
        return new UnlockResponse(true);
    }
}
