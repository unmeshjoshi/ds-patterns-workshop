package objectstorelite.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public record LockRequest(
        @JsonProperty("bucket") String bucket,
        @JsonProperty("key") String key,
        @JsonProperty("lockUid") String lockUid,
        @JsonProperty("leaseTicks") long leaseTicks
) {
    public static final long DEFAULT_LEASE_TICKS = 20;

    @JsonCreator
    public LockRequest(
            @JsonProperty("bucket") String bucket,
            @JsonProperty("key") String key,
            @JsonProperty("lockUid") String lockUid,
            @JsonProperty("leaseTicks") Long leaseTicks
    ) {
        this(bucket, key, lockUid, (leaseTicks != null && leaseTicks > 0) ? leaseTicks : DEFAULT_LEASE_TICKS);
    }

    public LockRequest(String bucket, String key, String lockUid) {
        this(bucket, key, lockUid, DEFAULT_LEASE_TICKS);
    }
}
