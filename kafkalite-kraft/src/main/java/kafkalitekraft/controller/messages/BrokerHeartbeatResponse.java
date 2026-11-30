package kafkalitekraft.controller.messages;

import com.tickloom.ProcessId;

/** Response to {@link BrokerHeartbeatRequest}. */
public record BrokerHeartbeatResponse(
        boolean success,
        boolean fenced,
        ProcessId leaderId,
        int controllerEpoch
) {
    public static BrokerHeartbeatResponse ok(boolean fenced, ProcessId leaderId, int controllerEpoch) {
        return new BrokerHeartbeatResponse(true, fenced, leaderId, controllerEpoch);
    }

    public static BrokerHeartbeatResponse notLeader(ProcessId leaderId, int controllerEpoch) {
        return new BrokerHeartbeatResponse(false, false, leaderId, controllerEpoch);
    }
}
