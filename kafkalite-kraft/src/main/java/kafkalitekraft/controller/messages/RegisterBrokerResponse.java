package kafkalitekraft.controller.messages;

import com.tickloom.ProcessId;

/** Response to {@link RegisterBrokerRequest}. Includes {@code leaderId} for redirect when sent to a standby. */
public record RegisterBrokerResponse(
        boolean success,
        long brokerEpoch,
        ProcessId leaderId,
        String error
) {
    public static RegisterBrokerResponse ok(long brokerEpoch, ProcessId leaderId) {
        return new RegisterBrokerResponse(true, brokerEpoch, leaderId, null);
    }

    public static RegisterBrokerResponse notLeader(ProcessId leaderId) {
        return new RegisterBrokerResponse(false, -1L, leaderId, "NOT_CONTROLLER");
    }

    public static RegisterBrokerResponse fail(String error, ProcessId leaderId) {
        return new RegisterBrokerResponse(false, -1L, leaderId, error);
    }
}
