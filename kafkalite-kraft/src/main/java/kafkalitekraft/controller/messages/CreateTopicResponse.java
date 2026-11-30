package kafkalitekraft.controller.messages;

import com.tickloom.ProcessId;

/** Response to {@link CreateTopicRequest}. */
public record CreateTopicResponse(
        boolean success,
        String topicName,
        ProcessId leaderId,
        String error
) {
    public static CreateTopicResponse ok(String topicName, ProcessId leaderId) {
        return new CreateTopicResponse(true, topicName, leaderId, null);
    }

    public static CreateTopicResponse notLeader(String topicName, ProcessId leaderId) {
        return new CreateTopicResponse(false, topicName, leaderId, "NOT_CONTROLLER");
    }

    public static CreateTopicResponse fail(String topicName, String error, ProcessId leaderId) {
        return new CreateTopicResponse(false, topicName, leaderId, error);
    }
}
