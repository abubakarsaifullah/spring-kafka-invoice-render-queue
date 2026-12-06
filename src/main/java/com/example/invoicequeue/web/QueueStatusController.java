package com.example.invoicequeue.web;

import com.example.invoicequeue.config.QueueProperties;
import com.example.invoicequeue.job.JobState;
import com.example.invoicequeue.job.JobTracker;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ShareGroupDescription;
import org.apache.kafka.clients.admin.SharePartitionOffsetInfo;
import org.apache.kafka.common.TopicPartition;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class QueueStatusController {

    private final Admin admin;
    private final QueueProperties queue;
    private final JobTracker tracker;

    public QueueStatusController(Admin admin, QueueProperties queue, JobTracker tracker) {
        this.admin = admin;
        this.queue = queue;
        this.tracker = tracker;
    }

    @GetMapping("/api/queue/status")
    public QueueStatus status() {
        try {
            ShareGroupDescription group = admin.describeShareGroups(List.of(queue.groupId()))
                    .describedGroups().get(queue.groupId())
                    .get(5, TimeUnit.SECONDS);
            // KIP-1226: the broker reports lag per share-partition (Kafka 4.2+).
            Map<TopicPartition, SharePartitionOffsetInfo> offsets = admin
                    .listShareGroupOffsets(Map.of(queue.groupId(), new ListShareGroupOffsetsSpec()))
                    .partitionsToOffsetInfo(queue.groupId())
                    .get(5, TimeUnit.SECONDS);

            // A share-partition has no state until a worker first fetches from it, so the broker
            // reports null for it. Skip those instead of failing the whole status call.
            List<PartitionStatus> partitions = offsets.entrySet().stream()
                    .filter(entry -> entry.getValue() != null)
                    .map(entry -> new PartitionStatus(
                            entry.getKey().topic(),
                            entry.getKey().partition(),
                            entry.getValue().startOffset(),
                            entry.getValue().lag().orElse(-1L)))
                    .sorted(Comparator.comparing(PartitionStatus::topic)
                            .thenComparingInt(PartitionStatus::partition))
                    .toList();
            long totalLag = partitions.stream().mapToLong(p -> Math.max(p.lag(), 0)).sum();

            return new QueueStatus(queue.groupId(), group.groupState().toString(), group.members().size(),
                    totalLag, partitions, tracker.countsByState(), tracker.completedByWorker());
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return unavailable("interrupted");
        } catch (ExecutionException | TimeoutException ex) {
            return unavailable(ex.getMessage());
        }
    }

    private QueueStatus unavailable(String reason) {
        return new QueueStatus(queue.groupId(), "UNAVAILABLE: " + reason, 0, -1,
                List.of(), tracker.countsByState(), tracker.completedByWorker());
    }

    public record QueueStatus(
            String group,
            String groupState,
            int members,
            long totalLag,
            List<PartitionStatus> partitions,
            Map<JobState, Long> jobs,
            Map<String, Integer> completedByWorker) {
    }

    public record PartitionStatus(String topic, int partition, long startOffset, long lag) {
    }
}
