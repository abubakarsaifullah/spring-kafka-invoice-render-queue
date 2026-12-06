package com.example.invoicequeue.job;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.stereotype.Component;

/**
 * In-memory view of job progress for the demo API. A real service would keep
 * this in a database table keyed by jobId, which also gives idempotency.
 */
@Component
public class JobTracker {

    private final Map<UUID, JobView> jobs = new ConcurrentHashMap<>();
    private final Map<String, Integer> completedByWorker = new ConcurrentHashMap<>();
    private final MeterRegistry meterRegistry;

    public JobTracker(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
    }

    public void queued(InvoiceRenderJob job) {
        jobs.put(job.jobId(), JobView.queued(job));
    }

    public void rendering(InvoiceRenderJob job, int attempt, String worker) {
        update(job, JobState.RENDERING, attempt, worker, null);
    }

    public void completed(InvoiceRenderJob job, int attempt, String worker, String location) {
        update(job, JobState.COMPLETED, attempt, worker, location);
        completedByWorker.merge(worker, 1, Integer::sum);
        count("accept");
    }

    public void released(InvoiceRenderJob job, int attempt, String worker, String reason) {
        update(job, JobState.RELEASED_FOR_RETRY, attempt, worker, reason);
        count("release");
    }

    public void rejected(InvoiceRenderJob job, int attempt, String worker, String reason) {
        update(job, JobState.REJECTED, attempt, worker, reason);
        count("reject");
    }

    public void deadLettered(UUID jobId, int deliveryCount, String brokerMessage) {
        jobs.computeIfPresent(jobId, (id, view) ->
                view.with(JobState.DEAD_LETTERED, deliveryCount, null, brokerMessage));
        count("dead_letter");
    }

    public Optional<JobView> find(UUID jobId) {
        return Optional.ofNullable(jobs.get(jobId));
    }

    public Map<JobState, Long> countsByState() {
        Map<JobState, Long> counts = new EnumMap<>(JobState.class);
        jobs.values().forEach(view -> counts.merge(view.state(), 1L, Long::sum));
        return counts;
    }

    public Map<String, Integer> completedByWorker() {
        return new TreeMap<>(completedByWorker);
    }

    private void update(InvoiceRenderJob job, JobState state, int attempt, String worker, String detail) {
        jobs.compute(job.jobId(), (id, current) -> {
            JobView base = current == null ? JobView.queued(job) : current;
            if (base.state() == JobState.DEAD_LETTERED) {
                return base; // the broker's verdict is final
            }
            return base.with(state, attempt, worker, detail);
        });
    }

    private void count(String outcome) {
        meterRegistry.counter("invoice.render.outcomes", "outcome", outcome).increment();
    }
}
