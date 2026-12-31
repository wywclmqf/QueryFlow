package Dehoc.Generator;

import Conf.Configuration;
import Dehoc.Model.Event;
import Dehoc.Model.Query;
import Dehoc.Model.QueryResult;
import Dehoc.Util.PatternDetector;
import Dehoc.Util.StageTimings;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.locks.LockSupport;

/** Captures one trial against a schedule that advances independently of processing progress. */
final class ExperimentRun {
    private static final long SECOND = 1_000_000_000L;
    private static final long MILLIS = 1_000_000L;
    private final Configuration config;
    private final DebsEvents events;
    private final List<Query> queries;
    private final int warmup;
    private final int maxDrain;
    private final int maxWindow;
    private final boolean verify;
    private final String mode;
    private final int prefillMs;
    private final long prefillEvents;
    private final long queryWaitLimitNanos;
    private final StageTimings timings = new StageTimings();
    private long[] eventCompletions;
    private final long[] eventAdmissions;
    private final Observation[] observations;
    private final long[] rejectionTimes;
    private final long[] executionTimes;
    private final long[] executionRequests;
    private long origin;
    private long elapsed;
    private long latestAdmissionMs;
    private boolean saturationStarted;
    private long completedEvents;
    private long admittedEvents;
    private int completedQueries;
    private int rejectedQueries;
    private int trainingQueries;
    private int measuredCompletedQueries;
    private long sliceInputs;
    private long localRawInputs;
    private long databaseInputs;
    private long maintenanceUpdates;
    private long prefixUpdates;
    private long prefixQueryOperations;
    private long detected;
    private long stableMatchedQueries;
    private long matchedSearches;
    private boolean started;

    ExperimentRun(Configuration config, DebsEvents events, List<Query> queries, int warmup, int maxDrain,
                  int maxWindow, String mode, int queryWaitLimitMs, int prefillMs) {
        this.config = config;
        this.events = events;
        this.queries = queries;
        this.warmup = warmup;
        this.maxDrain = maxDrain;
        this.maxWindow = maxWindow;
        this.mode = mode;
        this.prefillMs = prefillMs;
        prefillEvents = (long) prefillMs * config.eventRate / 1_000;
        this.verify = "verify".equals(mode);
        queryWaitLimitNanos = queryWaitLimitMs * MILLIS;
        eventCompletions = new long[(config.duration + maxDrain) / 1_000 + 1];
        eventAdmissions = saturated() ? new long[config.duration / 1_000] : null;
        observations = unpacedMeasurement() ? null : new Observation[queries.size()];
        executionTimes = "service".equals(mode) ? new long[queries.size()] : null;
        executionRequests = executionTimes == null ? null : new long[queries.size()];
        rejectionTimes = queryWaitLimitMs > 0 ? new long[queries.size()] : null;
    }

    int maxWindow() {
        return maxWindow;
    }

    StageTimings timings() {
        return timings;
    }

    void start(long now) {
        started = true;
        origin = now;
    }

    boolean saturated() {
        return events.rate == 0;
    }

    boolean countsInputs() {
        return "inputs".equals(mode);
    }

    boolean measuresExecution() {
        return executionTimes != null;
    }

    static boolean unpacedMode(String mode) {
        return "service".equals(mode) || "inputs".equals(mode);
    }

    private boolean unpacedMeasurement() {
        return unpacedMode(mode);
    }

    boolean measured(Query query) {
        return query.time >= warmup;
    }

    boolean measuredTime(long time) {
        return time >= warmup;
    }

    void recordMaintenanceUpdates(long updates, long prefixUpdates) {
        maintenanceUpdates = updates;
        this.prefixUpdates = prefixUpdates;
    }

    boolean trainDuringPrefill(long timeMs) {
        if (timeMs >= prefillMs) {
            return false;
        }
        trainingQueries++;
        return true;
    }

    Event nextSaturatedEvent() {
        long time;
        if (admittedEvents < prefillEvents) {
            time = admittedEvents * 1_000 / config.eventRate;
        } else {
            if (!saturationStarted) {
                if (prefillMs > 0) {
                    origin = System.nanoTime() - prefillMs * MILLIS;
                }
                saturationStarted = true;
            }
            time = (System.nanoTime() - origin) / MILLIS;
        }
        if (time >= config.duration) {
            return null;
        }
        eventAdmissions[(int) (time / 1_000)]++;
        latestAdmissionMs = time;
        return events.cyclicEvent(admittedEvents++, time);
    }

    boolean await(long timeMs) {
        if (unpacedMeasurement() || timeMs < prefillMs) {
            return true;
        }
        long scheduled = timeMs * MILLIS;
        long now;
        while ((now = System.nanoTime() - origin) < scheduled) {
            if (Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException("Replay interrupted");
            }
            long remaining = scheduled - now;
            if (remaining > 200_000) {
                LockSupport.parkNanos(remaining - 100_000);
            }
        }
        return now < (config.duration + (long) maxDrain) * MILLIS;
    }

    void eventsCompleted(int count) {
        completedEvents += count;
        if (!verify && !unpacedMeasurement() && count != 0) {
            int second = saturated() && !saturationStarted
                    ? (int) (latestAdmissionMs / 1_000) : (int) ((System.nanoTime() - origin) / SECOND);
            if (second >= eventCompletions.length) {
                eventCompletions = Arrays.copyOf(eventCompletions, second + 1);
            }
            eventCompletions[second] += count;
        }
    }

    void queryCompleted(int index, long dispatch, long before, long returned, QueryResult answer, Long reference,
                        long postgresInputs, long requests) {
        Query query = queries.get(index);
        if (unpacedMeasurement()) {
            if (measured(query)) {
                if (executionTimes != null) {
                    executionTimes[measuredCompletedQueries] = returned - before;
                    executionRequests[measuredCompletedQueries] = requests;
                }
                measuredCompletedQueries++;
                sliceInputs += answer.sliceInputs;
                localRawInputs += answer.rawInputs;
                databaseInputs += postgresInputs;
                prefixQueryOperations += answer.prefixOperations;
            }
        } else {
            observations[index] = new Observation(dispatch - origin, returned - origin, answer.value,
                    reference, answer.missing.size());
        }
        completedQueries++;
    }

    boolean rejectLateQuery(int index, long scheduledMs) {
        if (rejectionTimes == null) {
            return false;
        }
        long now = System.nanoTime() - origin;
        if (now - scheduledMs * MILLIS <= queryWaitLimitNanos) {
            return false;
        }
        rejectionTimes[index] = now;
        rejectedQueries++;
        return true;
    }

    void finish(PatternDetector detector) {
        elapsed = System.nanoTime() - origin;
        if (detector != null) {
            detected = detector.detectedCount();
            stableMatchedQueries = detector.stableMatchedQueryCount();
            matchedSearches = detector.matchedSearchCount();
        }
    }

    int write(String id, ExperimentCsv output, String status) throws IOException {
        if (started && elapsed == 0) {
            elapsed = System.nanoTime() - origin;
        }
        boolean eventsComplete = saturated()
                ? elapsed >= (long) config.duration * MILLIS && completedEvents == admittedEvents
                : completedEvents == events.size();
        boolean complete = eventsComplete && completedQueries + rejectedQueries + trainingQueries == queries.size();
        if (status.equals("ok") && !complete) {
            status = "drain_limit";
        }
        int mismatches = 0;
        if (verify) {
            mismatches = writeCorrectness(id, output, status);
        } else if (unpacedMeasurement()) {
            writeUnpacedMeasurement(id, output, status);
        } else {
            writePerformance(id, output, status);
        }
        for (StageTimings.Stage stage : StageTimings.Stage.values()) {
            long calls = timings.calls(stage);
            if (calls > 0) {
                output.timings.row(id, mode, "whole_replay",
                        stage.name().toLowerCase(Locale.ROOT), calls, timings.nanos(stage));
            }
        }
        return mismatches;
    }

    private void writeUnpacedMeasurement(String id, ExperimentCsv output, String status) throws IOException {
        long measuredEvents = Math.max(0, completedEvents - (long) warmup * events.rate / 1_000);
        long scheduled = queries.stream().filter(this::measured).count();
        long totalInputs = sliceInputs + localRawInputs + databaseInputs + prefixQueryOperations;
        Double p50 = null;
        Double p95 = null;
        long databaseRequests = 0;
        if (executionTimes != null) {
            int measured = 0;
            for (int index = 0; index < queries.size() && measured < measuredCompletedQueries; index++) {
                Query query = queries.get(index);
                if (measured(query)) {
                    long requests = executionRequests[measured];
                    output.details.row(id, index, query.aggregate, query.time, query.window, executionTimes[measured], requests);
                    databaseRequests += requests;
                    measured++;
                }
            }
        }
        if (executionTimes != null && measuredCompletedQueries > 0 && measuredCompletedQueries == scheduled) {
            Arrays.sort(executionTimes, 0, measuredCompletedQueries);
            p50 = executionTimes[(int) Math.ceil(0.50 * measuredCompletedQueries) - 1] / 1e6;
            p95 = executionTimes[(int) Math.ceil(0.95 * measuredCompletedQueries) - 1] / 1e6;
        }
        if (countsInputs()) {
            output.runs.row(id, status, elapsed / 1e9, measuredEvents, scheduled, measuredCompletedQueries,
                    p50, p95, sliceInputs, localRawInputs, databaseInputs, totalInputs, detected,
                    maintenanceUpdates + prefixUpdates, maintenanceUpdates + prefixUpdates + totalInputs,
                    prefixUpdates, prefixQueryOperations);
        } else {
            output.runs.row(id, status, elapsed / 1e9, measuredEvents, scheduled, measuredCompletedQueries,
                    p50, p95, null, null, null, null, detected, databaseRequests);
        }
        System.out.printf(Locale.ROOT, "%s %s events=%d queries=%d p95_exec_ms=%s inputs=%s%n",
                id, status, measuredEvents, measuredCompletedQueries, p95, countsInputs() ? totalInputs : null);
    }

    private int writeCorrectness(String id, ExperimentCsv output, String status) throws IOException {
        int mismatches = 0;
        for (int i = 0; i < queries.size(); i++) {
            Query query = queries.get(i);
            Observation result = observations[i];
            boolean matches = result != null && Objects.equals(result.value, result.reference);
            if (!matches) {
                mismatches++;
            }
            output.details.row(id, i, query.aggregate, query.time, query.window,
                    result == null ? null : result.reference, result == null ? null : result.value,
                    result == null ? "unfinished" : matches ? "match" : "mismatch");
        }
        output.runs.row(id, status, events.size(), queries.size(), completedEvents, completedQueries, mismatches);
        return mismatches;
    }

    private int writePerformance(String id, ExperimentCsv output, String status) throws IOException {
        int endSecond = config.duration / 1_000;
        int warmupSeconds = warmup / 1_000;
        long cutoff = endSecond * SECOND;
        int lastSecond = Math.max(endSecond, (int) ((elapsed + SECOND - 1) / SECOND));
        long[] queryCompletions = new long[lastSecond + 1];
        long[] queryRejections = new long[lastSecond + 1];
        long[] latencies = new long[queries.size()];
        int latencyCount = 0;
        int measuredArrivals = 0;
        int measuredRejections = 0;
        int databaseQueries = 0;
        for (int i = 0; i < queries.size(); i++) {
            Query query = queries.get(i);
            if (query.time < prefillMs) {
                continue;
            }
            Observation result = observations[i];
            long arrival = query.time * MILLIS;
            boolean measured = query.time >= warmup;
            if (measured) {
                measuredArrivals++;
            }
            if (result == null) {
                long rejectedAt = rejectionTimes == null ? 0 : rejectionTimes[i];
                if (rejectedAt > 0) {
                    queryRejections[(int) (rejectedAt / SECOND)]++;
                    if (measured) {
                        measuredRejections++;
                    }
                }
                output.details.row(id, i, query.aggregate, query.window, measured, arrival,
                        null, rejectedAt > 0 ? rejectedAt : null, null, null, rejectedAt > 0 ? "rejected" : "unfinished");
                continue;
            }
            long latency = result.returned - arrival;
            int completionSecond = (int) (result.returned / SECOND);
            queryCompletions[completionSecond]++;
            if (measured) {
                latencies[latencyCount++] = latency;
                if (result.gaps > 0) {
                    databaseQueries++;
                }
            }
            output.details.row(id, i, query.aggregate, query.window, measured, arrival, result.dispatch,
                    result.returned, latency, result.gaps, "completed");
        }

        long doneEvents = 0;
        long doneQueries = 0;
        long discardedQueries = 0;
        long warmupBacklogEvents = 0;
        long warmupBacklogQueries = 0;
        long startCompletedEvents = 0;
        long startCompletedQueries = 0;
        long measurementCompletedEvents = 0;
        long measurementCompletedQueries = 0;
        long finalBacklogEvents = 0;
        long finalBacklogQueries = 0;
        int offeredQueries = 0;
        int offeredCursor = 0;
        long admittedAtBoundary = 0;
        for (int second = 0; second <= lastSecond; second++) {
            if (second > 0) {
                doneQueries += queryCompletions[second - 1];
                discardedQueries += queryRejections[second - 1];
                if (second <= eventCompletions.length) {
                    doneEvents += eventCompletions[second - 1];
                }
                if (saturated() && second <= eventAdmissions.length) {
                    admittedAtBoundary += eventAdmissions[second - 1];
                }
            }
            long timestamp = second * 1_000L;
            while (offeredCursor < queries.size() && queries.get(offeredCursor).time < timestamp) {
                if (queries.get(offeredCursor++).time >= prefillMs) {
                    offeredQueries++;
                }
            }
            long offeredEvents = saturated() ? admittedAtBoundary : Math.min(events.size(), second * (long) events.rate);
            long eventBacklog = offeredEvents - doneEvents;
            long queryBacklog = offeredQueries - doneQueries - discardedQueries;
            output.backlog.row(id, second, offeredEvents, doneEvents, eventBacklog,
                    offeredQueries, doneQueries, queryBacklog, discardedQueries);
            if (second == warmupSeconds) {
                startCompletedEvents = doneEvents;
                startCompletedQueries = doneQueries;
                warmupBacklogEvents = eventBacklog;
                warmupBacklogQueries = queryBacklog;
            }
            if (second == endSecond) {
                measurementCompletedEvents = doneEvents - startCompletedEvents;
                measurementCompletedQueries = doneQueries - startCompletedQueries;
                finalBacklogEvents = eventBacklog;
                finalBacklogQueries = queryBacklog;
            }
        }
        double seconds = endSecond - warmupSeconds;
        Arrays.sort(latencies, 0, latencyCount);
        Double p95 = latencyCount == 0 || latencyCount != measuredArrivals ? null
                : latencies[(int) Math.ceil(0.95 * latencyCount) - 1] / 1e6;
        output.runs.row(id, status, elapsed / 1e9, Math.max(0, elapsed - cutoff) / 1e9,
                saturated() ? null : events.rate, measuredArrivals / seconds, measurementCompletedEvents / seconds,
                measurementCompletedQueries / seconds, warmupBacklogEvents, finalBacklogEvents,
                warmupBacklogQueries, finalBacklogQueries, measuredArrivals, latencyCount, p95, databaseQueries, detected,
                stableMatchedQueries, matchedSearches, measuredRejections);
        System.out.printf(java.util.Locale.ROOT, "%s %s events/s=%.1f queries/s=%.2f p95_ms=%s backlog_end=%d/%d%n",
                id, status, measurementCompletedEvents / seconds, measurementCompletedQueries / seconds,
                p95, finalBacklogEvents, finalBacklogQueries);
        return 0;
    }

    private static final class Observation {
        final long dispatch;
        final long returned;
        final Long value;
        final Long reference;
        final int gaps;

        Observation(long dispatch, long returned, Long value, Long reference, int gaps) {
            this.dispatch = dispatch;
            this.returned = returned;
            this.value = value;
            this.reference = reference;
            this.gaps = gaps;
        }
    }
}
