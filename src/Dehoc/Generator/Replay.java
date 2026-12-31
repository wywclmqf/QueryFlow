package Dehoc.Generator;

import Conf.Configuration;
import Dehoc.Util.Pattern;
import Dehoc.Util.PatternDetector;
import Dehoc.Util.PatternManager;
import Dehoc.Util.SharedExecutor;
import Dehoc.Util.StageTimings;
import Dehoc.Util.WindowExecutor;
import FixedSlicing.Util.FixedSlicingExecutor;
import IndependentPattern.Util.IndependentPatternExecutor;
import UWheel.Util.UWheelExecutor;
import Database.Util.DatabaseBaseline;
import Database.Util.EventStore;
import Database.Util.PostgresStore;
import Dehoc.Model.Aggregate;
import Dehoc.Model.Event;
import Dehoc.Model.Query;
import Dehoc.Model.QueryResult;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

import static Dehoc.Util.StageTimings.Stage.BATCH_COMMIT;
import static Dehoc.Util.StageTimings.Stage.PATTERN_DETECTION;
import static Dehoc.Util.StageTimings.Stage.POSTGRES_REFERENCE;
import static Dehoc.Util.StageTimings.Stage.SLICE_RESCHEDULE;

/** Interleaves events, queries, and detector deadlines on one simulated clock. */
public final class Replay {
    public enum Strategy {
        POSTGRES, DEHOC, FIXED_AGG, FIXED_RAW, INDEPENDENT, UWHEEL;

        public static Strategy named(String name) {
            return valueOf(name.toUpperCase(Locale.ROOT).replace('-', '_'));
        }
    }

    public static void run(Configuration config, List<Query> queries, Strategy strategy, boolean verify) throws SQLException {
        run(config, queries, strategy, verify, null, null);
    }

    static void run(Configuration config, List<Query> queries, Strategy strategy, boolean verify,
                    DebsEvents events, ExperimentRun experiment) throws SQLException {
        run(config, queries, strategy, verify, events, experiment, Collections.emptyList());
    }

    static void run(Configuration config, List<Query> queries, Strategy strategy, boolean verify,
                    DebsEvents events, ExperimentRun experiment, List<Pattern> knownPatterns) throws SQLException {
        StageTimings timings = experiment == null ? null : experiment.timings();
        StageTimings dehocTimings = strategy == Strategy.DEHOC ? timings : null;
        boolean countInputs = experiment != null && experiment.countsInputs();
        try (UWheelExecutor uwheel = strategy == Strategy.UWHEEL ? new UWheelExecutor(config.uwheelBinary) : null;
             EventStore store = countInputs ? events.countingStore()
                     : PostgresStore.open(config.url, config.user, config.password)) {
            long retention = Math.max(config.window1, config.window2);
            if (experiment != null) {
                retention = experiment.maxWindow();
            }
            WindowExecutor executor = uwheel;
            PatternDetector detector = null;
            if (strategy == Strategy.FIXED_AGG) {
                EnumSet<Aggregate> templates = EnumSet.allOf(Aggregate.class);
                if (experiment != null) {
                    templates.clear();
                    for (Query query : queries) {
                        templates.add(query.aggregate);
                    }
                }
                executor = new FixedSlicingExecutor(config.fixedSlice, retention, templates, timings);
            } else if (strategy == Strategy.INDEPENDENT) {
                IndependentPatternExecutor independent = new IndependentPatternExecutor();
                executor = independent;
                detector = configureDetector(config, independent, knownPatterns);
            } else if (strategy == Strategy.DEHOC || strategy == Strategy.FIXED_RAW) {
                SharedExecutor shared = new SharedExecutor(dehocTimings,
                        strategy == Strategy.DEHOC && usesPrefixSums(config, knownPatterns));
                executor = shared;
                if (strategy == Strategy.DEHOC) {
                    detector = configureDetector(config, new PatternManager(shared, dehocTimings), knownPatterns);
                } else {
                    shared.fixedSlicesWithRaw(config.fixedSlice, retention);
                }
            }
            Iterator<Event> generator = events == null ? new DataGenerator(config) : events.iterator();
            List<Event> pending = new ArrayList<>(config.batchSize);
            long deadline = Long.MAX_VALUE;
            RunStats stats = experiment == null ? new RunStats(queries.size()) : null;
            DatabaseBaseline baseline = new DatabaseBaseline(store);
            boolean countRequests = experiment != null && experiment.measuresExecution();
            long start = System.nanoTime();
            boolean pendingMaintenanceSnapshot = countInputs && executor != null;
            long warmupAggregateUpdates = 0;
            long warmupPrefixUpdates = 0;
            if (experiment != null) {
                experiment.start(start);
            }
            Event nextEvent = nextEvent(generator, experiment);
            int nextQuery = 0;
            while (nextEvent != null || nextQuery < queries.size() || deadline < config.duration) {
                long eventTime = nextEvent == null ? Long.MAX_VALUE : nextEvent.time;
                long queryTime = nextQuery == queries.size() ? Long.MAX_VALUE : queries.get(nextQuery).time;
                long nextTime = Math.min(Math.min(eventTime, queryTime), deadline);
                if (experiment != null && !verify && !experiment.await(nextTime)) {
                    break;
                }
                if (pendingMaintenanceSnapshot && experiment.measuredTime(nextTime)) {
                    warmupAggregateUpdates = executor.aggregateUpdates();
                    warmupPrefixUpdates = executor.prefixUpdates();
                    pendingMaintenanceSnapshot = false;
                }
                // At equal timestamps, close matches, run queries, then ingest events to preserve [t - W, t).
                if (deadline <= eventTime && deadline <= queryTime) {
                    deadline = processDetector(detector, deadline, null, dehocTimings);
                } else if (queryTime <= eventTime) {
                    int queryIndex = nextQuery++;
                    Query query = queries.get(queryIndex);
                    if (experiment != null && experiment.trainDuringPrefill(queryTime)) {
                        if (detector != null) {
                            deadline = processDetector(detector, queryTime, query, dehocTimings);
                        }
                        continue;
                    }
                    if (experiment != null && experiment.rejectLateQuery(queryIndex, queryTime)) {
                        continue;
                    }
                    // Flush prior events so local state and PostgreSQL cover the same stream prefix.
                    long dispatch = experiment == null ? 0 : System.nanoTime();
                    int committed = pending.size();
                    append(store, pending, timings);
                    if (experiment != null && uwheel == null) {
                        experiment.eventsCompleted(committed);
                    }
                    long requestsBefore = countRequests ? store.aggregateRequests() : 0;
                    long before = System.nanoTime();
                    QueryResult answer = executor == null ? baseline.execute(query) : executor.execute(query, store);
                    long returned = System.nanoTime();
                    long requests = countRequests ? store.aggregateRequests() - requestsBefore : 0;
                    if (experiment != null) {
                        if (uwheel != null) {
                            experiment.eventsCompleted(committed);
                        }
                        Long reference = answer.value;
                        if (verify && executor != null) {
                            long referenceStarted = System.nanoTime();
                            reference = baseline.execute(query).value;
                            timings.record(POSTGRES_REFERENCE, System.nanoTime() - referenceStarted);
                        }
                        long databaseInputs = countInputs && experiment.measured(query) && !answer.missing.isEmpty()
                                ? store.aggregate(Aggregate.COUNT, answer.missing) : 0;
                        experiment.queryCompleted(queryIndex, dispatch, before, returned, answer, reference, databaseInputs, requests);
                    } else {
                        stats.record(query, answer, returned - before);
                        if (verify && executor != null) {
                            checkAnswer(query, answer, baseline);
                        }
                    }
                    if (detector != null) {
                        deadline = processDetector(detector, queryTime, query, dehocTimings);
                    }
                    if (experiment == null) {
                        stats.sample(executor);
                    }
                } else {
                    if (executor != null) {
                        executor.ingest(nextEvent);
                    }
                    pending.add(nextEvent);
                    if (stats != null) {
                        stats.events++;
                    }
                    if (pending.size() == config.batchSize) {
                        commitEvents(store, pending, uwheel, experiment);
                        if (experiment == null) {
                            stats.sample(executor);
                        }
                    }
                    nextEvent = nextEvent(generator, experiment);
                }
            }
            commitEvents(store, pending, uwheel, experiment);
            if (uwheel != null && nextEvent == null && nextQuery == queries.size()) {
                uwheel.finish(config.duration);
            }
            if (experiment != null) {
                if (countInputs && executor != null && !pendingMaintenanceSnapshot) {
                    experiment.recordMaintenanceUpdates(executor.aggregateUpdates() - warmupAggregateUpdates,
                            executor.prefixUpdates() - warmupPrefixUpdates);
                }
                experiment.finish(detector);
            } else {
                stats.sample(executor);
                stats.report(strategy, verify, System.nanoTime() - start, executor, detector);
                if (uwheel != null) {
                    System.out.printf("  uwheel: peak_sampled_wheel_bytes=%d%n", uwheel.peakWheelBytes());
                }
            }
        }
    }

    static PatternDetector configureDetector(Configuration config, PatternDetector.Listener listener, List<Pattern> knownPatterns) {
        if (knownPatterns.isEmpty()) {
            return new PatternDetector(listener, config.matchedSearchInterval);
        }
        for (Pattern pattern : knownPatterns) {
            listener.put(pattern, 0);
        }
        return null;
    }

    static boolean usesPrefixSums(Configuration config, List<Pattern> knownPatterns) {
        // Shorter-than-period windows keep the direct path when all patterns are known.
        return config.prefixSums && (knownPatterns.isEmpty()
                || knownPatterns.stream().anyMatch(pattern -> pattern.window() >= pattern.period()));
    }

    private static Event nextEvent(Iterator<Event> generator, ExperimentRun experiment) {
        if (experiment != null && experiment.saturated()) {
            return experiment.nextSaturatedEvent();
        }
        return generator.hasNext() ? generator.next() : null;
    }

    private static long processDetector(PatternDetector detector, long time, Query arrival, StageTimings timings) {
        long previousReschedule = timings == null ? 0 : timings.nanos(SLICE_RESCHEDULE);
        long started = timings == null ? 0 : System.nanoTime();
        if (arrival == null) {
            detector.advance(time);
        } else {
            detector.observe(arrival);
        }
        long nextDeadline = detector.nextDeadline();
        if (timings != null) {
            long elapsed = System.nanoTime() - started;
            // Synchronous callbacks account for their work under slice rescheduling.
            timings.record(PATTERN_DETECTION, elapsed - (timings.nanos(SLICE_RESCHEDULE) - previousReschedule));
        }
        return nextDeadline;
    }

    private static void append(EventStore store, List<Event> pending, StageTimings timings) throws SQLException {
        if (pending.isEmpty()) {
            return;
        }
        long started = timings == null ? 0 : System.nanoTime();
        store.append(pending);
        if (timings != null) {
            timings.record(BATCH_COMMIT, System.nanoTime() - started);
        }
    }

    private static void commitEvents(EventStore store, List<Event> pending, UWheelExecutor uwheel,
                                     ExperimentRun experiment) throws SQLException {
        int count = pending.size();
        long lastTime = count == 0 ? 0 : pending.get(count - 1).time;
        append(store, pending, experiment == null ? null : experiment.timings());
        if (experiment != null && count != 0) {
            if (uwheel != null) {
                uwheel.finish(lastTime);
            }
            experiment.eventsCompleted(count);
        }
    }

    public static void verifyFixtures(Configuration config) throws SQLException {
        try (PostgresStore store = PostgresStore.open(config.url, config.user, config.password)) {
            SharedExecutor shared = new SharedExecutor();
            FixedSlicingExecutor fixed = new FixedSlicingExecutor(4, 30, EnumSet.of(Aggregate.COUNT));
            PatternManager manager = new PatternManager(shared);
            List<Event> pending = new ArrayList<>();
            fixture("empty SUM", new Query(Aggregate.SUM, 0, 10), shared, store, 1, false);
            for (int time = 0; time < 20; time++) {
                if (time == 4) {
                    manager.put(new Pattern(1, Aggregate.SUM, 10, 10, 10, 1, 0), time);
                    manager.put(new Pattern(2, Aggregate.SUM, 12, 15, 10, 1, 0), time);
                }
                if (time == 8) {
                    store.append(pending);
                    fixture("aligned fixed", new Query(Aggregate.COUNT, 8, 8), fixed, store, 0, true);
                }
                if (time == 10) {
                    store.append(pending);
                    fixture("partial", new Query(Aggregate.SUM, 10, 10), shared, store, 1, true);
                }
                if (time == 15) {
                    store.append(pending);
                    fixture("disjoint gaps", new Query(Aggregate.COUNT, 15, 14), fixed, store, 2, true);
                }
                addFixtureEvent(new Event(time, time - 11), shared, fixed, pending);
                if (time == 5 || time == 10) {
                    addFixtureEvent(new Event(time, -2), shared, fixed, pending);
                }
            }
            store.append(pending);
            fixture("local", new Query(Aggregate.SUM, 20, 10), shared, store, 0, true);
            if (fixed.stateSize().rawEvents() != 0) {
                throw new IllegalStateException("Fixed Slicing retained raw events");
            }
        }
        checkDetector();
    }

    private static void addFixtureEvent(Event event, WindowExecutor shared, WindowExecutor fixed, List<Event> pending) {
        shared.ingest(event);
        fixed.ingest(event);
        pending.add(event);
    }

    private static void fixture(String name, Query query, WindowExecutor executor, PostgresStore store,
                                int gaps, boolean expectLocal) throws SQLException {
        QueryResult answer = executor.execute(query, store);
        checkAnswer(query, answer, new DatabaseBaseline(store));
        if (answer.missing.size() != gaps || (answer.aggregatedMillis + answer.rawMillis > 0) != expectLocal) {
            throw new IllegalStateException("Unexpected fixture coverage: " + name + " " + answer.missing);
        }
        System.out.printf("PASS %-14s %s = %s  aggregate_ms=%d raw_ms=%d PostgreSQL=%s%n",
                name, query, answer.value, answer.aggregatedMillis, answer.rawMillis, answer.missing);
    }

    private static void checkDetector() {
        PatternDetector detector = new PatternDetector(new PatternManager(new SharedExecutor()));
        for (long time : new long[]{0, 100, 200, 302, 305}) {
            while (detector.nextDeadline() <= time) {
                detector.advance(detector.nextDeadline());
            }
            detector.observe(new Query(Aggregate.COUNT, time, 200));
        }
        while (detector.nextDeadline() < 700) {
            detector.advance(detector.nextDeadline());
        }
        if (detector.detectedCount() != 1 || detector.updatedCount() != 1 || detector.retiredCount() != 1) {
            throw new IllegalStateException("Expected one pattern to initialize, update, and retire");
        }
        System.out.println("PASS detector lifecycle: detected=1 updated=1 retired=1");
    }

    private static void checkAnswer(Query query, QueryResult answer, DatabaseBaseline baseline) throws SQLException {
        Long reference = baseline.execute(query).value;
        if (!Objects.equals(answer.value, reference)) {
            throw new IllegalStateException(query + " returned " + answer.value + ", PostgreSQL returned " + reference
                    + ", fallback intervals " + answer.missing);
        }
    }

    private static final class RunStats {
        final long[] latencies;
        long peakSlices;
        long peakAggregates;
        long peakRawEvents;
        long events;
        int queries;
        int local;
        int mixed;
        int database;
        long fallbackIntervals;
        long requestedMillis;
        long databaseMillis;
        long checksum;

        RunStats(int queryCount) {
            latencies = new long[queryCount];
        }

        void record(Query query, QueryResult answer, long latency) {
            latencies[queries++] = latency;
            if (answer.missing.isEmpty()) {
                local++;
            } else if (answer.aggregatedMillis + answer.rawMillis > 0) {
                mixed++;
            } else {
                database++;
            }
            fallbackIntervals += answer.missing.size();
            requestedMillis += query.window;
            databaseMillis += query.window - answer.aggregatedMillis - answer.rawMillis;
            checksum = 31 * checksum + (answer.value == null ? 1 : 2 * answer.value);
        }

        void sample(WindowExecutor executor) {
            if (executor == null) {
                return;
            }
            WindowExecutor.StateSize size = executor.stateSize();
            peakSlices = Math.max(peakSlices, size.slices());
            peakAggregates = Math.max(peakAggregates, size.aggregates());
            peakRawEvents = Math.max(peakRawEvents, size.rawEvents());
        }

        void report(Strategy strategy, boolean verify, long elapsed, WindowExecutor executor, PatternDetector detector) {
            String label = strategy.name().toLowerCase(Locale.ROOT).replace('_', '-');
            System.out.printf(Locale.ROOT,
                    "%s  events=%d queries=%d local=%d mixed=%d postgres=%d db_requests=%d gaps=%d db_window=%.1f%% checksum=%d%n",
                    label, events, queries, local, mixed, database, mixed + database, fallbackIntervals,
                    requestedMillis == 0 ? 0 : 100.0 * databaseMillis / requestedMillis, checksum);
            if (detector != null) {
                System.out.printf("  patterns: detected=%d updated=%d retired=%d%n",
                        detector.detectedCount(), detector.updatedCount(), detector.retiredCount());
            }
            if (executor != null) {
                System.out.printf("  state: peak_sampled_slices=%d peak_sampled_aggregates=%d peak_sampled_raw_events=%d aggregate_updates=%d%n",
                        peakSlices, peakAggregates, peakRawEvents, executor.aggregateUpdates());
            }
            if (!verify) {
                Arrays.sort(latencies);
                System.out.printf(Locale.ROOT, "  timing: p50_us=%.1f p95_us=%.1f replay_seconds=%.3f replay_events_per_s=%.0f%n",
                        percentile(0.50), percentile(0.95), elapsed / 1e9, events * 1e9 / elapsed);
            }
        }

        double percentile(double fraction) {
            if (queries == 0) {
                return Double.NaN;
            }
            return latencies[(int) Math.ceil(queries * fraction) - 1] / 1_000.0;
        }
    }
}
