package Dehoc.Generator;

import Conf.Configuration;
import Database.Util.DatabaseBaseline;
import Database.Util.EventStore;
import Dehoc.Model.Aggregate;
import Dehoc.Model.Event;
import Dehoc.Model.Query;
import Dehoc.Model.QueryResult;
import Dehoc.Util.Pattern;
import Dehoc.Util.PatternManager;
import Dehoc.Util.SharedExecutor;
import Dehoc.Util.WindowExecutor;
import FixedSlicing.Util.FixedSlicingExecutor;
import IndependentPattern.Util.IndependentPatternExecutor;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Exact aggregation-input replay for workloads whose slicing schedules are periodic and known. */
final class KnownPatternInputs {
    private KnownPatternInputs() {
    }

    static void run(Configuration config, List<Query> queries, List<Replay.Strategy> methods, List<Pattern> known,
                    Path input, Path directory, Path manifest, int warmup, int maxWindow, int period,
                    String priceColumn, int priceScale, long skipRows) throws IOException, SQLException {
        int anchor = ((maxWindow + period - 1) / period + 3) * period;
        int measurement = config.duration - warmup;
        if (period % config.fixedSlice != 0 || warmup < anchor || measurement % period != 0 || config.eventRate % 1_000 != 0
                || known.stream().anyMatch(pattern -> pattern.period() != period)) {
            throw new IllegalArgumentException("Known-inputs requires a common period, an aligned fixed grid, "
                    + "enough warm-up for periodic state, and a fixed number of events per millisecond");
        }
        long measuredQueries = 0;
        Map<Long, EnumMap<Aggregate, Integer>>[] samples = createBuckets(period);
        EnumSet<Aggregate> templates = EnumSet.noneOf(Aggregate.class);
        for (Query query : queries) {
            templates.add(query.aggregate);
            if (query.time >= warmup) {
                int slot = (int) (query.time % period);
                EnumMap<Aggregate, Integer> frequencies = samples[slot].computeIfAbsent(query.window,
                        ignored -> new EnumMap<>(Aggregate.class));
                frequencies.merge(query.aggregate, 1, Integer::sum);
                measuredQueries++;
            }
        }

        // Every timestamp in the original event trace has the same positive multiplicity. One
        // event per millisecond preserves all nonempty slices and multiplies only raw-event work.
        DebsEvents trace = DebsEvents.load(input, priceColumn, priceScale, skipRows, 1_000, anchor + period,
                Boolean.getBoolean("dehoc.debs.cycle"));
        int eventsPerMillis = config.eventRate / 1_000;
        try (ExperimentCsv.Table out = new ExperimentCsv.Table(directory, "runs.csv",
                "strategy,status,known_patterns,period_ms,warmup_ms,measurement_ms,event_rate,measured_events,completed_queries,"
                        + "distinct_query_shapes,maintenance_aggregate_updates,slice_inputs,local_raw_inputs,database_raw_inputs,"
                        + "query_aggregation_inputs,total_aggregation_work,manifest,prefix_enabled,"
                        + "prefix_aggregate_updates,prefix_query_operations,precomputed_events,total_window_events")) {
            for (Replay.Strategy method : methods) {
                WindowExecutor executor = executor(config, method, known, templates, maxWindow);
                Work work = count(executor, trace, samples, anchor, eventsPerMillis, measurement / period);
                String name = method.name().toLowerCase(Locale.ROOT).replace('_', '-');
                long queryWork = work.slices + work.localRaw + work.databaseRaw + work.prefixQueries;
                long maintenanceWork = work.updates + work.prefixUpdates;
                out.row(name, "ok", known.size(), period, warmup, measurement, config.eventRate,
                        (long) measurement * eventsPerMillis, measuredQueries, work.shapes, maintenanceWork,
                        work.slices, work.localRaw, work.databaseRaw, queryWork, maintenanceWork + queryWork, manifest,
                        method == Replay.Strategy.DEHOC && Replay.usesPrefixSums(config, known), work.prefixUpdates, work.prefixQueries,
                        work.precomputed, work.windowEvents);
                out.flush();
                System.out.printf(Locale.ROOT, "%s: %,d queries, %,d updates, %,d query inputs%n",
                        name, measuredQueries, maintenanceWork, queryWork);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<Long, EnumMap<Aggregate, Integer>>[] createBuckets(int period) {
        Map<Long, EnumMap<Aggregate, Integer>>[] buckets = (Map<Long, EnumMap<Aggregate, Integer>>[]) new Map<?, ?>[period];
        for (int i = 0; i < period; i++) {
            buckets[i] = new HashMap<>();
        }
        return buckets;
    }

    private static WindowExecutor executor(Configuration config, Replay.Strategy method, List<Pattern> known,
                                           EnumSet<Aggregate> templates, int maxWindow) {
        switch (method) {
            case POSTGRES:
                return null;
            case FIXED_AGG:
                return new FixedSlicingExecutor(config.fixedSlice, maxWindow, templates);
            case INDEPENDENT:
                IndependentPatternExecutor independent = new IndependentPatternExecutor();
                Replay.configureDetector(config, independent, known);
                return independent;
            case DEHOC:
                SharedExecutor shared = new SharedExecutor(null, Replay.usesPrefixSums(config, known));
                Replay.configureDetector(config, new PatternManager(shared), known);
                return shared;
            default:
                throw new IllegalArgumentException("Unsupported known-inputs method: " + method);
        }
    }

    private static Work count(WindowExecutor executor, DebsEvents trace, Map<Long, EnumMap<Aggregate, Integer>>[] samples,
                              int anchor, int eventsPerMillis, int cycles) throws SQLException {
        Work work = new Work();
        long warmupUpdates = 0;
        long warmupPrefixUpdates = 0;
        try (EventStore store = trace.countingStore()) {
            DatabaseBaseline baseline = new DatabaseBaseline(store);
            List<Event> pending = new ArrayList<>();
            for (int time = 0; time < trace.size(); time++) {
                if (time == anchor && executor != null) {
                    warmupUpdates = executor.aggregateUpdates();
                    warmupPrefixUpdates = executor.prefixUpdates();
                }
                if (time >= anchor && !samples[time - anchor].isEmpty()) {
                    store.append(pending);
                    for (Map.Entry<Long, EnumMap<Aggregate, Integer>> entry : samples[time - anchor].entrySet()) {
                        for (Map.Entry<Aggregate, Integer> frequency : entry.getValue().entrySet()) {
                            Query query = new Query(frequency.getKey(), time, entry.getKey());
                            QueryResult reference = baseline.execute(query);
                            QueryResult answer = executor == null ? reference : executor.execute(query, store);
                            if (!Objects.equals(answer.value, reference.value)) {
                                throw new IllegalStateException("Range aggregate mismatch for " + query);
                            }
                            long databaseEvents = store.aggregate(Aggregate.COUNT, answer.missing);
                            long windowEvents = store.aggregate(Aggregate.COUNT, query.range());
                            if (windowEvents != answer.aggregatedMillis + answer.rawInputs + databaseEvents) {
                                throw new IllegalStateException("Event coverage mismatch for " + query);
                            }
                            long weight = frequency.getValue();
                            work.slices += answer.sliceInputs * weight;
                            work.localRaw += answer.rawInputs * weight * eventsPerMillis;
                            work.databaseRaw += databaseEvents * weight * eventsPerMillis;
                            work.precomputed += answer.aggregatedMillis * weight * eventsPerMillis;
                            work.windowEvents += windowEvents * weight * eventsPerMillis;
                            work.prefixQueries += answer.prefixOperations * weight;
                            work.shapes++;
                        }
                    }
                }
                Event event = trace.cyclicEvent(time, time);
                if (executor != null) {
                    executor.ingest(event);
                }
                pending.add(event);
                if (pending.size() == 1_000) {
                    store.append(pending);
                }
            }
            if (executor != null) {
                work.updates = (executor.aggregateUpdates() - warmupUpdates) * eventsPerMillis * cycles;
                work.prefixUpdates = (executor.prefixUpdates() - warmupPrefixUpdates) * cycles;
            }
        }
        return work;
    }

    private static final class Work {
        long updates;
        long slices;
        long localRaw;
        long databaseRaw;
        long shapes;
        long prefixUpdates;
        long prefixQueries;
        long precomputed;
        long windowEvents;
    }
}
