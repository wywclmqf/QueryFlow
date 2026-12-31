package Dehoc.Util;

import Database.Util.EventStore;
import Dehoc.Model.Aggregate;
import Dehoc.Model.Event;
import Dehoc.Model.Query;
import Dehoc.Model.QueryResult;
import Dehoc.Model.TimeRange;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static Dehoc.Util.StageTimings.Stage.LOCAL_RESULT_ASSEMBLY;
import static Dehoc.Util.StageTimings.Stage.POSTGRES_FALLBACK;
import static Dehoc.Util.StageTimings.Stage.SLICE_INGEST;
import static Dehoc.Util.StageTimings.Stage.SLICE_QUERY_MAINTENANCE;

/** Maintains slice timelines and answers windows with exact PostgreSQL fallback. */
public abstract class SliceExecutor implements WindowExecutor {
    private final Map<Aggregate, Map<Long, SliceTimeline>> timelines = new EnumMap<>(Aggregate.class);
    private final StageTimings timings;
    private final Runnable prefixUpdated;
    private long nextMaintenance;
    private long aggregateUpdates;
    private long prefixUpdates;

    protected SliceExecutor() {
        this(null);
    }

    SliceExecutor(StageTimings timings) {
        this(timings, false);
    }

    SliceExecutor(StageTimings timings, boolean usePrefixSums) {
        this.timings = timings;
        prefixUpdated = usePrefixSums ? () -> prefixUpdates++ : null;
        for (Aggregate function : Aggregate.values()) {
            timelines.put(function, new LinkedHashMap<>());
        }
    }

    protected final void schedulePatterns(Aggregate function, long id, List<Pattern> patterns, long time) {
        setSchedule(function, id, patterns.isEmpty() ? null : SliceSchedule.predicted(patterns), time);
    }

    final void setSchedule(Aggregate function, long id, SliceSchedule schedule, long time) {
        Map<Long, SliceTimeline> group = timelines.get(function);
        SliceTimeline timeline = group.get(id);
        if (schedule != null && timeline == null) {
            timeline = new SliceTimeline(function, prefixUpdated);
            group.put(id, timeline);
        }
        if (timeline != null) {
            timeline.schedule(schedule, time);
            timeline.expire(time);
        }
    }

    @Override
    public void ingest(Event event) {
        long started = timings == null ? 0 : System.nanoTime();
        if (event.time >= nextMaintenance) {
            for (Aggregate function : Aggregate.values()) {
                maintain(function, event.time);
            }
            nextMaintenance = event.time + 1_000;
        }
        for (Map<Long, SliceTimeline> group : timelines.values()) {
            for (SliceTimeline timeline : group.values()) {
                aggregateUpdates += timeline.ingest(event);
            }
        }
        if (timings != null) {
            timings.record(SLICE_INGEST, System.nanoTime() - started);
        }
    }

    private void maintain(Aggregate function, long time) {
        Map<Long, SliceTimeline> group = timelines.get(function);
        for (SliceTimeline timeline : group.values()) {
            timeline.advance(time);
            timeline.expire(time);
        }
        group.values().removeIf(SliceTimeline::inactive);
    }

    @Override
    public QueryResult execute(Query query, EventStore store) throws SQLException {
        long started = timings == null ? 0 : System.nanoTime();
        maintain(query.aggregate, query.time);
        long maintained = timings == null ? 0 : System.nanoTime();
        QueryResult local = assemble(query.aggregate, query.range(), timelines.get(query.aggregate), store.countsQueryInputs());
        long assembled = timings == null ? 0 : System.nanoTime();
        if (timings != null) {
            timings.record(SLICE_QUERY_MAINTENANCE, maintained - started);
            timings.record(LOCAL_RESULT_ASSEMBLY, assembled - maintained);
        }
        if (local.missing.isEmpty()) {
            return local;
        }
        long fallbackStarted = timings == null ? 0 : System.nanoTime();
        Long fallback = store.aggregate(query.aggregate, local.missing);
        if (timings != null) {
            timings.record(POSTGRES_FALLBACK, System.nanoTime() - fallbackStarted);
        }
        long prefixWork = local.prefixOperations;
        if (prefixWork > 0 && local.value != null && fallback != null) {
            prefixWork++;
        }
        return new QueryResult(query.aggregate.merge(local.value, fallback), local.aggregatedMillis,
                local.rawMillis, local.missing, local.sliceInputs, local.rawInputs, prefixWork);
    }

    QueryResult assemble(Aggregate function, TimeRange window, Map<Long, SliceTimeline> group, boolean countInputs) {
        List<SliceTimeline.Slice> slices = new ArrayList<>();
        for (SliceTimeline timeline : group.values()) {
            timeline.collect(window, slices);
        }
        // Stable ordering also makes overlapping independent timelines deterministic.
        slices.sort(Comparator.comparingLong((SliceTimeline.Slice slice) -> slice.start)
                .thenComparing(Comparator.comparingLong((SliceTimeline.Slice slice) -> slice.end).reversed()));
        QueryCoverage covered = new QueryCoverage();
        Long value = function.empty();
        long aggregatedMillis = 0;
        long sliceInputs = 0;
        // Reuse an aggregate only when its entire slice fits inside the uncovered window.
        for (SliceTimeline.Slice slice : slices) {
            if (slice.hasAggregate() && slice.start >= window.start && slice.end <= window.end
                    && !covered.overlaps(slice.start, slice.end)) {
                Long aggregate = slice.aggregate(function);
                value = function.merge(value, aggregate);
                if (aggregate != null) {
                    sliceInputs++;
                }
                covered.add(slice.start, slice.end);
                aggregatedMillis += slice.end - slice.start;
            }
        }
        long rawMillis = 0;
        long rawInputs = 0;
        for (SliceTimeline.Slice slice : slices) {
            if (slice.raw != null) {
                long start = Math.max(slice.start, window.start);
                long end = Math.min(slice.end, window.end);
                // Raw events can fill subranges, including slices cut by the query boundary.
                for (TimeRange gap : covered.missing(start, end)) {
                    value = function.merge(value, slice.scan(function, gap.start, gap.end));
                    covered.add(gap.start, gap.end);
                    rawMillis += gap.end - gap.start;
                    if (countInputs) {
                        rawInputs += slice.rawEventCount(gap.start, gap.end);
                    }
                }
            }
        }
        return new QueryResult(value, aggregatedMillis, rawMillis, covered.missing(window.start, window.end),
                sliceInputs, rawInputs);
    }

    @Override
    public StateSize stateSize() {
        StateSize size = new StateSize();
        for (Map<Long, SliceTimeline> group : timelines.values()) {
            for (SliceTimeline timeline : group.values()) {
                timeline.measure(size);
            }
        }
        return size;
    }

    @Override
    public long aggregateUpdates() {
        return aggregateUpdates;
    }

    @Override
    public long prefixUpdates() {
        return prefixUpdates;
    }
}
