package FixedSlicing.Util;

import Database.Util.EventStore;
import Dehoc.Util.StageTimings;
import Dehoc.Util.WindowExecutor;
import Dehoc.Model.Aggregate;
import Dehoc.Model.Event;
import Dehoc.Model.Query;
import Dehoc.Model.QueryResult;
import Dehoc.Model.TimeRange;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;

import static Dehoc.Util.StageTimings.Stage.LOCAL_RESULT_ASSEMBLY;
import static Dehoc.Util.StageTimings.Stage.POSTGRES_FALLBACK;
import static Dehoc.Util.StageTimings.Stage.SLICE_INGEST;
import static Dehoc.Util.StageTimings.Stage.SLICE_QUERY_MAINTENANCE;

/** Maintains fixed-width slice aggregates from time zero for the registered query templates. */
public final class FixedSlicingExecutor implements WindowExecutor {
    private final long width;
    private final long retention;
    private final StageTimings timings;
    private final Map<Aggregate, NavigableMap<Long, Long>> slicesByTemplate = new EnumMap<>(Aggregate.class);
    private long retainedFrom;
    private long aggregateUpdates;

    public FixedSlicingExecutor(long width, long retention, Set<Aggregate> templates) {
        this(width, retention, templates, null);
    }

    public FixedSlicingExecutor(long width, long retention, Set<Aggregate> templates, StageTimings timings) {
        if (width <= 0 || retention <= 0) {
            throw new IllegalArgumentException("Slice width and retention must be positive");
        }
        this.width = width;
        this.retention = retention;
        this.timings = timings;
        for (Aggregate template : templates) {
            slicesByTemplate.put(template, new TreeMap<>());
        }
    }

    @Override
    public void ingest(Event event) {
        long started = timings == null ? 0 : System.nanoTime();
        expire(event.time);
        long start = Math.floorDiv(event.time, width) * width;
        for (Map.Entry<Aggregate, NavigableMap<Long, Long>> template : slicesByTemplate.entrySet()) {
            template.getValue().merge(start, template.getKey().increment(event.value), Long::sum);
        }
        aggregateUpdates += slicesByTemplate.size();
        if (timings != null) {
            timings.record(SLICE_INGEST, System.nanoTime() - started);
        }
    }

    @Override
    public QueryResult execute(Query query, EventStore store) throws SQLException {
        long started = timings == null ? 0 : System.nanoTime();
        expire(query.time);
        long maintained = timings == null ? 0 : System.nanoTime();
        TimeRange window = query.range();
        long start = Math.max(retainedFrom, window.start);
        // Round inward so only complete slices contribute their aggregates.
        long completeStart = ((start + width - 1) / width) * width;
        long completeEnd = Math.floorDiv(window.end, width) * width;
        NavigableMap<Long, Long> slices = slicesByTemplate.get(query.aggregate);
        List<TimeRange> missing = new ArrayList<>(2);
        Long value = query.aggregate.empty();
        long reused = 0;
        long sliceInputs = 0;

        if (slices == null || completeStart >= completeEnd) {
            missing.add(window);
        } else {
            // An absent entry inside the continuously maintained range is an empty slice.
            for (long total : slices.subMap(completeStart, true, completeEnd, false).values()) {
                value = query.aggregate.merge(value, total);
                sliceInputs++;
            }
            reused = completeEnd - completeStart;
            if (window.start < completeStart) {
                missing.add(new TimeRange(window.start, completeStart));
            }
            if (completeEnd < window.end) {
                missing.add(new TimeRange(completeEnd, window.end));
            }
        }

        if (timings != null) {
            timings.record(SLICE_QUERY_MAINTENANCE, maintained - started);
            timings.record(LOCAL_RESULT_ASSEMBLY, System.nanoTime() - maintained);
        }
        if (!missing.isEmpty()) {
            long fallbackStarted = timings == null ? 0 : System.nanoTime();
            Long fallback = store.aggregate(query.aggregate, missing);
            if (timings != null) {
                timings.record(POSTGRES_FALLBACK, System.nanoTime() - fallbackStarted);
            }
            value = query.aggregate.merge(value, fallback);
        }
        return new QueryResult(value, reused, 0, missing, sliceInputs, 0);
    }

    private void expire(long time) {
        // A slice remains available through its end plus the configured retention.
        long cutoff = Math.floorDiv(time - retention - 1, width) * width;
        if (cutoff > retainedFrom) {
            for (NavigableMap<Long, Long> slices : slicesByTemplate.values()) {
                slices.headMap(cutoff, false).clear();
            }
            retainedFrom = cutoff;
        }
    }

    @Override
    public StateSize stateSize() {
        StateSize size = new StateSize();
        for (NavigableMap<Long, Long> slices : slicesByTemplate.values()) {
            size.add(slices.size(), slices.size(), 0);
        }
        return size;
    }

    @Override
    public long aggregateUpdates() {
        return aggregateUpdates;
    }
}
