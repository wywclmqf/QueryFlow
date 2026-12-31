package Dehoc.Util;

import Dehoc.Model.Aggregate;
import Dehoc.Model.QueryResult;
import Dehoc.Model.TimeRange;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/** Maintains one shared slice timeline for all patterns of a query template. */
public final class SharedExecutor extends SliceExecutor {
    private static final long SHARED = 0;

    public SharedExecutor() {
        this(null);
    }

    public SharedExecutor(StageTimings timings) {
        super(timings);
    }

    public SharedExecutor(StageTimings timings, boolean usePrefixSums) {
        super(timings, usePrefixSums);
    }

    @Override
    QueryResult assemble(Aggregate function, TimeRange window, Map<Long, SliceTimeline> group, boolean countInputs) {
        SliceTimeline timeline = group.get(SHARED);
        if (timeline != null) {
            return timeline.assemble(window, countInputs);
        }
        List<TimeRange> missing = window.start < window.end
                ? Collections.singletonList(window) : Collections.emptyList();
        return new QueryResult(function.empty(), 0, 0, missing);
    }

    void sharedSchedule(Aggregate function, List<Pattern> patterns, long time) {
        schedulePatterns(function, SHARED, patterns, time);
    }

    public void fixedSlicesWithRaw(long width, long retention) {
        SliceSchedule schedule = SliceSchedule.fixedWithRaw(width, retention);
        for (Aggregate function : Aggregate.values()) {
            setSchedule(function, SHARED, schedule, 0);
        }
    }
}
