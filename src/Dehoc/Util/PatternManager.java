package Dehoc.Util;

import Dehoc.Model.Aggregate;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;

import static Dehoc.Util.StageTimings.Stage.SLICE_RESCHEDULE;

/** Maintains shared slicing schedules for patterns that use the same query template. */
public final class PatternManager implements PatternDetector.Listener {
    private final Map<Aggregate, Map<Long, Pattern>> groups = new EnumMap<>(Aggregate.class);
    private final SharedExecutor executor;
    private final StageTimings timings;

    public PatternManager(SharedExecutor executor) {
        this(executor, null);
    }

    public PatternManager(SharedExecutor executor, StageTimings timings) {
        this.executor = executor;
        this.timings = timings;
        for (Aggregate function : Aggregate.values()) {
            groups.put(function, new LinkedHashMap<>());
        }
    }

    @Override
    public void put(Pattern pattern, long time) {
        long started = timings == null ? 0 : System.nanoTime();
        Map<Long, Pattern> group = groups.get(pattern.function);
        group.put(pattern.id, pattern);
        executor.sharedSchedule(pattern.function, new ArrayList<>(group.values()), time);
        if (timings != null) {
            timings.record(SLICE_RESCHEDULE, System.nanoTime() - started);
        }
    }

    @Override
    public void remove(Pattern pattern, long time) {
        long started = timings == null ? 0 : System.nanoTime();
        Map<Long, Pattern> group = groups.get(pattern.function);
        group.remove(pattern.id);
        executor.sharedSchedule(pattern.function, new ArrayList<>(group.values()), time);
        if (timings != null) {
            timings.record(SLICE_RESCHEDULE, System.nanoTime() - started);
        }
    }
}
