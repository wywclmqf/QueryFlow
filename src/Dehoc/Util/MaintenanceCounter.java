package Dehoc.Util;

import Dehoc.Model.Aggregate;
import Dehoc.Model.Query;

import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Counts ingest-side updates on a uniformly timestamped event trace. */
public final class MaintenanceCounter implements PatternDetector.Listener {
    private final int start;
    private final int end;
    private final Map<Aggregate, int[]> coverage = new EnumMap<>(Aggregate.class);
    private final Map<Long, ActivePattern> active = new HashMap<>();
    private long independentMillis;

    private MaintenanceCounter(int start, int end) {
        this.start = start;
        this.end = end;
    }

    public static Result count(List<Query> queries, int start, int end, int eventRate, int matchedSearchInterval) {
        if (eventRate <= 0 || eventRate % 1_000 != 0) {
            throw new IllegalArgumentException("Maintenance recount requires a fixed number of events per millisecond");
        }
        MaintenanceCounter counter = new MaintenanceCounter(start, end);
        PatternDetector detector = new PatternDetector(counter, matchedSearchInterval);
        long deadline = detector.nextDeadline();
        long measuredQueries = 0;
        for (Query query : queries) {
            while (deadline <= query.time) {
                detector.advance(deadline);
                deadline = detector.nextDeadline();
            }
            detector.observe(query);
            deadline = detector.nextDeadline();
            if (query.time >= start) {
                measuredQueries++;
            }
        }
        while (deadline < end) {
            detector.advance(deadline);
            deadline = detector.nextDeadline();
        }
        for (ActivePattern tracked : counter.active.values()) {
            counter.countVersion(tracked, end);
        }
        int eventsPerMillis = eventRate / 1_000;
        return new Result(counter.independentMillis * eventsPerMillis, counter.sharedMillis() * eventsPerMillis,
                measuredQueries, detector.detectedCount());
    }

    @Override
    public void put(Pattern pattern, long time) {
        ActivePattern previous = active.put(pattern.id(), new ActivePattern(pattern, time));
        if (previous != null) {
            countVersion(previous, time);
        }
    }

    @Override
    public void remove(Pattern pattern, long time) {
        countVersion(active.remove(pattern.id()), time);
    }

    private void countVersion(ActivePattern tracked, long retiredAt) {
        long from = Math.max(start, tracked.startedAt);
        long to = Math.min(end, retiredAt);
        SliceSchedule.Region region = SliceSchedule.aggregateRegion(tracked.pattern);
        if (region == null || from >= to) {
            return;
        }
        long occurrence = region.firstAfter(from, region.end);
        long left = Math.max(from, region.boundary(occurrence, region.start));
        if (left >= to) {
            return;
        }
        // Windows at least one millisecond wider than their period have continuous coverage.
        if (region.end - region.start >= tracked.pattern.period() + 1) {
            countInterval(tracked.pattern.function(), left, to);
            return;
        }
        while (left < to) {
            long right = Math.min(to, region.boundary(occurrence, region.end));
            if (left < right) {
                countInterval(tracked.pattern.function(), left, right);
                from = right;
            }
            occurrence++;
            left = Math.max(from, region.boundary(occurrence, region.start));
        }
    }

    private void countInterval(Aggregate function, long from, long to) {
        // Count every pattern's updates independently, and the union once for shared slicing.
        independentMillis += to - from;
        int[] edges = coverage.computeIfAbsent(function, ignored -> new int[end - start + 1]);
        edges[(int) (from - start)]++;
        edges[(int) (to - start)]--;
    }

    private long sharedMillis() {
        long total = 0;
        for (int[] edges : coverage.values()) {
            int overlaps = 0;
            for (int i = 0; i < edges.length - 1; i++) {
                overlaps += edges[i];
                if (overlaps > 0) {
                    total++;
                }
            }
        }
        return total;
    }

    private static final class ActivePattern {
        final Pattern pattern;
        final long startedAt;

        ActivePattern(Pattern pattern, long startedAt) {
            this.pattern = pattern;
            this.startedAt = startedAt;
        }
    }

    public static final class Result {
        public final long independentUpdates;
        public final long sharedUpdates;
        public final long measuredQueries;
        public final long detectedPatterns;

        Result(long independentUpdates, long sharedUpdates, long measuredQueries, long detectedPatterns) {
            this.independentUpdates = independentUpdates;
            this.sharedUpdates = sharedUpdates;
            this.measuredQueries = measuredQueries;
            this.detectedPatterns = detectedPatterns;
        }
    }
}
