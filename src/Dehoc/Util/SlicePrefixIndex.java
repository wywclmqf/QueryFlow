package Dehoc.Util;

import Dehoc.Util.SliceTimeline.Slice;
import Dehoc.Util.WindowExecutor.StateSize;

import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.PriorityQueue;
import java.util.TreeMap;

/** Indexes sealed slices and tracks uninterrupted coverage by live aggregates. */
final class SlicePrefixIndex {
    private final NavigableMap<Long, Entry> slices = new TreeMap<>();
    private final NavigableMap<Long, Long> runs = new TreeMap<>();
    private final PriorityQueue<Entry> expiry = new PriorityQueue<>((a, b) -> Long.compare(a.expiresAt(), b.expiresAt()));
    private final Runnable aggregateUpdated;
    private long total;
    private long nonempty;

    SlicePrefixIndex(Runnable aggregateUpdated) {
        this.aggregateUpdated = aggregateUpdated;
    }

    void add(Slice slice) {
        Entry entry = new Entry(slice, total, nonempty);
        if (slice.hasAggregate()) {
            if (slice.hasEvents) {
                total += slice.total;
                nonempty++;
                aggregateUpdated.run();
            }
            entry.totalAfter = total;
            entry.nonemptyAfter = nonempty;
            Map.Entry<Long, Long> preceding = runs.lastEntry();
            long start = preceding != null && preceding.getValue() == slice.start ? preceding.getKey() : slice.start;
            runs.put(start, slice.end);
        }
        slices.put(slice.start, entry);
        expiry.add(entry);
    }

    void expire(long time) {
        while (!expiry.isEmpty() && expiry.peek().expiresAt() < time) {
            Entry entry = expiry.remove();
            Slice slice = entry.slice;
            if (slice.hasAggregate() && slice.aggregateExpiry < time) {
                removeFromRun(slice);
                slice.aggregateExpiry = SliceSchedule.NO_STATE;
            }
            if (slice.rawExpiry < time) {
                slice.raw = null;
            }
            if (slice.hasState()) {
                expiry.add(entry);
            } else {
                slices.remove(slice.start);
            }
        }
    }

    private void removeFromRun(Slice slice) {
        Map.Entry<Long, Long> run = runs.floorEntry(slice.start);
        long start = run.getKey();
        long end = run.getValue();
        runs.remove(start);
        if (start < slice.start) {
            runs.put(start, slice.start);
        }
        if (slice.end < end) {
            runs.put(slice.end, end);
        }
    }

    Slice atOrAfter(long time) {
        Map.Entry<Long, Entry> entry = slices.floorEntry(time);
        if (entry == null || entry.getValue().slice.end <= time) {
            entry = slices.ceilingEntry(time);
        }
        return entry == null ? null : entry.getValue().slice;
    }

    Span through(Slice first, long limit) {
        Entry start = slices.get(first.start);
        if (start == null) {
            return null; // The current in-progress slice has no prefix value.
        }
        long end = Math.min(limit, runs.floorEntry(first.start).getValue());
        Map.Entry<Long, Entry> candidate = slices.lowerEntry(end);
        if (candidate.getValue().slice.end > end) {
            candidate = slices.lowerEntry(candidate.getKey());
        }
        Entry last = candidate.getValue();
        if (last == start) {
            return null;
        }
        Long value = last.nonemptyAfter == start.nonemptyBefore ? null : last.totalAfter - start.totalBefore;
        return new Span(last.slice.end, value);
    }

    boolean isEmpty() {
        return slices.isEmpty();
    }

    void collect(long start, long end, List<Slice> result) {
        for (Slice slice = atOrAfter(start); slice != null && slice.start < end; slice = atOrAfter(slice.end)) {
            result.add(slice);
        }
    }

    void measure(StateSize size) {
        for (Entry entry : slices.values()) {
            entry.slice.measure(size);
            if (entry.slice.hasAggregate()) {
                size.add(0, 2, 0);
            }
        }
    }

    private static final class Entry {
        final Slice slice;
        final long totalBefore;
        final long nonemptyBefore;
        long totalAfter;
        long nonemptyAfter;

        Entry(Slice slice, long totalBefore, long nonemptyBefore) {
            this.slice = slice;
            this.totalBefore = totalBefore;
            this.nonemptyBefore = nonemptyBefore;
        }

        long expiresAt() {
            long aggregate = slice.hasAggregate() ? slice.aggregateExpiry : Long.MAX_VALUE;
            long raw = slice.raw != null ? slice.rawExpiry : Long.MAX_VALUE;
            return Math.min(aggregate, raw);
        }
    }

    static final class Span {
        final long end;
        final Long value;

        Span(long end, Long value) {
            this.end = end;
            this.value = value;
        }
    }
}
