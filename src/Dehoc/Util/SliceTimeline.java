package Dehoc.Util;

import Dehoc.Util.WindowExecutor.StateSize;
import Dehoc.Model.Aggregate;
import Dehoc.Model.Event;
import Dehoc.Model.QueryResult;
import Dehoc.Model.TimeRange;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

final class SliceTimeline {
    private final Aggregate function;
    private final ArrayDeque<Slice> completed = new ArrayDeque<>();
    private final SlicePrefixIndex prefix;
    private SliceSchedule schedule;
    private Slice current;

    SliceTimeline(Aggregate function, Runnable prefixUpdated) {
        this.function = function;
        prefix = prefixUpdated == null ? null : new SlicePrefixIndex(prefixUpdated);
    }

    void schedule(SliceSchedule next, long time) {
        advance(time);
        // Seal state already collected under the old schedule so it remains available until expiry.
        if (current != null && current.start < time) {
            current.end = time;
            seal();
        }
        schedule = next;
        current = next == null ? null : new Slice(time, next.at(time));
    }

    int ingest(Event event) {
        advance(event.time);
        if (current == null) {
            return 0;
        }
        if (current.raw != null) {
            current.raw.add(event);
        }
        if (!current.hasAggregate()) {
            return 0;
        }
        current.total += function.increment(event.value);
        current.hasEvents = true;
        return 1;
    }

    void advance(long time) {
        while (current != null && current.end <= time) {
            long nextStart = current.end;
            seal();
            current = new Slice(nextStart, schedule.at(nextStart));
        }
    }

    private void seal() {
        if (current.hasState()) {
            if (prefix == null) {
                completed.addLast(current);
            } else {
                prefix.add(current);
            }
        }
    }

    void expire(long time) {
        if (prefix != null) {
            prefix.expire(time);
            return;
        }
        Iterator<Slice> slices = completed.iterator();
        while (slices.hasNext()) {
            Slice slice = slices.next();
            if (time > slice.aggregateExpiry) {
                slice.aggregateExpiry = SliceSchedule.NO_STATE;
            }
            if (time > slice.rawExpiry) {
                slice.raw = null;
            }
            if (!slice.hasState()) {
                slices.remove();
            }
        }
    }

    boolean inactive() {
        return current == null && (prefix == null ? completed.isEmpty() : prefix.isEmpty());
    }

    void collect(TimeRange window, List<Slice> result) {
        if (prefix == null) {
            for (Slice slice : completed) {
                if (slice.end > window.start && slice.start < window.end) {
                    result.add(slice);
                }
            }
        } else {
            prefix.collect(window.start, window.end, result);
        }
        if (current != null && current.hasState() && current.start < window.end && current.end > window.start) {
            result.add(current);
        }
    }

    /** Assembles a window from this timeline's ordered, disjoint slices. */
    QueryResult assemble(TimeRange window, boolean countInputs) {
        Long value = null;
        long aggregatedMillis = 0;
        long rawMillis = 0;
        long sliceInputs = 0;
        long rawInputs = 0;
        long prefixOperations = 0;
        long cursor = window.start;
        List<TimeRange> missing = new ArrayList<>();
        Iterator<Slice> slices = prefix == null ? completed.iterator() : null;
        Slice slice = nextSlice(slices, window.start);
        while (slice != null && cursor < window.end && slice.start < window.end) {
            long next = slice.end;
            if (slice.end > cursor) {
                long start = Math.max(cursor, slice.start);
                long end = Math.min(window.end, slice.end);
                boolean full = slice.hasAggregate() && start == slice.start && end == slice.end;
                if (full) {
                    SlicePrefixIndex.Span span = prefix == null ? null : prefix.through(slice, window.end);
                    if (span == null) {
                        Long aggregate = slice.aggregate(function);
                        value = function.merge(value, aggregate);
                        if (aggregate != null) {
                            sliceInputs++;
                        }
                    } else {
                        if (span.value != null) {
                            prefixOperations += value == null ? 1 : 2;
                            value = function.merge(value, span.value);
                        }
                        end = span.end;
                        next = end;
                    }
                    aggregatedMillis += end - start;
                } else if (slice.raw != null) {
                    Long raw = slice.scan(function, start, end);
                    if (prefixOperations > 0 && value != null && raw != null) {
                        prefixOperations++;
                    }
                    value = function.merge(value, raw);
                    rawMillis += end - start;
                    if (countInputs) {
                        rawInputs += slice.rawEventCount(start, end);
                    }
                }
                if (full || slice.raw != null) {
                    if (cursor < start) {
                        missing.add(new TimeRange(cursor, start));
                    }
                    cursor = end;
                }
            }
            slice = nextSlice(slices, next);
        }
        if (cursor < window.end) {
            missing.add(new TimeRange(cursor, window.end));
        }
        return new QueryResult(value == null ? function.empty() : value, aggregatedMillis, rawMillis, missing,
                sliceInputs, rawInputs, prefixOperations);
    }

    private Slice nextSlice(Iterator<Slice> slices, long time) {
        if (prefix != null) {
            Slice indexed = prefix.atOrAfter(time);
            if (indexed != null) {
                return indexed;
            }
        } else if (slices.hasNext()) {
            return slices.next();
        }
        return current != null && current.hasState() && current.end > time ? current : null;
    }

    void measure(StateSize size) {
        if (prefix == null) {
            for (Slice slice : completed) {
                slice.measure(size);
            }
        } else {
            prefix.measure(size);
        }
        if (current != null && current.hasState()) {
            current.measure(size);
        }
    }

    static final class Slice {
        final long start;
        long end;
        long aggregateExpiry;
        final long rawExpiry;
        List<Event> raw;
        long total;
        boolean hasEvents;

        Slice(long start, SliceSchedule.SliceSpec spec) {
            this.start = start;
            end = spec.end;
            aggregateExpiry = spec.aggregateExpiry;
            rawExpiry = spec.rawExpiry;
            if (rawExpiry != SliceSchedule.NO_STATE) {
                raw = new ArrayList<>();
            }
        }

        boolean hasAggregate() {
            return aggregateExpiry != SliceSchedule.NO_STATE;
        }

        boolean hasState() {
            return hasAggregate() || raw != null;
        }

        Long aggregate(Aggregate function) {
            if (!hasEvents) {
                return function.empty();
            }
            return total;
        }

        Long scan(Aggregate function, long start, long end) {
            int lo = lowerBound(start);
            int hi = lowerBound(end);
            if (lo == hi) {
                return function.empty();
            }
            if (function == Aggregate.COUNT) {
                return (long) hi - lo;
            }
            long sum = 0;
            for (int i = lo; i < hi; i++) {
                sum += raw.get(i).value;
            }
            return sum;
        }

        int rawEventCount(long start, long end) {
            return lowerBound(end) - lowerBound(start);
        }

        private int lowerBound(long time) {
            int lo = 0;
            int hi = raw.size();
            while (lo < hi) {
                int middle = (lo + hi) >>> 1;
                if (raw.get(middle).time < time) {
                    lo = middle + 1;
                } else {
                    hi = middle;
                }
            }
            return lo;
        }

        void measure(StateSize size) {
            size.add(1, hasAggregate() ? 1 : 0, raw == null ? 0 : raw.size());
        }
    }
}
