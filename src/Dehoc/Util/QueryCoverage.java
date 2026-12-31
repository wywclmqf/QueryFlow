package Dehoc.Util;

import Dehoc.Model.TimeRange;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

final class QueryCoverage {
    private final TreeMap<Long, Long> intervals = new TreeMap<>();

    boolean overlaps(long start, long end) {
        Map.Entry<Long, Long> previous = intervals.floorEntry(start);
        if (previous != null && previous.getValue() > start) {
            return true;
        }
        Long nextStart = intervals.ceilingKey(start);
        return nextStart != null && nextStart < end;
    }

    void add(long start, long end) {
        intervals.put(start, end);
    }

    List<TimeRange> missing(long start, long end) {
        List<TimeRange> result = new ArrayList<>();
        long cursor = start;
        Map.Entry<Long, Long> previous = intervals.floorEntry(start);
        if (previous != null) {
            cursor = Math.max(cursor, previous.getValue());
        }
        for (Map.Entry<Long, Long> entry : intervals.tailMap(start, false).entrySet()) {
            if (entry.getKey() >= end) {
                break;
            }
            if (cursor < entry.getKey()) {
                result.add(new TimeRange(cursor, entry.getKey()));
            }
            cursor = Math.max(cursor, entry.getValue());
        }
        if (cursor < end) {
            result.add(new TimeRange(cursor, end));
        }
        return result;
    }
}
