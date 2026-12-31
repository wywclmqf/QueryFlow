package Dehoc.Util;

import java.util.ArrayList;
import java.util.List;

interface SliceSchedule {
    long NO_STATE = Long.MIN_VALUE;

    SliceSpec at(long time);

    static SliceSchedule fixedWithRaw(long width, long retention) {
        return time -> {
            long end = (time / width + 1) * width;
            long expiry = end + retention;
            return new SliceSpec(end, expiry, expiry);
        };
    }

    static SliceSchedule predicted(List<Pattern> patterns) {
        List<Region> regions = new ArrayList<>();
        for (Pattern pattern : patterns) {
            double tolerance = pattern.sliceTolerance();
            if (tolerance > 0) {
                regions.add(new Region(pattern, -pattern.window - tolerance, -pattern.window + tolerance, true));
                regions.add(new Region(pattern, -tolerance, tolerance, true));
            }
            Region aggregate = aggregateRegion(pattern);
            if (aggregate != null) {
                regions.add(aggregate);
            }
        }
        return time -> {
            long end = Long.MAX_VALUE;
            long aggregateExpiry = NO_STATE;
            long rawExpiry = NO_STATE;
            for (Region region : regions) {
                long nextStart = region.firstAfter(time, region.start);
                long nextEnd = region.firstAfter(time, region.end);
                end = Math.min(end, Math.min(region.boundary(nextStart, region.start),
                        region.boundary(nextEnd, region.end)));
                long occurrence = nextStart - 1;
                if (occurrence >= 0 && time < region.boundary(occurrence, region.end)) {
                    long expiry = (long) Math.floor(region.pattern.predicted(occurrence)
                            + region.pattern.sliceTolerance());
                    if (region.raw) {
                        rawExpiry = Math.max(rawExpiry, expiry);
                    } else {
                        aggregateExpiry = Math.max(aggregateExpiry, expiry);
                    }
                }
            }
            return new SliceSpec(end, aggregateExpiry, rawExpiry);
        };
    }

    static Region aggregateRegion(Pattern pattern) {
        double tolerance = pattern.sliceTolerance();
        return 2 * tolerance < pattern.window
                ? new Region(pattern, -pattern.window + tolerance, -tolerance, false) : null;
    }

    final class SliceSpec {
        final long end;
        final long aggregateExpiry;
        final long rawExpiry;

        SliceSpec(long end, long aggregateExpiry, long rawExpiry) {
            this.end = end;
            this.aggregateExpiry = aggregateExpiry;
            this.rawExpiry = rawExpiry;
        }
    }

    final class Region {
        final Pattern pattern;
        final double start;
        final double end;
        final boolean raw;

        Region(Pattern pattern, double start, double end, boolean raw) {
            this.pattern = pattern;
            this.start = start;
            this.end = end;
            this.raw = raw;
        }

        long boundary(long occurrence, double offset) {
            // Event times are integers. Rounding a boundary up preserves half-open membership.
            return (long) Math.ceil(pattern.predicted(occurrence) + offset);
        }

        long firstAfter(long time, double offset) {
            long index = Math.max(0, 1 + (long) Math.floor((time - pattern.phase - offset) / pattern.period));
            // Correct rounding when the estimated index lands exactly at a boundary.
            if (index > 0 && boundary(index - 1, offset) > time) {
                return index - 1;
            }
            if (boundary(index, offset) <= time) {
                return index + 1;
            }
            return index;
        }
    }
}
