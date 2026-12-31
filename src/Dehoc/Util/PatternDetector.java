package Dehoc.Util;

import Conf.Configuration;
import Dehoc.Model.Aggregate;
import Dehoc.Model.Query;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Learns recurring arrivals separately for each query template and window length. */
public final class PatternDetector {
    private static final int STABLE_MATCHES = 2;
    private static final int MATCHED_SEARCH_BUDGET = 128;

    /** Receives lifecycle changes as the replay advances, including retirement during query gaps. */
    public interface Listener {
        void put(Pattern pattern, long time);

        void remove(Pattern pattern, long time);
    }

    private final Map<Aggregate, Map<Long, Bucket>> groups = new EnumMap<>(Aggregate.class);
    private final Listener listener;
    private final int matchedSearchInterval;
    private long nextId = 1;
    private long detected;
    private long updated;
    private long retired;
    private long stableMatchedQueries;
    private long matchedSearches;

    public PatternDetector(Listener listener) {
        this(listener, Configuration.DEFAULT_MATCHED_SEARCH_INTERVAL);
    }

    public PatternDetector(Listener listener, int matchedSearchInterval) {
        if (matchedSearchInterval < 0) {
            throw new IllegalArgumentException("The matched search interval must be nonnegative");
        }
        this.listener = listener;
        this.matchedSearchInterval = matchedSearchInterval;
        for (Aggregate function : Aggregate.values()) {
            groups.put(function, new LinkedHashMap<>());
        }
    }

    public void observe(Query query) {
        Bucket bucket = groups.get(query.aggregate).computeIfAbsent(query.window, ignored -> new Bucket());
        boolean stableMatch = false;
        for (Tracked tracked : bucket.patterns) {
            Pattern pattern = tracked.pattern;
            if (pattern.nearest(query.time) == tracked.next && pattern.matches(query.time)) {
                // Keep the closest arrival while this occurrence's matching interval is open.
                double distance = Math.abs(query.time - pattern.predicted(tracked.next));
                if (tracked.candidate == null || distance < tracked.distance) {
                    tracked.candidate = query.time;
                    tracked.distance = distance;
                }
                tracked.lastMatch = query.time;
                stableMatch |= tracked.consecutiveMatches >= STABLE_MATCHES;
            }
        }
        List<Long> chain = bucket.chain;
        int first = lowerBound(chain, chain.size(), query.time - 2 * query.window);
        chain.subList(0, first).clear();
        if (stableMatch) {
            stableMatchedQueries++;
            if (matchedSearchInterval != 0 && ++bucket.stableMatchesSinceSearch == matchedSearchInterval) {
                // A matched arrival can also provide evidence for a different period or phase.
                bucket.stableMatchesSinceSearch = 0;
                matchedSearches++;
                initialize(query, bucket, MATCHED_SEARCH_BUDGET);
            }
        } else {
            bucket.stableMatchesSinceSearch = 0;
            initialize(query, bucket, Integer.MAX_VALUE);
        }
        chain.add(query.time);
    }

    private void initialize(Query query, Bucket bucket, int remainingCandidates) {
        List<Long> chain = bucket.chain;
        long c = query.time;
        for (int middle = chain.size() - 1; middle > 0; middle--) {
            if (remainingCandidates-- == 0) {
                return;
            }
            long b = chain.get(middle);
            if (b >= c) {
                continue;
            }
            // Equal gaps between a, b, and c put the first arrival at 2b - c.
            long ideal = 2 * b - c;
            int bound = lowerBound(chain, middle, b);
            int right = lowerBound(chain, bound, ideal);
            int left = right - 1;
            while (left >= 0 || right < bound) {
                if (remainingCandidates-- == 0) {
                    return;
                }
                boolean takeLeft = right == bound
                        || (left >= 0 && ideal - chain.get(left) <= chain.get(right) - ideal);
                long a = takeLeft ? chain.get(left--) : chain.get(right++);
                double variation = Math.abs(a - ideal);
                if (1.25 * variation > Pattern.MATCH_LIMIT * query.window) {
                    break;
                }
                double period = (c - a) / 2.0;
                double deviation = variation / 4;
                if (deviation + variation > Pattern.MATCH_LIMIT * period || alreadyTracked(bucket, a, b, c, period)) {
                    continue;
                }
                if (variation == 0) {
                    deviation = Pattern.MATCH_LIMIT * period / 2;
                    variation = deviation;
                }
                Pattern pattern = new Pattern(nextId++, query.aggregate, query.window, a, period, deviation, variation);
                bucket.patterns.add(new Tracked(pattern, b, c));
                listener.put(pattern, c);
                detected++;
                return;
            }
        }
    }

    private boolean alreadyTracked(Bucket bucket, long a, long b, long c, double period) {
        for (Tracked tracked : bucket.patterns) {
            Pattern pattern = tracked.pattern;
            // Three arrivals on an existing grid are also explained by skipping its occurrences.
            long multiple = Math.round(period / pattern.period);
            if (multiple >= 1 && Math.abs(multiple * pattern.period - period)
                    <= Pattern.MATCH_LIMIT * Math.min(pattern.period, period)
                    && near(pattern, a) && near(pattern, b) && near(pattern, c)) {
                return true;
            }
        }
        return false;
    }

    private boolean near(Pattern pattern, long time) {
        return Math.abs(time - pattern.predicted(pattern.nearest(time))) <= Pattern.MATCH_LIMIT * pattern.period;
    }

    public long nextDeadline() {
        long deadline = Long.MAX_VALUE;
        for (Map<Long, Bucket> group : groups.values()) {
            for (Bucket bucket : group.values()) {
                for (Tracked tracked : bucket.patterns) {
                    deadline = Math.min(deadline, tracked.deadline());
                }
            }
        }
        return deadline;
    }

    public void advance(long time) {
        for (Map<Long, Bucket> group : groups.values()) {
            for (Bucket bucket : group.values()) {
                Iterator<Tracked> patterns = bucket.patterns.iterator();
                while (patterns.hasNext()) {
                    Tracked tracked = patterns.next();
                    while (tracked.deadline() <= time) {
                        if (time >= tracked.lastMatch + 2 * tracked.pattern.window || closeOccurrence(tracked, time)) {
                            patterns.remove();
                            listener.remove(tracked.pattern, time);
                            retired++;
                            break;
                        }
                    }
                }
            }
        }
    }

    public long detectedCount() {
        return detected;
    }

    public long updatedCount() {
        return updated;
    }

    public long retiredCount() {
        return retired;
    }

    public long stableMatchedQueryCount() {
        return stableMatchedQueries;
    }

    public long matchedSearchCount() {
        return matchedSearches;
    }

    private boolean closeOccurrence(Tracked tracked, long time) {
        long occurrence = tracked.next++;
        if (tracked.candidate == null) {
            tracked.consecutiveMatches = 0;
            return ++tracked.misses == 3;
        }
        long selected = tracked.candidate;
        tracked.candidate = null;
        tracked.misses = 0;
        if (tracked.consecutiveMatches < STABLE_MATCHES) {
            tracked.consecutiveMatches++;
        }
        Pattern old = tracked.pattern;
        List<Selection> history = tracked.history;
        history.add(new Selection(occurrence, selected));
        while (history.size() > 3 && history.get(0).time < selected - 2 * old.window) {
            history.remove(0);
        }
        double deviation = 0;
        double variation = 0;
        Selection previous = null;
        for (Selection item : history) {
            deviation = Math.max(deviation, Math.abs(item.time - old.predicted(item.occurrence)));
            if (previous != null) {
                double interval = (double) (item.time - previous.time) / (item.occurrence - previous.occurrence);
                variation = Math.max(variation, Math.abs(interval - old.period));
            }
            previous = item;
        }
        double period = (double) (selected - old.phase) / occurrence;
        if (period != old.period || deviation != old.deviation || variation != old.variation) {
            tracked.pattern = new Pattern(old.id, old.function, old.window, old.phase, period, deviation, variation);
            listener.put(tracked.pattern, time);
            updated++;
        }
        return false;
    }

    private static int lowerBound(List<Long> times, int end, long time) {
        int start = 0;
        while (start < end) {
            int middle = (start + end) >>> 1;
            if (times.get(middle) < time) {
                start = middle + 1;
            } else {
                end = middle;
            }
        }
        return start;
    }

    private static final class Bucket {
        final List<Long> chain = new ArrayList<>();
        final List<Tracked> patterns = new ArrayList<>();
        int stableMatchesSinceSearch;
    }

    private static final class Tracked {
        final List<Selection> history = new ArrayList<>();
        Pattern pattern;
        long next = 3;
        long lastMatch;
        Long candidate;
        double distance;
        int misses;
        int consecutiveMatches;

        Tracked(Pattern pattern, long middle, long last) {
            this.pattern = pattern;
            lastMatch = last;
            history.add(new Selection(0, pattern.phase));
            history.add(new Selection(1, middle));
            history.add(new Selection(2, last));
        }

        long deadline() {
            long closes = (long) Math.floor(pattern.predicted(next) + pattern.matchTolerance()) + 1;
            return Math.min(closes, lastMatch + 2 * pattern.window);
        }
    }

    private static final class Selection {
        final long occurrence;
        final long time;

        Selection(long occurrence, long time) {
            this.occurrence = occurrence;
            this.time = time;
        }
    }
}
