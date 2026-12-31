package Dehoc.Generator;

import Conf.Configuration;
import Dehoc.Model.Aggregate;
import Dehoc.Model.Query;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;

/** Generates actual query arrivals from two recurring families per template and random arrivals. */
public final class QueryGenerator {
    private final Configuration config;
    private final Random random;

    public QueryGenerator(Configuration config) {
        this.config = config;
        random = new Random(config.seed ^ 0x51A71E);
    }

    public List<Query> generate() {
        List<Query> queries = new ArrayList<>();
        for (Aggregate function : Aggregate.values()) {
            recurring(queries, function, config.window1, config.period1, config.start);
            recurring(queries, function, config.window2, config.period2, config.start + config.phaseOffset);
        }
        return addIrregularAndSort(queries, new int[]{config.window2, config.window1}, Aggregate.values());
    }

    /** Keeps the configured pattern count fixed while the period controls the offered query rate. */
    List<Query> generate(int[] windows, int period, int patternsPerBucket, Aggregate[] functions) {
        List<Query> queries = new ArrayList<>();
        int bucketCount = functions.length * windows.length;
        int patternCount = bucketCount * patternsPerBucket;
        int bucket = 0;
        for (Aggregate aggregate : functions) {
            for (int window : windows) {
                for (int phase = 0; phase < patternsPerBucket; phase++) {
                    // At high query rates, windows may share a phase while streams in each bucket keep distinct phases.
                    long offset = period > patternCount
                            ? (long) (bucket + phase * bucketCount) * period / (patternCount + 1)
                            : ((long) phase * period / patternsPerBucket + bucket) % period;
                    recurring(queries, aggregate, window, period, config.start + offset);
                }
                bucket++;
            }
        }
        return addIrregularAndSort(queries, windows, functions);
    }

    List<Query> generate(List<PatternManifest> patterns, int[] windows, Aggregate[] functions) {
        List<Query> queries = new ArrayList<>();
        for (PatternManifest pattern : patterns) {
            recurring(queries, pattern.function, pattern.window, pattern.period,
                    (long) config.start + pattern.phase, new Random(pattern.seed));
        }
        return addIrregularAndSort(queries, windows, functions);
    }

    private List<Query> addIrregularAndSort(List<Query> queries, int[] windows, Aggregate[] functions) {
        for (int i = 0; i < config.irregularQueries; i++) {
            long time = random.nextInt(config.duration);
            int window = windows[random.nextInt(windows.length)];
            queries.add(new Query(functions[i % functions.length], time, window));
        }
        queries.sort(Comparator.comparingLong(query -> query.time));
        return queries;
    }

    private void recurring(List<Query> queries, Aggregate function, int window, int period, long start) {
        recurring(queries, function, window, period, start, random);
    }

    private void recurring(List<Query> queries, Aggregate function, int window, int period, long start, Random source) {
        recurringOccurrences(window, period, start, config.duration, config.jitter, config.missPercent,
                config.changeAt, source, (nominal, time, missing) -> {
                    if (!missing) {
                        queries.add(new Query(function, time, window));
                    }
                });
    }

    /** Uses the normal recurrence generator and keeps the evaluator's labels outside Query. */
    static List<LabeledOccurrence> generateLabeled(List<PatternManifest> patterns, int duration,
                                                    int jitter, int missingPercent) {
        List<LabeledOccurrence> trace = new ArrayList<>();
        for (int index = 0; index < patterns.size(); index++) {
            PatternManifest pattern = patterns.get(index);
            int id = index + 1;
            recurringOccurrences(pattern.window, pattern.period, pattern.phase, duration, jitter, missingPercent,
                    0, new Random(pattern.seed), (nominal, time, missing) ->
                            trace.add(new LabeledOccurrence(id, nominal,
                                    new Query(pattern.function, time, pattern.window), missing)));
        }
        trace.sort(Comparator.comparingLong(occurrence -> occurrence.query.time));
        return trace;
    }

    private static void recurringOccurrences(int window, int period, long start, int duration, int jitter,
                                             int missingPercent, long changeAt, Random source, OccurrenceSink sink) {
        // Use nominal times to keep jitter and missed arrivals from shifting the recurrence grid.
        for (long predicted = start; predicted < (long) duration + jitter; ) {
            long time = predicted + source.nextInt(jitter * 2 + 1) - jitter;
            boolean missing = source.nextInt(100) < missingPercent;
            if (time >= 0 && time < duration) {
                sink.accept(predicted, time, missing);
            }
            int step = period;
            if (changeAt > 0 && predicted >= changeAt) {
                step = Math.min(window, period + Math.max(1, period / 2));
            }
            predicted += step;
        }
    }

    private interface OccurrenceSink {
        void accept(long nominal, long time, boolean missing);
    }

    static final class LabeledOccurrence {
        final int patternId;
        final long nominal;
        final Query query;
        final boolean missing;

        LabeledOccurrence(int patternId, long nominal, Query query, boolean missing) {
            this.patternId = patternId;
            this.nominal = nominal;
            this.query = query;
            this.missing = missing;
        }
    }
}
