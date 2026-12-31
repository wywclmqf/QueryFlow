package Dehoc.Generator;

import Conf.Configuration;
import Dehoc.Model.Aggregate;
import Dehoc.Util.Pattern;
import Dehoc.Util.PatternDetector;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

/** Evaluates the existing detector against recurring query patterns on a logical clock. */
public final class PatternDetectionExperiment {
    private static final int PERIOD_MS = 1_000;
    private static final int WARMUP_MS = 30_000;
    private static final int DURATION_MS = 150_000;
    private static final int CHECKPOINT_INTERVAL_MS = 1_000;
    private static final int GROUPS = 5;
    private static final int PATTERNS_PER_GROUP = 2;
    private static final int FIXED_JITTER_MS = 20;
    private static final int PERIOD_ERROR_MS = 50;
    private static final int PHASE_ERROR_MS = 100;
    private static final int[] PERCENTAGES = {0, 5, 10, 20, 30, 40, 50};
    private static final int[] SEEDS = {42, 43, 44};

    public static void main(String[] args) throws IOException {
        if (args.length != 1) {
            throw new IllegalArgumentException("Usage: PatternDetectionExperiment <output-dir>");
        }
        Path output = Paths.get(args[0]).toAbsolutePath().normalize();
        Files.createDirectories(output);
        writeConfiguration(output);
        Map<Integer, List<PatternManifest>> truthBySeed = new LinkedHashMap<>();
        try (ExperimentCsv.Table truth = new ExperimentCsv.Table(output, "ground_truth_patterns.csv",
                "trial_seed,pattern_id,aggregate,window_ms,period_ms,phase_ms,arrival_seed")) {
            for (int seed : SEEDS) {
                List<PatternManifest> patterns = generateTruth(seed);
                truthBySeed.put(seed, patterns);
                for (int i = 0; i < patterns.size(); i++) {
                    PatternManifest pattern = patterns.get(i);
                    truth.row(seed, i + 1, pattern.function, pattern.window, pattern.period, pattern.phase, pattern.seed);
                }
            }
        }

        try (ExperimentCsv.Table runs = new ExperimentCsv.Table(output, "pattern_detection_runs.csv",
                     "run_id,panel,trial_seed,timing_deviation_percent,jitter_ms,missing_query_probability_percent,"
                             + "observed_missing_query_percent,eligible_queries,received_queries,missing_queries,"
                             + "checkpoints,tp,fp,fn,precision,recall,detected,updated,retired");
             ExperimentCsv.Table snapshots = new ExperimentCsv.Table(output, "pattern_detection_checkpoints.csv",
                     "run_id,time_ms,true_patterns,active_detected_patterns,tp,fp,fn,precision,recall");
             ExperimentCsv.Table arrivals = new ExperimentCsv.Table(output, "query_trace.csv",
                     "run_id,pattern_id,nominal_time_ms,arrival_time_ms,window_ms,missing,measured");
             ExperimentCsv.Table a = new ExperimentCsv.Table(output, "a_timing_deviation_precision_recall.csv",
                     "timing_deviation_percent,jitter_ms,missing_query_probability_percent,runs,"
                             + "mean_precision,sd_precision,precision_runs,mean_recall,sd_recall");
             ExperimentCsv.Table b = new ExperimentCsv.Table(output, "b_missing_queries_precision_recall.csv",
                     "missing_query_probability_percent,jitter_ms,mean_observed_missing_query_percent,runs,"
                             + "mean_precision,sd_precision,precision_runs,mean_recall,sd_recall")) {
            for (int percent : PERCENTAGES) {
                List<Score> jitter = new ArrayList<>();
                List<Score> missing = new ArrayList<>();
                int jitterMs = PERIOD_MS * percent / 100;
                for (int seed : SEEDS) {
                    List<PatternManifest> truth = truthBySeed.get(seed);
                    jitter.add(run("a", percent, seed, jitterMs, 0, truth, runs, snapshots, arrivals));
                    missing.add(run("b", percent, seed, FIXED_JITTER_MS, percent, truth, runs, snapshots, arrivals));
                }
                summarize(a, percent, jitterMs, 0, jitter);
                double observed = missing.stream().mapToDouble(score -> score.missingPercent).average().getAsDouble();
                summarize(b, percent, FIXED_JITTER_MS, observed, missing);
            }
        }
        System.out.println("Experiment CSV files: " + output);
    }

    private static void writeConfiguration(Path output) throws IOException {
        try (ExperimentCsv.Table config = new ExperimentCsv.Table(output, "experiment_configuration.csv", "parameter,value")) {
            config.row("aggregation", Aggregate.SUM);
            config.row("window_ms", "five distinct integer windows drawn uniformly between 1000 and 5000 per seed");
            config.row("groups", GROUPS);
            config.row("patterns_per_group", PATTERNS_PER_GROUP);
            config.row("period_ms", PERIOD_MS);
            config.row("query_phase_separation_ms", "uniform 350 to 450, inclusive, within each group");
            config.row("levels_percent", "0|5|10|20|30|40|50");
            config.row("a_timing_deviation_definition", "100 * symmetric jitter half-width / period");
            config.row("a_missing_percent", 0);
            config.row("b_jitter_ms", FIXED_JITTER_MS);
            config.row("b_missing_definition", "independent omission probability for each occurrence");
            config.row("matched_search_interval", Configuration.DEFAULT_MATCHED_SEARCH_INTERVAL);
            config.row("warmup_ms", WARMUP_MS);
            config.row("measurement_ms", DURATION_MS - WARMUP_MS);
            config.row("snapshot_interval_ms", CHECKPOINT_INTERVAL_MS);
            config.row("trial_seeds", "42|43|44");
            config.row("period_match_max_error_ms", PERIOD_ERROR_MS);
            config.row("phase_match_max_error_ms", PHASE_ERROR_MS);
            config.row("scoring", "one-to-one matches on group, period and phase at each snapshot; "
                    + "pool TP, FP and FN within each run, then average across seeds");
            config.row("undefined_precision", "blank if a run has no detections; excluded from the precision mean");
        }
    }

    private static List<PatternManifest> generateTruth(int seed) {
        Random random = new Random(seed);
        Set<Integer> windows = new HashSet<>();
        List<PatternManifest> patterns = new ArrayList<>();
        while (windows.size() < GROUPS) {
            int window = 1_000 + random.nextInt(4_001);
            if (windows.add(window)) {
                int phase = random.nextInt(PERIOD_MS);
                int secondPhase = (phase + 350 + random.nextInt(101)) % PERIOD_MS;
                patterns.add(new PatternManifest(Aggregate.SUM, window, PERIOD_MS, phase, random.nextLong()));
                patterns.add(new PatternManifest(Aggregate.SUM, window, PERIOD_MS, secondPhase, random.nextLong()));
            }
        }
        return patterns;
    }

    private static Score run(String panel, int percent, int seed, int jitterMs, int missingPercent,
                             List<PatternManifest> truth, ExperimentCsv.Table runs, ExperimentCsv.Table snapshots,
                             ExperimentCsv.Table arrivals) throws IOException {
        String id = panel + "-" + percent + "-" + seed;
        List<QueryGenerator.LabeledOccurrence> trace = QueryGenerator.generateLabeled(truth, DURATION_MS, jitterMs, missingPercent);
        List<QueryGenerator.LabeledOccurrence> received = new ArrayList<>();
        int eligible = 0;
        int omitted = 0;
        for (QueryGenerator.LabeledOccurrence occurrence : trace) {
            boolean measured = occurrence.query.time >= WARMUP_MS;
            if (measured) {
                eligible++;
                if (occurrence.missing) {
                    omitted++;
                }
            }
            if (!occurrence.missing) {
                received.add(occurrence);
            }
            arrivals.row(id, occurrence.patternId, occurrence.nominal, occurrence.query.time,
                    occurrence.query.window, occurrence.missing, measured);
        }

        Map<Long, Pattern> active = new LinkedHashMap<>();
        PatternDetector detector = new PatternDetector(new PatternDetector.Listener() {
            @Override
            public void put(Pattern pattern, long time) {
                active.put(pattern.id(), pattern);
            }

            @Override
            public void remove(Pattern pattern, long time) {
                active.remove(pattern.id());
            }
        });

        int queryIndex = 0;
        int checkpointCount = 0;
        Counts total = new Counts();
        for (long time = WARMUP_MS; time < DURATION_MS; time += CHECKPOINT_INTERVAL_MS) {
            while (queryIndex < received.size() && received.get(queryIndex).query.time <= time) {
                QueryGenerator.LabeledOccurrence occurrence = received.get(queryIndex++);
                advance(detector, occurrence.query.time);
                detector.observe(occurrence.query);
            }
            advance(detector, time);
            // The phase gates cannot overlap within a group because true phases are at least 350 ms apart.
            Set<Integer> matched = new HashSet<>();
            for (Pattern candidate : active.values()) {
                for (int i = 0; i < truth.size(); i++) {
                    if (matches(candidate, truth.get(i), time)) {
                        matched.add(i);
                        break;
                    }
                }
            }
            Counts point = new Counts(matched.size(), active.size() - matched.size(), truth.size() - matched.size());
            total.add(point);
            checkpointCount++;
            snapshots.row(id, time, truth.size(), active.size(), point.tp, point.fp, point.fn,
                    point.precision(), point.recall());
        }

        // Replay the rest of the trace so lifecycle counters cover the full run.
        while (queryIndex < received.size()) {
            QueryGenerator.LabeledOccurrence occurrence = received.get(queryIndex++);
            advance(detector, occurrence.query.time);
            detector.observe(occurrence.query);
        }
        advance(detector, DURATION_MS - 1);
        double observedMissing = 100.0 * omitted / eligible;
        Score score = new Score(total.precision(), total.recall(), observedMissing);
        runs.row(id, panel, seed, 100.0 * jitterMs / PERIOD_MS, jitterMs, missingPercent, observedMissing,
                eligible, eligible - omitted, omitted, checkpointCount, total.tp, total.fp, total.fn,
                score.precision, score.recall, detector.detectedCount(), detector.updatedCount(), detector.retiredCount());
        return score;
    }

    private static void advance(PatternDetector detector, long time) {
        long deadline;
        while ((deadline = detector.nextDeadline()) <= time) {
            detector.advance(deadline);
        }
    }

    private static boolean matches(Pattern candidate, PatternManifest truth, long checkpoint) {
        if (candidate.function() != truth.function || candidate.window() != truth.window
                || Math.abs(candidate.period() - truth.period) > PERIOD_ERROR_MS) {
            return false;
        }
        double predicted = candidate.phase()
                + Math.round((checkpoint - candidate.phase()) / candidate.period()) * candidate.period();
        double truthOccurrence = truth.phase + Math.round((predicted - truth.phase) / truth.period) * (double) truth.period;
        return Math.abs(predicted - truthOccurrence) <= PHASE_ERROR_MS;
    }

    private static void summarize(ExperimentCsv.Table output, int percent, int jitterMs, double missing,
                                  List<Score> scores) throws IOException {
        double[] precisions = scores.stream().filter(score -> score.precision != null)
                .mapToDouble(score -> score.precision).toArray();
        double[] recalls = scores.stream().mapToDouble(score -> score.recall).toArray();
        Double precision = mean(precisions);
        Double recall = mean(recalls);
        output.row(percent, jitterMs, missing, scores.size(), precision, standardDeviation(precisions, precision),
                precisions.length, recall, standardDeviation(recalls, recall));
    }

    private static Double mean(double[] values) {
        if (values.length == 0) {
            return null;
        }
        double sum = 0;
        for (double value : values) {
            sum += value;
        }
        return sum / values.length;
    }

    private static Double standardDeviation(double[] values, Double mean) {
        if (values.length < 2) {
            return null;
        }
        double squares = 0;
        for (double value : values) {
            double difference = value - mean;
            squares += difference * difference;
        }
        return Math.sqrt(squares / (values.length - 1));
    }

    private static final class Score {
        final Double precision;
        final double recall;
        final double missingPercent;

        Score(Double precision, double recall, double missingPercent) {
            this.precision = precision;
            this.recall = recall;
            this.missingPercent = missingPercent;
        }
    }

    private static final class Counts {
        int tp;
        int fp;
        int fn;

        Counts() {
        }

        Counts(int tp, int fp, int fn) {
            this.tp = tp;
            this.fp = fp;
            this.fn = fn;
        }

        void add(Counts point) {
            tp += point.tp;
            fp += point.fp;
            fn += point.fn;
        }

        Double precision() {
            return tp + fp == 0 ? null : (double) tp / (tp + fp);
        }

        double recall() {
            return (double) tp / (tp + fn);
        }
    }
}
