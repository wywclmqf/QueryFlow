package Dehoc.Generator;

import Conf.Configuration;
import Dehoc.Model.Aggregate;
import Dehoc.Model.Query;
import Dehoc.Util.MaintenanceCounter;
import Dehoc.Util.Pattern;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;

/** Command-line runner for DEBS performance trials and separate PostgreSQL comparisons. */
public final class Experiment {
    private static final List<Replay.Strategy> METHODS = Arrays.asList(Replay.Strategy.POSTGRES,
            Replay.Strategy.FIXED_AGG, Replay.Strategy.INDEPENDENT, Replay.Strategy.UWHEEL, Replay.Strategy.DEHOC);

    public static void main(String[] args) throws IOException, SQLException {
        if (args.length < 3 || args.length > 4 || !("bench".equals(args[0]) || "verify".equals(args[0])
                || "saturated".equals(args[0]) || "query-pressure".equals(args[0]) || "maintenance".equals(args[0])
                || "known-inputs".equals(args[0])
                || ExperimentRun.unpacedMode(args[0]))) {
            throw new IllegalArgumentException(
                    "Usage: Experiment <bench|saturated|query-pressure|verify|service|inputs|maintenance|known-inputs> <DEBS.csv[.gz]> <output-dir> [strategy]");
        }
        boolean verify = args[0].equals("verify");
        boolean saturated = args[0].equals("saturated");
        boolean unpaced = ExperimentRun.unpacedMode(args[0]);
        List<Replay.Strategy> methods = args.length == 4
                ? Collections.singletonList(Replay.Strategy.named(args[3])) : METHODS;
        String selectedMethods = System.getProperty("dehoc.strategies");
        if (args.length == 3 && selectedMethods != null) {
            methods = new ArrayList<>();
            for (String name : selectedMethods.split(",", -1)) {
                methods.add(Replay.Strategy.named(name.trim()));
            }
        }
        Configuration config = Configuration.forExperiment();
        // Default to the time in which the paced source produces a full write batch.
        boolean queryPressure = args[0].equals("query-pressure");
        int waitLimitMs = queryPressure ? Integer.getInteger("dehoc.queryWaitLimitMs",
                (int) Math.ceil(config.batchSize * 1_000.0 / config.eventRate)) : 0;
        if (queryPressure && waitLimitMs <= 0) {
            throw new IllegalArgumentException("dehoc.queryWaitLimitMs must be positive");
        }
        String manifestProperty = System.getProperty("dehoc.patternManifest");
        Path manifest = manifestProperty == null ? null : Paths.get(manifestProperty).toAbsolutePath().normalize();
        List<PatternManifest> patterns = manifest == null ? Collections.emptyList()
                : PatternManifest.read(manifest, Integer.getInteger("dehoc.patternCount", 0));
        int[] windows = manifest == null
                ? Arrays.stream(System.getProperty("dehoc.windowsMs", "10000,30000,60000").split(",", -1))
                        .map(String::trim).mapToInt(Integer::parseInt).toArray()
                : patterns.stream().mapToInt(pattern -> pattern.window).distinct().sorted().toArray();
        int maxWindow = Arrays.stream(windows).max().getAsInt();
        Aggregate[] functions = manifest == null
                ? Arrays.stream(System.getProperty("dehoc.aggregates", "COUNT,SUM").split(",", -1))
                        .map(value -> Aggregate.valueOf(value.trim().toUpperCase(Locale.ROOT))).distinct()
                        .toArray(Aggregate[]::new)
                : patterns.stream().map(pattern -> pattern.function).distinct().toArray(Aggregate[]::new);
        int period = manifest == null ? Integer.getInteger("dehoc.patternPeriodMs", 2_000) : patterns.get(0).period;
        int patternsPerBucket = Integer.getInteger("dehoc.patternsPerBucket", 2);
        int warmup = Integer.getInteger("dehoc.warmupMs", 60_000);
        int prefill = Integer.getInteger("dehoc.prefillMs", 0);
        if (prefill < 0 || prefill % 1_000 != 0 || prefill > warmup || (prefill > 0 && !saturated)) {
            throw new IllegalArgumentException("Prefill must be a whole-second part of the saturated replay warm-up");
        }
        int maxDrain = Integer.getInteger("dehoc.maxDrainMs", 10_000);
        int scale = Integer.getInteger("dehoc.debs.priceScale", 2);
        long skip = Long.getLong("dehoc.debs.skipRows", 0L);
        String column = System.getProperty("dehoc.debs.priceColumn", "Last");
        if (manifest == null && (patternsPerBucket < 1 || patternsPerBucket > 1_000
                || Arrays.stream(windows).min().getAsInt() < period || maxWindow > 3_600_000 || period <= 0
                || Arrays.stream(windows).distinct().count() != windows.length)) {
            throw new IllegalArgumentException("Use distinct positive windows >= period, and 1–1000 patterns per bucket");
        }
        int patternCount = manifest == null
                ? Math.multiplyExact(Math.multiplyExact(functions.length, windows.length), patternsPerBucket)
                : patterns.size();
        if (manifest == null && period < patternsPerBucket) {
            throw new IllegalArgumentException("The period must allow a distinct millisecond phase per pattern in each bucket");
        }
        if (!verify && (warmup < 0 || warmup >= config.duration || warmup % 1_000 != 0
                || config.duration % 1_000 != 0 || maxDrain < 0 || maxDrain > 3_600_000)) {
            throw new IllegalArgumentException("Use whole-second warm-up and duration, and a drain limit of 0–3600000 ms");
        }
        if (skip < 0 || scale < 0 || scale > 9 || column.trim().isEmpty()) {
            throw new IllegalArgumentException("Use a nonnegative DEBS row offset, scale 0–9, and a named price column");
        }
        QueryGenerator generator = new QueryGenerator(config);
        List<Query> queries = manifest == null ? generator.generate(windows, period, patternsPerBucket, functions)
                : generator.generate(patterns, windows, functions);
        double nominalRate = manifest == null ? patternCount * 1_000.0 / period
                : patterns.stream().mapToDouble(pattern -> 1_000.0 / pattern.period).sum();
        Integer sharedPeriod = patterns.stream().allMatch(pattern -> pattern.period == period) ? period : null;
        if (queries.stream().noneMatch(query -> verify || query.time >= warmup)) {
            throw new IllegalArgumentException("No queries are scheduled in the measurement interval");
        }
        Path input = Paths.get(args[1]).toAbsolutePath().normalize();
        Path directory = Paths.get(args[2]).toAbsolutePath().normalize();
        Files.createDirectories(directory);
        boolean knownInputs = args[0].equals("known-inputs");
        boolean knownDirect = Boolean.getBoolean("dehoc.knownPatterns");
        if ((knownInputs || knownDirect) && (patterns.isEmpty() || config.changeAt != 0)) {
            throw new IllegalArgumentException("Known-pattern replay requires a manifest with fixed patterns");
        }
        List<Pattern> known = knownInputs || knownDirect ? PatternManifest.knownPatterns(patterns, config.start, config.knownPatternTolerance)
                : Collections.emptyList();
        if (knownInputs) {
            KnownPatternInputs.run(config, queries, methods, known, input, directory, manifest, warmup, maxWindow, period,
                    column, scale, skip);
            return;
        }
        if (args[0].equals("maintenance")) {
            MaintenanceCounter.Result result = MaintenanceCounter.count(queries, warmup, config.duration,
                    config.eventRate, config.matchedSearchInterval);
            try (ExperimentCsv.Table table = new ExperimentCsv.Table(directory, "maintenance.csv",
                    "warmup_ms,duration_ms,event_rate,measured_events,completed_queries,detected_patterns,"
                            + "independent_updates,dehoc_updates")) {
                table.row(warmup, config.duration, config.eventRate, (long) (config.duration - warmup) * config.eventRate / 1_000,
                        result.measuredQueries, result.detectedPatterns, result.independentUpdates, result.sharedUpdates);
            }
            return;
        }
        DebsEvents events = DebsEvents.load(input, column, scale, skip, saturated ? 0 : config.eventRate, config.duration,
                Boolean.getBoolean("dehoc.debs.cycle"));
        String batchId = UUID.randomUUID().toString();
        System.out.printf(Locale.ROOT, "DEBS: %d priced rows from %d input rows, %d queries, %d configured patterns%n",
                events.size(), events.rowsRead - skip, queries.size(), patternCount);

        try (ExperimentCsv.Table metadata = new ExperimentCsv.Table(directory, "config.csv",
                "run_id,mode,repeat,strategy,seed,debs_file,debs_file_bytes,price_column,price_scale,skip_rows,last_input_row,cycled_input,"
                        + "planned_events,planned_queries,event_rate,nominal_query_rate,aggregates,windows_ms,period_ms,"
                        + "patterns_per_bucket,configured_patterns,jitter_ms,miss_percent,irregular_queries,change_at_ms,"
                        + "query_start_ms,duration_ms,warmup_ms,max_drain_ms,batch_size,fixed_slice_ms,matched_search_interval,java_version,os,pattern_manifest,"
                        + "known_pattern_tolerance_ms,prefix_sums");
             ExperimentCsv.Table runs = new ExperimentCsv.Table(directory, "runs.csv", verify
                     ? "run_id,status,planned_events,planned_queries,completed_events,completed_queries,mismatches"
                     : unpaced
                     ? "run_id,status,elapsed_s,measured_events,offered_queries,completed_queries,p50_execution_ms,p95_execution_ms,"
                     + "slice_inputs,local_raw_inputs,database_raw_inputs,total_aggregation_inputs,detected_patterns"
                     + (args[0].equals("inputs") ? ",maintenance_aggregate_updates,total_aggregation_work,"
                     + "prefix_aggregate_updates,prefix_query_operations" : ",query_database_requests")
                     : "run_id,status,elapsed_s,drain_s,offered_events_s,offered_queries_s,completed_events_s,completed_queries_s,"
                     + "event_backlog_start,event_backlog_end,query_backlog_start,query_backlog_end,"
                     + "measured_queries,completed_measured_queries,p95_ms,queries_using_db,detected_patterns,stable_matched_queries,matched_searches,"
                     + "rejected_measured_queries");
             ExperimentCsv.Table details = args[0].equals("inputs") ? null : new ExperimentCsv.Table(directory,
                     verify ? "correctness.csv" : unpaced ? "query_execution.csv" : "query_latency.csv",
                     verify ? "run_id,query_id,aggregate,arrival_ms,window_ms,postgres_value,actual_value,result"
                     : unpaced ? "run_id,query_id,aggregate,arrival_ms,window_ms,execution_ns,query_database_requests"
                     : "run_id,query_id,aggregate,window_ms,measured,arrival_ns,dispatch_ns,returned_ns,latency_ns,db_gaps,status");
             ExperimentCsv.Table backlog = verify || unpaced ? null : new ExperimentCsv.Table(directory, "backlog.csv",
                     "run_id,second,offered_events,completed_events,event_backlog,offered_queries,completed_queries,query_backlog,rejected_queries");
             ExperimentCsv.Table timings = new ExperimentCsv.Table(directory, "timings.csv",
                     "run_id,mode,scope,stage,calls,elapsed_ns")) {
            ExperimentCsv csv = new ExperimentCsv(runs, backlog, details, timings);
            long fileBytes = Files.size(input);
            Random order = new Random(config.seed);
            int mismatches = 0;
            for (int repeat = 1; repeat <= (verify ? 1 : config.runs); repeat++) {
                List<Replay.Strategy> trialOrder = new ArrayList<>(methods);
                Collections.shuffle(trialOrder, order);
                for (Replay.Strategy method : trialOrder) {
                    String name = method.name().toLowerCase(Locale.ROOT).replace('_', '-');
                    String id = batchId + "-" + repeat + "-" + name;
                    System.out.println("Starting " + id);
                    metadata.row(id, args[0], repeat, name, config.seed, input, fileBytes, column, scale, skip,
                            events.rowsRead, saturated ? null : events.cycled, saturated ? null : events.size(),
                            queries.size(), saturated ? null : config.eventRate, nominalRate,
                            Arrays.toString(functions), Arrays.toString(windows), sharedPeriod,
                            manifest == null ? patternsPerBucket : null, patternCount, config.jitter,
                            config.missPercent, config.irregularQueries, config.changeAt, config.start, config.duration,
                            warmup, maxDrain, config.batchSize, config.fixedSlice,
                            method == Replay.Strategy.DEHOC || method == Replay.Strategy.INDEPENDENT
                                    ? config.matchedSearchInterval : null, System.getProperty("java.version"),
                            System.getProperty("os.name"), manifest, knownDirect ? config.knownPatternTolerance : null,
                            method == Replay.Strategy.DEHOC && Replay.usesPrefixSums(config, known));
                    ExperimentRun trial = new ExperimentRun(config, events, queries, verify ? 0 : warmup,
                            verify ? 0 : maxDrain, maxWindow, args[0], waitLimitMs, prefill);
                    try {
                        Replay.run(config, queries, method, verify, events, trial, known);
                    } catch (SQLException | RuntimeException failure) {
                        try {
                            trial.write(id, csv, "error");
                        } catch (IOException writeFailure) {
                            failure.addSuppressed(writeFailure);
                        }
                        throw failure;
                    }
                    mismatches += trial.write(id, csv, "ok");
                    metadata.flush();
                    runs.flush();
                    if (details != null) {
                        details.flush();
                    }
                    timings.flush();
                    if (backlog != null) {
                        backlog.flush();
                    }
                }
            }
            if (verify && mismatches > 0) {
                throw new IllegalStateException("PostgreSQL verification found " + mismatches + " nonmatching queries");
            }
        }
        System.out.println("CSV files: " + directory);
    }
}
