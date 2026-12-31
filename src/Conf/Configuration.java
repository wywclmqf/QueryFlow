package Conf;

/**
 * Shared settings for the Dehoc demo and its baselines. PostgreSQL settings come from
 * environment variables. Workload and slicing settings use JVM properties such as
 * {@code -Ddehoc.fixedSliceMs=250}. Simulation times and durations are in milliseconds.
 */
public final class Configuration {
    public static final int DEFAULT_MATCHED_SEARCH_INTERVAL = 0;
    /** JDBC URL of the PostgreSQL database used by the replay. */
    public final String url = environment("DEHOC_JDBC_URL", "jdbc:postgresql://127.0.0.1:5432/postgres");
    /** PostgreSQL role used to open the replay connection. */
    public final String user = environment("DEHOC_DB_USER", "postgres");
    /** Connection password supplied through {@code DEHOC_DB_PASSWORD}. */
    public final String password = environment("DEHOC_DB_PASSWORD", "");

    /** Base seed for reproducing the event values and query arrivals. */
    public final long seed = Long.parseLong(System.getProperty("dehoc.seed", "42"));
    /** Exclusive end of the simulated workload, measured from time zero. */
    public final int duration;
    /** Number of events generated per second of simulated time. */
    public final int eventRate = integer("eventRate", 2_000, 1, 1_000_000);
    /** Maximum events per PostgreSQL write. A query can flush a smaller batch. */
    public final int batchSize = integer("batchSize", 1_000, 1, 10_000);

    /** Lookback window for the first recurring query family. */
    public final int window1 = integer("window1Ms", 4_000, 1, 3_600_000);
    /** Lookback window for the second recurring query family. */
    public final int window2 = integer("window2Ms", 6_000, 1, 3_600_000);
    /** Initial interval between arrivals in the first family. Must be at most {@code window1}. */
    public final int period1 = integer("period1Ms", 1_000, 1, window1);
    /** Initial interval between arrivals in the second family. Must be at most {@code window2}. */
    public final int period2 = integer("period2Ms", 1_500, 1, window2);
    /** First nominal arrival time of the first family. */
    public final int start = integer("queryStartMs", 5_000, 0, 3_600_000);
    /** Delay from the first family's start to the second family's first nominal arrival. */
    public final int phaseOffset = integer("phaseOffsetMs", 350, 0, 3_600_000);
    /** Maximum shift in either direction from a nominal recurring arrival. */
    public final int jitter = integer("jitterMs", 20, 0, 100_000);
    /** Slicing tolerance for known patterns, independent of realized jitter when set. */
    public final int knownPatternTolerance = integer("knownPatternToleranceMs", jitter, 0, 100_000);
    /** Probability, as a percentage, of skipping a scheduled recurring query. */
    public final int missPercent;
    /** Total additional queries with random arrival times and existing templates. */
    public final int irregularQueries;
    /**
     * At the first nominal arrival on or after this time, subsequent intervals switch to about
     * 1.5 times their initial value, capped by the corresponding window. Zero disables the change.
     */
    public final int changeAt = integer("changeAtMs", 0, 0, 3_600_000);

    /** Fixed Slicing width in milliseconds. The default is 500 ms. */
    public final int fixedSlice = integer("fixedSliceMs", 500, 1, 3_600_000);
    /** Enables prefix sums for shared slices. Off by default for reproducible comparisons. */
    public final boolean prefixSums = Boolean.getBoolean("dehoc.prefixSums");
    /** Stable matches between discovery searches in a bucket. Zero disables those searches. */
    public final int matchedSearchInterval = integer("matchedSearchInterval",
            DEFAULT_MATCHED_SEARCH_INTERVAL, 0, 1_000_000);
    /** Path to the optional µWheel worker. Defaults to this project's Cargo release build. */
    public final String uwheelBinary = System.getProperty("dehoc.uwheelBinary",
            "src/UWheel/Native/target/release/dehoc-uwheel"
                    + (System.getProperty("os.name").startsWith("Windows") ? ".exe" : ""));
    /** Number of times to replay the same workload in bench mode. */
    public final int runs = integer("runs", 1, 1, 30);

    public Configuration() {
        this(30_000, 5, 6);
    }

    public static Configuration forExperiment() {
        return new Configuration(180_000, 0, 0);
    }

    private Configuration(int duration, int missPercent, int irregularQueries) {
        this.duration = integer("durationMs", duration, 1, 3_600_000);
        this.missPercent = integer("missPercent", missPercent, 0, 100);
        this.irregularQueries = integer("irregularQueries", irregularQueries, 0, 100_000);
    }

    private static int integer(String name, int fallback, int min, int max) {
        int value = Integer.parseInt(System.getProperty("dehoc." + name, Integer.toString(fallback)));
        if (value < min || value > max) {
            throw new IllegalArgumentException("dehoc." + name + " must be between " + min + " and " + max);
        }
        return value;
    }

    private static String environment(String name, String fallback) {
        String value = System.getenv(name);
        return value == null ? fallback : value;
    }
}
