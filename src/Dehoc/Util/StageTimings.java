package Dehoc.Util;

/** Exclusive elapsed time for instrumented operations on a single replay thread. */
public final class StageTimings {
    public enum Stage {
        BATCH_COMMIT,
        SLICE_INGEST,
        SLICE_RESCHEDULE,
        SLICE_QUERY_MAINTENANCE,
        LOCAL_RESULT_ASSEMBLY,
        POSTGRES_FALLBACK,
        PATTERN_DETECTION,
        POSTGRES_REFERENCE
    }

    private final long[] nanos = new long[Stage.values().length];
    private final long[] calls = new long[nanos.length];

    public void record(Stage stage, long elapsedNanos) {
        nanos[stage.ordinal()] += elapsedNanos;
        calls[stage.ordinal()]++;
    }

    public long nanos(Stage stage) {
        return nanos[stage.ordinal()];
    }

    public long calls(Stage stage) {
        return calls[stage.ordinal()];
    }
}
