package Dehoc.Model;

import java.util.List;

public final class QueryResult {
    public final Long value;
    public final long aggregatedMillis;
    public final long rawMillis;
    public final List<TimeRange> missing;
    public final long sliceInputs;
    public final long rawInputs;
    public final long prefixOperations;

    public QueryResult(Long value, long aggregatedMillis, long rawMillis, List<TimeRange> missing) {
        this(value, aggregatedMillis, rawMillis, missing, 0, 0);
    }

    public QueryResult(Long value, long aggregatedMillis, long rawMillis, List<TimeRange> missing,
                       long sliceInputs, long rawInputs) {
        this(value, aggregatedMillis, rawMillis, missing, sliceInputs, rawInputs, 0);
    }

    public QueryResult(Long value, long aggregatedMillis, long rawMillis, List<TimeRange> missing,
                       long sliceInputs, long rawInputs, long prefixOperations) {
        this.value = value;
        this.aggregatedMillis = aggregatedMillis;
        this.rawMillis = rawMillis;
        this.missing = missing;
        this.sliceInputs = sliceInputs;
        this.rawInputs = rawInputs;
        this.prefixOperations = prefixOperations;
    }
}
