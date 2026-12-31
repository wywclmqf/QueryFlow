package UWheel.Util;

import Database.Util.EventStore;
import Dehoc.Model.Aggregate;
import Dehoc.Model.Event;
import Dehoc.Model.Query;
import Dehoc.Model.QueryResult;
import Dehoc.Model.TimeRange;
import Dehoc.Util.WindowExecutor;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/** Uses µWheel for complete seconds and PostgreSQL for the uncovered portion of a query. */
public final class UWheelExecutor implements WindowExecutor, AutoCloseable {
    private static final long TICK_MS = 1_000;
    private final UWheelProcess wheel;
    private long insertedEvents;
    private long readerSlots;
    private long peakWheelBytes;

    public UWheelExecutor(String executable) {
        wheel = new UWheelProcess(executable);
    }

    @Override
    public void ingest(Event event) {
        wheel.insert(event);
        insertedEvents++;
    }

    @Override
    public QueryResult execute(Query query, EventStore store) throws SQLException {
        TimeRange window = query.range();
        long completeStart = ceilingToSecond(Math.max(window.start, 0));
        long completeEnd = floorToSecond(window.end);
        UWheelProcess.Result result = readRange(Math.min(completeStart, completeEnd), completeEnd);
        List<TimeRange> missing = new ArrayList<>(2);
        Long value = query.aggregate.empty();
        long reused = 0;

        if (result.covered) {
            if (query.aggregate == Aggregate.COUNT) {
                value = result.count;
            } else if (result.count > 0) {
                value = result.sum;
            }
            reused = completeEnd - completeStart;
            if (window.start < completeStart) {
                missing.add(new TimeRange(window.start, completeStart));
            }
            if (completeEnd < window.end) {
                missing.add(new TimeRange(completeEnd, window.end));
            }
        } else {
            missing.add(window);
        }

        if (!missing.isEmpty()) {
            value = query.aggregate.merge(value, store.aggregate(query.aggregate, missing));
        }
        return new QueryResult(value, reused, 0, missing);
    }

    /** Waits for the worker to consume buffered input and advance through the last complete second. */
    public void finish(long time) {
        long end = floorToSecond(time);
        readRange(end, end);
    }

    private UWheelProcess.Result readRange(long start, long end) {
        UWheelProcess.Result result = wheel.range(start, end);
        readerSlots = result.slots;
        peakWheelBytes = Math.max(peakWheelBytes, result.bytes);
        return result;
    }

    private static long ceilingToSecond(long time) {
        return ((time + TICK_MS - 1) / TICK_MS) * TICK_MS;
    }

    private static long floorToSecond(long time) {
        return time / TICK_MS * TICK_MS;
    }

    @Override
    public StateSize stateSize() {
        StateSize size = new StateSize();
        size.add(readerSlots, readerSlots, 0);
        return size;
    }

    @Override
    public long aggregateUpdates() {
        return insertedEvents;
    }

    public long peakWheelBytes() {
        return peakWheelBytes;
    }

    @Override
    public void close() {
        wheel.close();
    }
}
