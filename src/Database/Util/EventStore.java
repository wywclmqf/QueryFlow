package Database.Util;

import Dehoc.Model.Aggregate;
import Dehoc.Model.Event;
import Dehoc.Model.TimeRange;

import java.sql.SQLException;
import java.util.Collections;
import java.util.List;

/** Range aggregation over the committed event prefix. */
public interface EventStore extends AutoCloseable {
    void append(List<Event> events) throws SQLException;
    Long aggregate(Aggregate function, List<TimeRange> ranges) throws SQLException;

    default Long aggregate(Aggregate function, TimeRange range) throws SQLException {
        return aggregate(function, Collections.singletonList(range));
    }

    default boolean countsQueryInputs() {
        return false;
    }

    default long aggregateRequests() {
        return 0;
    }

    @Override
    void close() throws SQLException;
}
