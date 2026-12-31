package Database.Util;

import Dehoc.Model.Query;
import Dehoc.Model.QueryResult;
import Dehoc.Model.TimeRange;

import java.sql.SQLException;
import java.util.Collections;

public final class DatabaseBaseline {
    private final EventStore store;

    public DatabaseBaseline(EventStore store) {
        this.store = store;
    }

    public QueryResult execute(Query query) throws SQLException {
        TimeRange window = query.range();
        Long value = store.aggregate(query.aggregate, window);
        return new QueryResult(value, 0, 0, Collections.singletonList(window));
    }
}
