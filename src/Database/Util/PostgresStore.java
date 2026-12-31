package Database.Util;

import Dehoc.Model.Aggregate;
import Dehoc.Model.Event;
import Dehoc.Model.TimeRange;

import java.sql.Array;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** Stores one replay's events in a PostgreSQL session-local temporary table. */
public final class PostgresStore implements EventStore {
    private final Connection connection;
    private final PreparedStatement insert;
    private final Map<Aggregate, PreparedStatement> single = new EnumMap<>(Aggregate.class);
    private final Map<Aggregate, PreparedStatement> multiple = new EnumMap<>(Aggregate.class);
    private long aggregateRequests;

    public static PostgresStore open(String url, String user, String password) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", user);
        properties.setProperty("password", password);
        properties.setProperty("reWriteBatchedInserts", "true");
        Connection connection = DriverManager.getConnection(url, properties);
        try {
            return new PostgresStore(connection);
        } catch (SQLException failure) {
            try {
                connection.close();
            } catch (SQLException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    private PostgresStore(Connection connection) throws SQLException {
        this.connection = connection;
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TEMP TABLE dehoc_events (ts_ms bigint NOT NULL, value integer NOT NULL)");
            statement.execute("CREATE INDEX ON dehoc_events (ts_ms) INCLUDE (value)");
        }
        connection.setAutoCommit(false);
        insert = connection.prepareStatement("INSERT INTO pg_temp.dehoc_events (ts_ms, value) VALUES (?, ?)");
        prepareAggregate(Aggregate.COUNT, "COUNT(*)");
        prepareAggregate(Aggregate.SUM, "SUM(e.value)");
    }

    private void prepareAggregate(Aggregate function, String expression) throws SQLException {
        String select = "SELECT " + expression + " FROM pg_temp.dehoc_events e";
        single.put(function, connection.prepareStatement(select + " WHERE e.ts_ms >= ? AND e.ts_ms < ?"));
        multiple.put(function, connection.prepareStatement(select
                + " JOIN unnest(?::bigint[], ?::bigint[]) AS r(lo, hi) ON e.ts_ms >= r.lo AND e.ts_ms < r.hi"));
    }

    /** Commits the pending events, then clears the caller's buffer on success. */
    public void append(List<Event> events) throws SQLException {
        if (events.isEmpty()) {
            return;
        }
        for (Event event : events) {
            insert.setLong(1, event.time);
            insert.setInt(2, event.value);
            insert.addBatch();
        }
        insert.executeBatch();
        connection.commit();
        events.clear();
    }

    public Long aggregate(Aggregate function, TimeRange range) throws SQLException {
        PreparedStatement statement = single.get(function);
        statement.setLong(1, range.start);
        statement.setLong(2, range.end);
        return read(statement);
    }

    /** Aggregates disjoint half-open ranges in one SQL statement. */
    public Long aggregate(Aggregate function, List<TimeRange> ranges) throws SQLException {
        if (ranges.size() == 1) {
            return aggregate(function, ranges.get(0));
        }
        Long[] starts = new Long[ranges.size()];
        Long[] ends = new Long[ranges.size()];
        for (int i = 0; i < ranges.size(); i++) {
            starts[i] = ranges.get(i).start;
            ends[i] = ranges.get(i).end;
        }
        PreparedStatement statement = multiple.get(function);
        Array lower = connection.createArrayOf("int8", starts);
        try {
            Array upper = connection.createArrayOf("int8", ends);
            try {
                statement.setArray(1, lower);
                statement.setArray(2, upper);
                return read(statement);
            } finally {
                upper.free();
            }
        } finally {
            lower.free();
        }
    }

    private Long read(PreparedStatement statement) throws SQLException {
        aggregateRequests++;
        try (ResultSet result = statement.executeQuery()) {
            result.next();
            long value = result.getLong(1);
            return result.wasNull() ? null : value;
        }
    }

    @Override
    public long aggregateRequests() {
        return aggregateRequests;
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }
}
