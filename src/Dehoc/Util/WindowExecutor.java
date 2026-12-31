package Dehoc.Util;

import Database.Util.EventStore;
import Dehoc.Model.Event;
import Dehoc.Model.Query;
import Dehoc.Model.QueryResult;

import java.sql.SQLException;

/** Common ingestion, query, and state accounting operations used by the replay. */
public interface WindowExecutor {
    void ingest(Event event);

    QueryResult execute(Query query, EventStore store) throws SQLException;

    StateSize stateSize();

    long aggregateUpdates();

    default long prefixUpdates() {
        return 0;
    }

    final class StateSize {
        private long slices;
        private long aggregates;
        private long rawEvents;

        public void add(long slices, long aggregates, long rawEvents) {
            this.slices += slices;
            this.aggregates += aggregates;
            this.rawEvents += rawEvents;
        }

        public long slices() {
            return slices;
        }

        public long aggregates() {
            return aggregates;
        }

        public long rawEvents() {
            return rawEvents;
        }
    }
}
