package Dehoc.Model;

public final class Query {
    public final Aggregate aggregate;
    public final long time;
    public final long window;

    public Query(Aggregate aggregate, long time, long window) {
        this.aggregate = aggregate;
        this.time = time;
        this.window = window;
    }

    public TimeRange range() {
        return new TimeRange(time - window, time);
    }

    @Override
    public String toString() {
        return aggregate + " " + range();
    }
}
