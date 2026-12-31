package Dehoc.Util;

import Dehoc.Model.Aggregate;

public final class Pattern {
    static final double MATCH_LIMIT = 0.1;
    final long id;
    final Aggregate function;
    final long window;
    final long phase;
    final double period;
    final double deviation;
    final double variation;

    public Pattern(long id, Aggregate function, long window, long phase, double period, double deviation, double variation) {
        this.id = id;
        this.function = function;
        this.window = window;
        this.phase = phase;
        this.period = period;
        this.deviation = deviation;
        this.variation = variation;
    }

    public long id() {
        return id;
    }

    public Aggregate function() {
        return function;
    }

    public long window() {
        return window;
    }

    public long phase() {
        return phase;
    }

    public double period() {
        return period;
    }

    double predicted(long occurrence) {
        return phase + occurrence * period;
    }

    double matchTolerance() {
        return Math.min(deviation + variation, MATCH_LIMIT * period);
    }

    double sliceTolerance() {
        return Math.min(deviation + variation, period / 2);
    }

    long nearest(long time) {
        return Math.round((time - phase) / period);
    }

    boolean matches(long time) {
        return Math.abs(time - predicted(nearest(time))) <= matchTolerance();
    }
}
