package FixedSlicing;

import Conf.Configuration;
import Dehoc.Generator.QueryGenerator;
import Dehoc.Generator.Replay;
import Dehoc.Model.Query;

import java.sql.SQLException;
import java.util.List;

public final class FixedSlicingDemo {
    public static void main(String[] args) throws SQLException {
        System.out.println("Fixed Slicing baseline: tests fixed-width aggregation without a Pattern Detector.");
        System.out.println("Known query templates are maintained from the start. Only slice aggregates are retained.");
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.println("Usage: " + FixedSlicingDemo.class.getName() + " [verify]");
            System.out.println("Set -Ddehoc.fixedSliceMs to change the slice width in milliseconds.");
            return;
        }
        if (args.length > 1 || (args.length == 1 && !args[0].equals("verify"))) {
            throw new IllegalArgumentException("Use verify or --help.");
        }
        Configuration config = new Configuration();
        List<Query> queries = new QueryGenerator(config).generate();
        System.out.printf("Fixed slice width: %d ms%n", config.fixedSlice);
        Replay.run(config, queries, Replay.Strategy.FIXED_AGG, true);
        System.out.println("PASS Fixed Slicing answers agree with PostgreSQL");
    }
}
