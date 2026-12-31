package IndependentPattern;

import Conf.Configuration;
import Dehoc.Generator.QueryGenerator;
import Dehoc.Generator.Replay;
import Dehoc.Model.Query;

import java.sql.SQLException;
import java.util.List;

public final class IndependentPatternDemo {
    public static void main(String[] args) throws SQLException {
        System.out.println("Independent Pattern baseline: measures the effect of sharing slices across patterns.");
        System.out.println("Uses the Dehoc Pattern Detector and maintains separate slice state for each pattern.");
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.println("Usage: " + IndependentPatternDemo.class.getName() + " [verify]");
            return;
        }
        if (args.length > 1 || (args.length == 1 && !args[0].equals("verify"))) {
            throw new IllegalArgumentException("Use verify or --help.");
        }
        Configuration config = new Configuration();
        List<Query> queries = new QueryGenerator(config).generate();
        Replay.run(config, queries, Replay.Strategy.INDEPENDENT, true);
        System.out.println("PASS Independent Pattern answers agree with PostgreSQL");
    }
}
