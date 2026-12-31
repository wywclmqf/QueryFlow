package Dehoc;

import Conf.Configuration;
import Dehoc.Generator.QueryGenerator;
import Dehoc.Generator.Replay;
import Dehoc.Model.Query;

import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;

public class DehocDemo {
    public static void main(String[] args) throws SQLException {
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.println("Usage: " + DehocDemo.class.getName()
                    + " [verify [strategy]|bench [strategy]]");
            System.out.println("Strategies: postgres, dehoc, fixed-agg, fixed-raw, independent, uwheel (opt-in)");
            return;
        }
        boolean verify = args.length == 0 || args[0].equals("verify");
        boolean bench = args.length > 0 && args[0].equals("bench");
        if ((!verify && !bench) || args.length > 2) {
            throw new IllegalArgumentException("Use verify [strategy] or bench [strategy]. See --help.");
        }
        Replay.Strategy[] strategies = args.length == 2
                ? new Replay.Strategy[]{Replay.Strategy.named(args[1])}
                : Arrays.stream(Replay.Strategy.values()).filter(strategy -> strategy != Replay.Strategy.UWHEEL)
                        .toArray(Replay.Strategy[]::new);
        Configuration config = new Configuration();
        List<Query> queries = new QueryGenerator(config).generate();
        System.out.printf("Dehoc %s: seed=%d duration_ms=%d events_per_simulated_second=%d queries=%d%n",
                verify ? "verify" : "bench", config.seed, config.duration, config.eventRate, queries.size());
        if (verify) {
            Replay.verifyFixtures(config);
            for (Replay.Strategy strategy : strategies) {
                Replay.run(config, queries, strategy, true);
            }
            System.out.println("PASS all replay answers agree with PostgreSQL");
        } else {
            for (int run = 1; run <= config.runs; run++) {
                System.out.printf("Run %d/%d%n", run, config.runs);
                for (Replay.Strategy strategy : strategies) {
                    Replay.run(config, queries, strategy, false);
                }
            }
        }
    }
}
