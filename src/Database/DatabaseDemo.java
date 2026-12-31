package Database;

import Conf.Configuration;
import Dehoc.Generator.QueryGenerator;
import Dehoc.Generator.Replay;
import Dehoc.Model.Query;

import java.sql.SQLException;
import java.util.List;

public final class DatabaseDemo {
    public static void main(String[] args) throws SQLException {
        System.out.println("PostgreSQL-only baseline: executes each requested window directly in PostgreSQL.");
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.println("Usage: " + DatabaseDemo.class.getName());
            return;
        }
        if (args.length != 0) {
            throw new IllegalArgumentException("Use --help for usage.");
        }
        Configuration config = new Configuration();
        List<Query> queries = new QueryGenerator(config).generate();
        Replay.run(config, queries, Replay.Strategy.POSTGRES, true);
    }
}
