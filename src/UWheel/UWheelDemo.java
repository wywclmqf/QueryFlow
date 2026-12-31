package UWheel;

import Conf.Configuration;
import Dehoc.Generator.QueryGenerator;
import Dehoc.Generator.Replay;
import Dehoc.Model.Query;

import java.sql.SQLException;
import java.util.List;

public final class UWheelDemo {
    public static void main(String[] args) throws SQLException {
        System.out.println("uWheel baseline: the official Rust wheel maintains COUNT and integer SUM.");
        System.out.println("It reuses complete seconds and uses PostgreSQL for uncovered time ranges.");
        if (args.length == 1 && args[0].equals("--help")) {
            System.out.println("Usage: " + UWheelDemo.class.getName() + " [verify]");
            System.out.println("Set -Ddehoc.uwheelBinary to override the native worker executable.");
            return;
        }
        if (args.length > 1 || (args.length == 1 && !args[0].equals("verify"))) {
            throw new IllegalArgumentException("Use verify or --help.");
        }
        Configuration config = new Configuration();
        List<Query> queries = new QueryGenerator(config).generate();
        Replay.run(config, queries, Replay.Strategy.UWHEEL, true);
        System.out.println("PASS uWheel answers agree with PostgreSQL");
    }
}
