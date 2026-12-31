package Dehoc.Generator;

import Dehoc.Model.Aggregate;
import Dehoc.Util.Pattern;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Ordered, independently seeded recurring streams shared by the experiment methods. */
final class PatternManifest {
    private static final String HEADER = "pattern_id,aggregate,window_ms,period_ms,phase_ms,seed";
    final Aggregate function;
    final int window;
    final int period;
    final int phase;
    final long seed;

    PatternManifest(Aggregate function, int window, int period, int phase, long seed) {
        this.function = function;
        this.window = window;
        this.period = period;
        this.phase = phase;
        this.seed = seed;
    }

    static List<Pattern> knownPatterns(List<PatternManifest> manifest, int start, int jitter) {
        List<Pattern> patterns = new ArrayList<>();
        for (PatternManifest entry : manifest) {
            patterns.add(new Pattern(patterns.size() + 1L, entry.function, entry.window,
                    (long) start + entry.phase, entry.period, jitter, 0));
        }
        return patterns;
    }

    static List<PatternManifest> read(Path file, int count) throws IOException {
        if (count <= 0) {
            throw new IllegalArgumentException("dehoc.patternCount must be positive with a pattern manifest");
        }
        List<PatternManifest> patterns = new ArrayList<>();
        try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            String header = reader.readLine();
            if (header == null || !header.replace("\ufeff", "").replace("\"", "").equals(HEADER)) {
                throw new IOException("Expected pattern manifest header " + HEADER);
            }
            String row;
            while (patterns.size() < count && (row = reader.readLine()) != null) {
                String[] values = row.replace("\"", "").split(",", -1);
                int id = patterns.size() + 1;
                if (values.length != 6 || Integer.parseInt(values[0].trim()) != id) {
                    throw new IOException("Expected ordered pattern manifest row " + id);
                }
                Aggregate function = Aggregate.valueOf(values[1].trim().toUpperCase(Locale.ROOT));
                int window = Integer.parseInt(values[2].trim());
                int period = Integer.parseInt(values[3].trim());
                int phase = Integer.parseInt(values[4].trim());
                long seed = Long.parseLong(values[5].trim());
                if (period <= 0 || window <= 0 || window > 3_600_000 || phase < 0 || phase >= period) {
                    throw new IOException("Invalid timing for pattern " + id);
                }
                patterns.add(new PatternManifest(function, window, period, phase, seed));
            }
        }
        if (patterns.size() != count) {
            throw new IOException("Pattern manifest has " + patterns.size() + " rows, expected at least " + count);
        }
        return patterns;
    }
}
