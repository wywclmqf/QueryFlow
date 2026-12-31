package Dehoc.Generator;

import Dehoc.Model.Event;
import Dehoc.Model.Aggregate;
import Dehoc.Model.TimeRange;
import Database.Util.EventStore;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.zip.GZIPInputStream;

/** Loads a reproducible prefix of priced DEBS ticks before starting the replay clock. */
final class DebsEvents {
    final Path path;
    final String column;
    final int scale;
    final long skipRows;
    final long rowsRead;
    final int rate;
    final boolean cycled;
    private final int[] prices;

    private DebsEvents(Path path, String column, int scale, long skipRows, long rowsRead, int rate,
                       boolean cycled, int[] prices) {
        this.path = path;
        this.column = column;
        this.scale = scale;
        this.skipRows = skipRows;
        this.rowsRead = rowsRead;
        this.rate = rate;
        this.cycled = cycled;
        this.prices = prices;
    }

    static DebsEvents load(Path path, String column, int scale, long skipRows, int rate, int duration,
                          boolean allowCycle) throws IOException {
        // In saturation mode there is no precomputed arrival count. Load the source
        // once and let the replay consume its prices cyclically.
        boolean saturated = rate == 0;
        long size = saturated ? 65_536 : ((long) rate * duration + 999) / 1_000;
        if (size > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("The requested DEBS trace exceeds the in-memory input limit");
        }
        int[] prices = new int[(int) size];
        long row = 0;
        int count = 0;
        try (InputStream file = Files.newInputStream(path);
             InputStream csv = path.toString().endsWith(".gz") ? new GZIPInputStream(file) : file;
             BufferedReader reader = new BufferedReader(new InputStreamReader(csv, StandardCharsets.UTF_8), 64 * 1024)) {
            String header = nextRow(reader);
            if (header == null) {
                throw new IOException("Missing DEBS CSV header in " + path);
            }
            String[] columns = header.split(",", -1);
            int index = 0;
            while (index < columns.length && !columns[index].replace("\"", "").trim().equalsIgnoreCase(column)) {
                index++;
            }
            if (index == columns.length) {
                throw new IOException("Missing DEBS column " + column + " in " + path);
            }
            String line;
            while ((saturated || count < prices.length) && (line = nextRow(reader)) != null) {
                if (++row <= skipRows) {
                    continue;
                }
                String price = field(line, index);
                if (price.isEmpty()) {
                    continue;
                }
                if (saturated && count == prices.length) {
                    prices = Arrays.copyOf(prices, Math.multiplyExact(prices.length, 2));
                }
                try {
                    prices[count++] = new BigDecimal(price).movePointRight(scale)
                            .setScale(0, RoundingMode.HALF_UP).intValueExact();
                } catch (ArithmeticException | NumberFormatException failure) {
                    throw new IOException("Invalid or out-of-range " + column + " at DEBS record " + row
                            + " for priceScale=" + scale, failure);
                }
            }
        }
        if (saturated) {
            if (count == 0) {
                throw new IOException("No usable " + column + " records in DEBS input.");
            }
            return new DebsEvents(path, column, scale, skipRows, row, rate, false, Arrays.copyOf(prices, count));
        }
        boolean cycled = count < prices.length && count > 0 && allowCycle;
        if (cycled) {
            for (int offset = count; offset < prices.length; offset += count) {
                System.arraycopy(prices, 0, prices, offset, Math.min(count, prices.length - offset));
            }
        } else if (count != prices.length) {
            throw new IOException("DEBS input contains " + count + " usable " + column
                    + " records after offset " + skipRows + ", but this trace requires " + prices.length);
        }
        return new DebsEvents(path, column, scale, skipRows, row, rate, cycled, prices);
    }

    private static String nextRow(BufferedReader reader) throws IOException {
        String line;
        while ((line = reader.readLine()) != null) {
            if (!line.isEmpty() && line.charAt(0) == '\ufeff') {
                line = line.substring(1);
            }
            if (!line.isEmpty() && !line.startsWith("#")) {
                return line;
            }
        }
        return null;
    }

    private static String field(String line, int index) {
        int start = 0;
        boolean quoted = false;
        for (int i = 0; i < line.length(); i++) {
            char character = line.charAt(i);
            if (character == '"') {
                quoted = !quoted;
            } else if (character == ',' && !quoted) {
                if (index-- == 0) {
                    return line.substring(start, i).replace("\"", "").trim();
                }
                start = i + 1;
            }
        }
        return index == 0 ? line.substring(start).replace("\"", "").trim() : "";
    }

    int size() {
        return prices.length;
    }

    Event cyclicEvent(long index, long timestamp) {
        return new Event(timestamp, prices[(int) (index % prices.length)]);
    }

    /**
     * Exact range aggregates for an offline counting trial. This store uses the
     * same trace and visible prefix as the PostgreSQL replay, with no SQL time in
     * the operation counts. Replay inserts events at floor(index * 1000 / rate).
     */
    EventStore countingStore() {
        long[] prefix = new long[prices.length + 1];
        for (int i = 0; i < prices.length; i++) {
            prefix[i + 1] = prefix[i] + prices[i];
        }
        return new EventStore() {
            private int committed;

            @Override
            public void append(List<Event> events) {
                committed += events.size();
                events.clear();
            }

            private int offset(long time) {
                return (int) Math.min(committed, (Math.max(0, time) * rate + 999) / 1000);
            }

            @Override
            public Long aggregate(Aggregate function, List<TimeRange> ranges) {
                long sum = 0;
                long count = 0;
                for (TimeRange range : ranges) {
                    int lo = offset(range.start);
                    int hi = offset(range.end);
                    sum += prefix[hi] - prefix[lo];
                    count += hi - lo;
                }
                if (function == Aggregate.COUNT) {
                    return count;
                }
                return count == 0 ? null : sum;
            }

            @Override
            public boolean countsQueryInputs() {
                return true;
            }

            @Override
            public void close() {
                // The prefix belongs to this replay and has no external resources.
            }
        };
    }

    Iterator<Event> iterator() {
        return new Iterator<Event>() {
            private int index;

            @Override
            public boolean hasNext() {
                return index < prices.length;
            }

            @Override
            public Event next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                long timestamp = (long) index * 1_000 / rate;
                return new Event(timestamp, prices[index++]);
            }
        };
    }
}
