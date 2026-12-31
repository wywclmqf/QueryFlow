package Dehoc.Generator;

import Conf.Configuration;
import Dehoc.Model.Event;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Random;

/** Generates a seeded event stream on demand. Several events can share a millisecond. */
final class DataGenerator implements Iterator<Event> {
    private final Random random;
    private final long count;
    private final int rate;
    private long index;

    DataGenerator(Configuration config) {
        random = new Random(config.seed);
        rate = config.eventRate;
        count = ((long) config.duration * rate + 999) / 1_000;
    }

    @Override
    public boolean hasNext() {
        return index < count;
    }

    @Override
    public Event next() {
        if (!hasNext()) {
            throw new NoSuchElementException();
        }
        long time = index++ * 1_000 / rate;
        return new Event(time, random.nextInt(2_001) - 1_000);
    }
}
