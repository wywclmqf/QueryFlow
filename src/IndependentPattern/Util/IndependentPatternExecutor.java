package IndependentPattern.Util;

import Dehoc.Util.Pattern;
import Dehoc.Util.PatternDetector;
import Dehoc.Util.SliceExecutor;

import java.util.Collections;

/** Maintains a separate slice timeline for every detected pattern. */
public final class IndependentPatternExecutor extends SliceExecutor implements PatternDetector.Listener {
    @Override
    public void put(Pattern pattern, long time) {
        schedulePatterns(pattern.function(), pattern.id(), Collections.singletonList(pattern), time);
    }

    @Override
    public void remove(Pattern pattern, long time) {
        // Stop future maintenance for this timeline. Completed slices remain available until expiry.
        schedulePatterns(pattern.function(), pattern.id(), Collections.emptyList(), time);
    }
}
