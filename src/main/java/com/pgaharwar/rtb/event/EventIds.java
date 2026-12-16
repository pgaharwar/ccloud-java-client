package com.pgaharwar.rtb.event;

import com.fasterxml.uuid.Generators;
import com.fasterxml.uuid.NoArgGenerator;

public final class EventIds {
    private static final NoArgGenerator V7 = Generators.timeBasedEpochRandomGenerator();

    private EventIds() {}

    public static String next() {
        return V7.generate().toString();
    }
}
