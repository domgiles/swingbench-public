package com.dom.benchmarking.swingbench.benchmarks.stresstest;


import com.dom.util.RandomUtilities;

import java.sql.SQLException;


/**
 * The ids of the stress test's rows. They come from the database in blocks, so several load generators can insert into
 * the same table without using the same id, and an insert only costs an extra round trip once a block.
 */
final class StressTestIds {

    static final int BLOCK_SIZE = 100;

    /** Gets the first id of a new block from the database. */
    interface BlockSource {
        long nextBlock() throws SQLException;
    }

    private long lowest = 1;
    private long next = 1;
    private long blockEnd = 1; // exclusive, so there's nothing left to give out to start with

    /** The rows already in the table: what there is to select, update and delete before the first insert. */
    synchronized void setExisting(long min, long max) {
        lowest = min;
        next = max + 1;
        blockEnd = next;
    }

    synchronized long next(BlockSource source) throws SQLException {
        if (next >= blockEnd) {
            long start = source.nextBlock();
            if (next <= lowest) {
                lowest = start; // the table was empty
            }
            next = start;
            blockEnd = start + BLOCK_SIZE;
        }
        return next++;
    }

    /** An id that has probably been inserted, by this load generator or another. It may have been deleted since. */
    synchronized long random() {
        return RandomUtilities.randomLong(lowest, Math.max(lowest + 1, next));
    }
}
