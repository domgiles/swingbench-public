package com.dom.benchmarking.swingbench.benchmarks.stresstest;


import com.dom.benchmarking.swingbench.kernel.DatabaseTransaction;
import com.dom.benchmarking.swingbench.kernel.SwingBenchException;
import com.dom.benchmarking.swingbench.kernel.SwingBenchTask;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import java.util.Map;


/**
 * Random inserts, selects, updates and deletes against one table. The table is created if it isn't there and is never
 * dropped, as another load generator may be using it. To start again with an empty one, drop stressTestTable.
 */
public abstract class StressTest extends DatabaseTransaction {

    private static final int NAME_ALREADY_USED = 955;
    private static final int COLUMNS_ALREADY_INDEXED = 1408;
    private static final int TABLE_DOES_NOT_EXIST = 942;

    private static final Object initLock = new Object();
    private static boolean initCompleted = false;
    private static final StressTestIds ids = new StressTestIds();


    public StressTest() {
    }

    public void init(Map parameters) throws SwingBenchException {
        synchronized (initLock) {
            if (initCompleted) {
                return;
            }
            try {
                createSchema((Connection) parameters.get(SwingBenchTask.JDBC_CONNECTION));
                initCompleted = true;
            } catch (SQLException se) {
                SwingBenchException sbe = new SwingBenchException("Couldn't initialise the benchmark : " + se.getMessage());
                sbe.setSeverity(SwingBenchException.UNRECOVERABLEERROR);
                throw sbe;
            }
        }
    }

    /** Other load generators may be doing the same thing at the same time, so finding something already there is fine. */
    private static void createSchema(Connection connection) throws SQLException {
        try (Statement st = connection.createStatement()) {
            long[] existing = existingIds(st);
            // The sequence goes first, so that it's there for anybody who finds the table.
            create(st, "create sequence stressTestSeq start with " + (existing == null ? 1 : existing[1] + 1) +
                    " increment by " + StressTestIds.BLOCK_SIZE + " cache 20");
            if (existing == null) {
                create(st,
                        "create table stressTestTable(\n" +
                                "id integer not null primary key,\n" +
                                "aint integer,\n" +
                                "afloat float,\n" +
                                "asmallvarchar varchar(10),\n" +
                                "abigvarchar varchar(1000),\n" +
                                "adate date)");
                // Another load generator may be inserting by now, so wait for it rather than fail with ORA-00054
                st.execute("alter session set ddl_lock_timeout = 30");
                try {
                    create(st, "create index stbtidx on stressTestTable(asmallvarchar)");
                } finally {
                    st.execute("alter session set ddl_lock_timeout = 0");
                }
                existing = existingIds(st);
            }
            if (existing != null && existing[1] > 0) {
                ids.setExisting(existing[0], existing[1]);
            }
        }
    }

    private static void create(Statement st, String ddl) throws SQLException {
        try {
            st.execute(ddl);
        } catch (SQLException se) {
            if (se.getErrorCode() != NAME_ALREADY_USED && se.getErrorCode() != COLUMNS_ALREADY_INDEXED) {
                throw se;
            }
        }
    }

    /** The lowest and highest id in the table, both 0 if it's empty, or null if there's no table. */
    private static long[] existingIds(Statement st) throws SQLException {
        try (ResultSet rs = st.executeQuery("select (select min(id) from stressTestTable), (select max(id) from stressTestTable) from dual")) {
            rs.next();
            return new long[]{rs.getLong(1), rs.getLong(2)};
        } catch (SQLException se) {
            if (se.getErrorCode() == TABLE_DOES_NOT_EXIST) {
                return null;
            }
            throw se;
        }
    }

    protected long nextId(Connection connection) throws SQLException {
        return ids.next(() -> {
            try (Statement st = connection.createStatement();
                 ResultSet rs = st.executeQuery("select stressTestSeq.nextval from dual")) {
                rs.next();
                return rs.getLong(1);
            }
        });
    }

    protected long randomId() {
        return ids.random();
    }
}
