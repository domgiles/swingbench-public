package com.dom.benchmarking.swingbench.benchmarks.tpccplsql;

import com.dom.benchmarking.swingbench.benchmarks.tpcctransactions.TPCTransaction;
import com.dom.benchmarking.swingbench.event.JdbcTaskEvent;
import com.dom.benchmarking.swingbench.kernel.SwingBenchException;
import com.dom.benchmarking.swingbench.kernel.SwingBenchTask;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Map;

/**
 * Base class for the server-side TPC-C transactions: each one is a single call to a function of the
 * {@code tpcc} PL/SQL package (sql/tpcc/tpcc_package.sql). The inputs come from the same generators
 * as the client-side transactions ({@link TPCTransaction}), so both workloads draw the same values.
 * The function commits, and returns its statement counts, which this class records.
 */
public abstract class TPCCProcess extends TPCTransaction {

    /** Binds a call's inputs; the return value is bind 1, so inputs start at 2. */
    @FunctionalInterface
    protected interface Binder {
        void bind(CallableStatement cs) throws SQLException;
    }

    @Override
    public void init(Map<String, Object> params) throws SwingBenchException {
        fetchWarehouseCount((Connection) params.get(SwingBenchTask.JDBC_CONNECTION));
    }

    @Override
    public void close(Map<String, Object> params) {
    }

    /**
     * Runs {@code call} (such as {@code "{? = call tpcc.payment(?,?)}"}), records its statement counts
     * and the transaction's outcome, then sleeps the think time.
     */
    protected void run(Map<String, Object> params, String call, Binder binder) throws SwingBenchException {
        Connection connection = (Connection) params.get(SwingBenchTask.JDBC_CONNECTION);
        int queryTimeout = (params.get(SwingBenchTask.QUERY_TIMEOUT) instanceof Integer t) ? t : 60;
        initJdbcTask();
        long start = System.nanoTime();
        try (CallableStatement cs = connection.prepareCall(call)) {
            cs.registerOutParameter(1, Types.VARCHAR);
            binder.bind(cs);
            cs.setQueryTimeout(queryTimeout);
            cs.execute();
            parseCounts(cs.getString(1));
        } catch (SQLException e) {
            // The function has rolled back; this keeps the session clean if the call itself failed
            addRollbackStatements(1);
            try {
                connection.rollback();
            } catch (SQLException ignore) {
            }
            processTransactionEvent(new JdbcTaskEvent(this, getId(), (System.nanoTime() - start), false, getInfoArray()));
            throw new SwingBenchException(e);
        }
        processTransactionEvent(new JdbcTaskEvent(this, getId(), (System.nanoTime() - start), true, getInfoArray()));
        thinkSleep();
    }

    /** Records "selects,inserts,updates,deletes,commits,rollbacks,sleep" from the package. */
    void parseCounts(String counts) throws SwingBenchException {
        String[] parts = (counts == null) ? new String[0] : counts.split(",");
        if (parts.length != 7) {
            throw new SwingBenchException("Unexpected statement counts from the tpcc package: " + counts);
        }
        int[] result = new int[7];
        try {
            for (int i = 0; i < 7; i++) {
                result[i] = Integer.parseInt(parts[i].trim());
            }
        } catch (NumberFormatException e) {
            throw new SwingBenchException("Unexpected statement counts from the tpcc package: " + counts);
        }
        setDMLArray(result);
    }
}
