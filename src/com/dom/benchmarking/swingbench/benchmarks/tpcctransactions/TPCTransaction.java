package com.dom.benchmarking.swingbench.benchmarks.tpcctransactions;

import com.dom.benchmarking.swingbench.kernel.DatabaseTransaction;
import com.dom.benchmarking.swingbench.kernel.SwingBenchException;
import com.dom.benchmarking.swingbench.kernel.SwingBenchTask;
import com.dom.benchmarking.swingbench.utilities.RandomGenerator;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;

import static com.dom.benchmarking.swingbench.kernel.SwingBenchException.UNRECOVERABLEERROR;

/**
 * Base class for TPC-C transactions.
 * Existing methods (metrics, think time, info, etc.) are assumed present.
 * This patch adds common helpers used across multiple transactions to reduce duplication.
 */
public abstract class TPCTransaction  extends DatabaseTransaction {

    private static final String SQL_COUNT_WAREHOUSES =
            "select count(*) from WAREHOUSE";
    private static final String SQL_RANGES =
            "select (select max(I_ID) from ITEM), (select max(C_ID) from CUSTOMER where C_W_ID = 1 and C_D_ID = 1) from dual";
    static volatile int maxWarehouseCount = 1;
    static volatile int maxItemId = 100_000;
    static volatile int maxCustomerId = 3_000;

    // ---------------- Common parameter helpers ----------------

    protected int optInt(Map<?, ?> params, String key, int def) {
        Object v = params.get(key);
        if (v instanceof Number n) return n.intValue();
        if (v instanceof String s) {
            try { return Integer.parseInt(s); } catch (NumberFormatException ignored) {}
        }
        return def;
    }

    protected long optLong(Map<?, ?> params, String key, long def) {
        Object v = params.get(key);
        if (v instanceof Number n) return n.longValue();
        if (v instanceof String s) {
            try { return Long.parseLong(s); } catch (NumberFormatException ignored) {}
        }
        return def;
    }

    protected double optDouble(Map<?, ?> params, String key, double def) {
        Object v = params.get(key);
        if (v instanceof Number n) return n.doubleValue();
        if (v instanceof String s) {
            try { return Double.parseDouble(s); } catch (NumberFormatException ignored) {}
        }
        return def;
    }

    protected String optString(Map<?, ?> params, String key, String def) {
        Object v = params.get(key);
        return (v instanceof String s) ? s : def;
    }

    protected int clampInt(int v, int min, int max) {
        return Math.max(min, Math.min(max, v));
    }

    protected void fetchWarehouseCount(Connection connection) throws SwingBenchException {
        // Read once per session start: the warehouse count, and the item and customer ranges the
        // loader used (100,000 items and 3,000 customers a district unless it was told otherwise).
        synchronized (TPCTransaction.class) {
            try (PreparedStatement ps = connection.prepareStatement(SQL_COUNT_WAREHOUSES);
                 ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    maxWarehouseCount = Math.max(1, rs.getInt(1));
                }
            } catch (SQLException e) {
                throw new SwingBenchException("Failed to get the warehouse count: " + e.getMessage(), UNRECOVERABLEERROR);
            }
            try (PreparedStatement ps = connection.prepareStatement(SQL_RANGES);
                 ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    if (rs.getInt(1) > 0) maxItemId = rs.getInt(1);
                    if (rs.getInt(2) > 0) maxCustomerId = rs.getInt(2);
                }
            } catch (SQLException e) {
                throw new SwingBenchException("Failed to get the item and customer ranges: " + e.getMessage(), UNRECOVERABLEERROR);
            }
        }
    }

    // ---------------- Transaction inputs ----------------
    // Shared by the client-side (JDBC) and server-side (PL/SQL) transactions, so both run the same
    // workload, and drawn from RandomGenerator, so a seeded workload repeats. RandomGenerator's
    // randomInteger(s, e) excludes e: every range here adds 1 to include its upper bound.

    static final int DISTRICTS_PER_WAREHOUSE = 10;

    /** A random integer from {@code min} to {@code max}, both included. */
    protected static int between(int min, int max) {
        return RandomGenerator.randomInteger(min, max + 1);
    }

    /** True {@code percent} times in 100. */
    protected static boolean percent(int percent) {
        return between(1, 100) <= percent;
    }

    protected static int randomWarehouse() {
        return between(1, maxWarehouseCount);
    }

    protected static int randomDistrict() {
        return between(1, DISTRICTS_PER_WAREHOUSE);
    }

    protected static int randomCustomer() {
        return between(1, maxCustomerId);
    }

    protected static int randomItem() {
        return between(1, maxItemId);
    }

    /** Any warehouse but {@code home}, chosen evenly; {@code home} when there is only one warehouse. */
    protected static int remoteWarehouse(int home) {
        if (maxWarehouseCount <= 1) return home;
        int w = between(1, maxWarehouseCount - 1);
        return (w >= home) ? w + 1 : w;
    }

    /** A last name that exists: the loader names customer n with {@link #randomLastName(int)} of n. */
    protected String randomCustomerLastName() {
        return randomLastName(randomCustomer());
    }

    /** A payment of 1.00 to 5,000.00. */
    protected static double randomPaymentAmount() {
        return between(100, 500000) / 100.0;
    }

    /** One New Order's lines: 5 to 15, each line supplied by another warehouse 1 time in 100. */
    protected static int[][] randomOrderLines(int homeWarehouse) {
        int lines = between(5, 15);
        int[] items = new int[lines];
        int[] supplyWarehouses = new int[lines];
        int[] quantities = new int[lines];
        for (int i = 0; i < lines; i++) {
            items[i] = randomItem();
            supplyWarehouses[i] = percent(1) ? remoteWarehouse(homeWarehouse) : homeWarehouse;
            quantities[i] = between(1, 10);
        }
        return new int[][]{items, supplyWarehouses, quantities};
    }

    // ---------------- PreparedStatement helper ----------------

    @FunctionalInterface
    protected interface SqlSetter {
        void accept(PreparedStatement ps) throws SQLException;
    }

    protected ResultSet exec(PreparedStatement ps, SqlSetter setter) throws SQLException {
        setter.accept(ps);
        return ps.executeQuery();
    }

    // ---------------- Connection auto-commit helpers ----------------

    protected boolean disableAutoCommit(Connection c) throws SQLException {
        boolean original = c.getAutoCommit();
        if (original) c.setAutoCommit(false);
        return original;
    }

    protected void restoreAutoCommit(Connection c, boolean original) {
        try {
            c.setAutoCommit(original);
        } catch (Exception ignore) {
            // best-effort
        }
    }

    // ---------------- TPC-C helper(s) ----------------

    /**
     * Classic TPC-C last name generator is deterministic over a number (0..999).
     * Provide a canonical hook here so all transactions share the same implementation.
     * This stub simply delegates to a syllable-based implementation if present in subclasses or can be
     * replaced with a proper one later without touching all transactions.
     */
    protected String randomLastName(int num) {
        String[] syl = {"BAR", "OUT", "ABE", "PRI", "PRES", "ESE", "ANTI", "CALY", "ATN", "EING"};
        int n = num % 1000; // 0..999
        return syl[n / 100] + syl[(n / 10) % 10] + syl[n % 10];
    }
}
