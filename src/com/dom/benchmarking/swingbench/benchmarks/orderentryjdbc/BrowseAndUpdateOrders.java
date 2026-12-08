package com.dom.benchmarking.swingbench.benchmarks.orderentryjdbc;


import com.dom.benchmarking.swingbench.event.JdbcTaskEvent;
import com.dom.benchmarking.swingbench.kernel.SwingBenchException;
import com.dom.benchmarking.swingbench.utilities.RandomGenerator;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;


public class BrowseAndUpdateOrders extends OrderEntryProcess {
    private static final Logger logger = Logger.getLogger(BrowseAndUpdateOrders.class.getName());

    public BrowseAndUpdateOrders() {
    }

    public void init(Map<String, Object> params) {
        Connection connection = (Connection) params.get(JDBC_CONNECTION);
        try {
            this.getMaxandMinCustID(connection, params);
        } catch (SQLException se) {
            logger.log(Level.SEVERE, "Unable to get max and min customer id", se);
        }
    }

    public void execute(Map<String, Object> params) throws SwingBenchException {
        Connection connection = (Connection) params.get(JDBC_CONNECTION);
        long custID = RandomGenerator.randomLong(MIN_CUSTID, MAX_CUSTID);
        initJdbcTask();

        long executeStart = System.nanoTime();
        try {
            getCustomerDetails(connection, custID);
            getAddressDetails(connection, custID);
            addSelectStatements(2);
            thinkSleep();
            logon(connection, custID);
            addInsertStatements(1);
            addCommitStatements(1);
            thinkSleep();

            List<Long> orders = getOrdersByCustomer(connection, custID);
            addSelectStatements(1);

            if (orders.size() > 1) {
                Long selectedOrder = orders.get(RandomGenerator.randomInteger(0, orders.size()));

                List<Long> lineItemIds = new ArrayList<>();
                List<Float> unitPrices = new ArrayList<>();

                try (PreparedStatement liPs = connection.prepareStatement(
                        "select order_id, line_item_id, product_id, unit_price, quantity, " +
                        "dispatch_date, return_date, gift_wrap, condition, supplier_id, estimated_delivery " +
                        "from order_items where order_id = ? and rownum < 15");
                     PreparedStatement upPs = connection.prepareStatement(
                             "update order_items set quantity = quantity + 1 " +
                             "where order_items.order_id = ? and order_items.line_item_id = ?");
                     PreparedStatement upPs2 = connection.prepareStatement(
                             "update orders set order_total = order_total + ? where order_id = ?")) {

                    liPs.setLong(1, selectedOrder);
                    try (ResultSet rs = liPs.executeQuery()) {
                        while (rs.next()) {
                            lineItemIds.add(rs.getLong(2));
                            unitPrices.add(rs.getFloat(4));
                        }
                    }
                    addSelectStatements(1);

                    if (!lineItemIds.isEmpty()) {
                        int selectedLine = RandomGenerator.randomInteger(0, lineItemIds.size());
                        long lit = lineItemIds.get(selectedLine);
                        float up = unitPrices.get(selectedLine);
                        upPs.setLong(1, selectedOrder);
                        upPs.setLong(2, lit);
                        upPs.executeUpdate();
                        upPs2.setFloat(1, up);
                        upPs2.setLong(2, selectedOrder);
                        upPs2.executeUpdate();
                        addUpdateStatements(2);
                        connection.commit();
                        addCommitStatements(1);
                    }
                }
            }
            processTransactionEvent(new JdbcTaskEvent(this, getId(), (System.nanoTime() - executeStart), true, getInfoArray()));

        } catch (SQLException se) {
            processTransactionEvent(new JdbcTaskEvent(this, getId(), (System.nanoTime() - executeStart), false, getInfoArray()));
            throw new SwingBenchException(se);
        }
    }

    public void close(Map<String, Object> param) {
    }
}
