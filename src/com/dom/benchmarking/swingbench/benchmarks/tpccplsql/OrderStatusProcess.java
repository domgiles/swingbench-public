package com.dom.benchmarking.swingbench.benchmarks.tpccplsql;

import com.dom.benchmarking.swingbench.kernel.SwingBenchException;

import java.util.Map;

/** TPC-C Order Status, as one call to {@code tpcc.orderstatus}. Draws its inputs in the client-side order. */
public class OrderStatusProcess extends TPCCProcess {

    @Override
    public void execute(Map<String, Object> params) throws SwingBenchException {
        int wId = randomWarehouse();
        int dId = randomDistrict();
        boolean byName = percent(60);
        String cLast = randomCustomerLastName();
        int cId = byName ? 0 : randomCustomer();
        run(params, "{? = call tpcc.orderstatus(?,?,?,?,?)}", cs -> {
            cs.setInt(2, wId);
            cs.setInt(3, dId);
            cs.setInt(4, byName ? 1 : 0);
            cs.setInt(5, cId);
            cs.setString(6, cLast);
        });
    }
}
