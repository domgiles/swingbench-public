package com.dom.benchmarking.swingbench.benchmarks.tpccplsql;

import com.dom.benchmarking.swingbench.kernel.SwingBenchException;

import java.util.Map;

/** TPC-C Delivery, as one call to {@code tpcc.delivery}. */
public class DeliveryProcess extends TPCCProcess {

    @Override
    public void execute(Map<String, Object> params) throws SwingBenchException {
        int wId = randomWarehouse();
        int carrierId = between(1, 10);
        run(params, "{? = call tpcc.delivery(?,?)}", cs -> {
            cs.setInt(2, wId);
            cs.setInt(3, carrierId);
        });
    }
}
