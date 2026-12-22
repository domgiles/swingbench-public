package com.dom.benchmarking.swingbench.benchmarks.tpccplsql;

import com.dom.benchmarking.swingbench.kernel.SwingBenchException;

import java.util.Map;

/** TPC-C Stock Level, as one call to {@code tpcc.stocklevel}. */
public class StockLevelProcess extends TPCCProcess {

    @Override
    public void execute(Map<String, Object> params) throws SwingBenchException {
        int wId = randomWarehouse();
        int dId = randomDistrict();
        int threshold = between(10, 20);
        run(params, "{? = call tpcc.stocklevel(?,?,?)}", cs -> {
            cs.setInt(2, wId);
            cs.setInt(3, dId);
            cs.setInt(4, threshold);
        });
    }
}
