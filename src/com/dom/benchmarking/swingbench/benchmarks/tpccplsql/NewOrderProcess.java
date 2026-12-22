package com.dom.benchmarking.swingbench.benchmarks.tpccplsql;

import com.dom.benchmarking.swingbench.kernel.SwingBenchException;
import com.dom.benchmarking.swingbench.kernel.SwingBenchTask;
import oracle.jdbc.OracleConnection;

import java.sql.Connection;
import java.util.Map;

/** TPC-C New Order, as one call to {@code tpcc.neworder}. */
public class NewOrderProcess extends TPCCProcess {

    @Override
    public void execute(Map<String, Object> params) throws SwingBenchException {
        int wId = randomWarehouse();
        int dId = randomDistrict();
        int cId = randomCustomer();
        int[][] lines = randomOrderLines(wId); // items, supply warehouses, quantities
        run(params, "{? = call tpcc.neworder(?,?,?,?,?,?)}", cs -> {
            OracleConnection oc = ((Connection) params.get(SwingBenchTask.JDBC_CONNECTION)).unwrap(OracleConnection.class);
            cs.setInt(2, wId);
            cs.setInt(3, dId);
            cs.setInt(4, cId);
            cs.setArray(5, oc.createOracleArray("SYS.ODCINUMBERLIST", lines[0]));
            cs.setArray(6, oc.createOracleArray("SYS.ODCINUMBERLIST", lines[1]));
            cs.setArray(7, oc.createOracleArray("SYS.ODCINUMBERLIST", lines[2]));
        });
    }
}
