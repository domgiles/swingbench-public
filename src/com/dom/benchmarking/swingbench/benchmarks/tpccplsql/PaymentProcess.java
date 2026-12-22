package com.dom.benchmarking.swingbench.benchmarks.tpccplsql;

import com.dom.benchmarking.swingbench.kernel.SwingBenchException;

import java.util.Map;

/** TPC-C Payment, as one call to {@code tpcc.payment}. Draws its inputs in the client-side order. */
public class PaymentProcess extends TPCCProcess {

    @Override
    public void execute(Map<String, Object> params) throws SwingBenchException {
        int wId = randomWarehouse();
        int dId = randomDistrict();
        boolean local = percent(85); // 85% pay their home warehouse, the rest a remote one
        int cWId = local ? wId : remoteWarehouse(wId);
        int cDId = local ? dId : randomDistrict();
        boolean byName = percent(60);
        String cLast = randomCustomerLastName();
        double amount = randomPaymentAmount();
        int cId = byName ? 0 : randomCustomer();
        run(params, "{? = call tpcc.payment(?,?,?,?,?,?,?,?)}", cs -> {
            cs.setInt(2, wId);
            cs.setInt(3, dId);
            cs.setInt(4, cWId);
            cs.setInt(5, cDId);
            cs.setInt(6, byName ? 1 : 0);
            cs.setInt(7, cId);
            cs.setString(8, cLast);
            cs.setDouble(9, amount);
        });
    }
}
