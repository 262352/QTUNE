package com.oltpbenchmark.benchmarks.chbenchmark.queries;

import com.oltpbenchmark.api.SQLStmt;

/** Same CH Q15 result as BenchBase, with statement-local revenue instead of shared DDL. */
public class Q15 extends GenericQuery {
    public final SQLStmt query_stmt = new SQLStmt(
        "WITH revenue0(supplier_no,total_revenue) AS ("
        + "SELECT MOD(s_w_id*s_i_id,10000),SUM(ol_amount) FROM order_line "
        + "JOIN stock ON ol_i_id=s_i_id AND ol_supply_w_id=s_w_id "
        + "WHERE ol_delivery_d >= '2007-01-02 00:00:00.000000' "
        + "GROUP BY MOD(s_w_id*s_i_id,10000)) "
        + "SELECT su_suppkey,su_name,su_address,su_phone,total_revenue "
        + "FROM supplier JOIN revenue0 ON su_suppkey=supplier_no "
        + "WHERE total_revenue=(SELECT MAX(total_revenue) FROM revenue0) ORDER BY su_suppkey");
    protected SQLStmt get_query() { return query_stmt; }
}
