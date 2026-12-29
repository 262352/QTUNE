package com.oltpbenchmark.benchmarks.ycsb;

import com.oltpbenchmark.api.*;
import com.oltpbenchmark.benchmarks.ycsb.procedures.ReadRecord;
import com.oltpbenchmark.benchmarks.ycsb.procedures.UpdateRecord;
import com.oltpbenchmark.types.TransactionStatus;
import java.sql.*;
import java.util.*;

// Classpath override for the dedicated Workload A runner only.
public final class YCSBWorker extends Worker<YCSBBenchmark> {
    private static final String[] UPDATE = new String[10];
    private static final long[][] hits = new long[64][10];
    private final int client;
    private final Random keys, values;
    private final char[] data = new char[1000];
    static {
        for (int j=0;j<10;j++) UPDATE[j]="UPDATE usertable SET field"+(j+1)+"=? WHERE ycsb_key=?";
        Runtime.getRuntime().addShutdownHook(new Thread(()->{
            long[] counts=new long[10];
            for(long[] worker:hits) for(int j=0;j<10;j++) counts[j]+=worker[j];
            System.out.println("KEY_DECILES "+Arrays.toString(counts));
        }));
    }
    public YCSBWorker(YCSBBenchmark owner,int id,int size) {
        super(owner,id);
        if(size!=500000 || id>=64) throw new IllegalStateException("unexpected workload");
        client=id;
        keys=new Random(100003L*id+137);
        values=new Random(300007L*id+7919);
    }
    @Override protected TransactionStatus executeWork(Connection conn,TransactionType tx) throws SQLException {
        int key=keys.nextInt(500000);
        hits[client][key/50000]++;
        if(tx.getProcedureClass().equals(ReadRecord.class)){
            try(PreparedStatement ps=conn.prepareStatement("SELECT field1,field2,field3,field4,field5,field6,field7,field8,field9,field10 FROM usertable WHERE ycsb_key=?")){
                ps.setInt(1,key);
                try(ResultSet rs=ps.executeQuery()){
                    if(!rs.next())throw new SQLException("missing record");
                    for(int i=1;i<=10;i++)if(rs.getBytes(i).length!=1000)throw new SQLException("wrong width");
                }
            }
        }else if(tx.getProcedureClass().equals(UpdateRecord.class)){
            int column=values.nextInt(10);
            for(int i=0;i<data.length;i++)data[i]=(char)('a'+values.nextInt(26));
            try(PreparedStatement ps=conn.prepareStatement(UPDATE[column])){
                ps.setString(1,new String(data));ps.setInt(2,key);
                if(ps.executeUpdate()!=1)throw new SQLException("unexpected update count");
            }
        }else throw new SQLException("expected read or update");
        return TransactionStatus.SUCCESS;
    }
}
