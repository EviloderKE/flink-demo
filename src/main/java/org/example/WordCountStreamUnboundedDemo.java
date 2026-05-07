package org.example;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class WordCountStreamUnboundedDemo {
    public static void main(String[] args) throws Exception {

        // 创建执行环境
        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.getExecutionEnvironment();

        // 并行度
        env.setParallelism(1);

        // 读取 socket 数据（无界流）
        DataStream<String> textStream =
                env.socketTextStream("localhost", 9999);

        // 切词
        DataStream<Tuple2<String, Integer>> wordStream =
                textStream
                        .flatMap(
                                (String line,
                                 Collector<Tuple2<String, Integer>> out) -> {

                                    String[] words = line.split(" ");

                                    for (String word : words) {
                                        out.collect(Tuple2.of(word, 1));
                                    }
                                }
                        )
                        // 显式指定返回类型
                        .returns(
                                Types.TUPLE(
                                        Types.STRING,
                                        Types.INT
                                )
                        );

        // 分组统计
        DataStream<Tuple2<String, Integer>> result =
                wordStream
                        .keyBy(data -> data.f0)
                        .sum(1);

        // 输出
        result.print();

        // 启动
        env.execute("Socket WordCount");
    }
}
