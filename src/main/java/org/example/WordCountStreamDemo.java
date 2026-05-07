package org.example;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class WordCountStreamDemo {
    public static void main(String[] args) throws Exception {

        // 1. 创建执行环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. 读取文件
        DataStream<String> text = env.readTextFile("input/word.txt");

        // 3. 切分单词
        DataStream<Tuple2<String, Integer>> wordStream = text.flatMap((FlatMapFunction<String, Tuple2<String, Integer>>) (line, out) -> {

            String[] words = line.split(" ");
            for (String word : words) {
                out.collect(new Tuple2<>(word, 1));
            }
        });

        // 4. 分组统计
        DataStream<Tuple2<String, Integer>> result = wordStream
                .keyBy(data -> data.f0)
                .sum(1);

        // 5. 输出
        result.print();

        // 6. 执行任务
        env.execute("Word Count Demo");
    }
}
