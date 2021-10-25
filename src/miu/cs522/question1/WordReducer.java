package miu.cs522.question1;

import miu.cs522.mapreduce.GroupByPair;
import miu.cs522.mapreduce.Pair;
import miu.cs522.mapreduce.Reducer;

import java.util.List;

/**
 * @author XIII
 */
public class WordReducer extends Reducer<String, Integer, Integer> {

    public WordReducer(int id) {
        super(id);
    }

    @Override
    public void reduce(List<GroupByPair<String, Integer>> groupByPairs) {
        groupByPairs.stream().forEach(gp -> {
            final int sum = gp.getValues().stream().mapToInt(Integer::intValue).sum();
            getResultPairs().add(new Pair<>(gp.getKey(), sum));
        });
    }
}
