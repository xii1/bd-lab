package miu.cs522.question2;

import miu.cs522.mapreduce.GroupByPair;
import miu.cs522.mapreduce.Pair;
import miu.cs522.mapreduce.Reducer;

import java.util.List;

/**
 * @author XIII
 */
public class WordLengthReducer extends Reducer<Character, WordInfo, Double> {

    public WordLengthReducer(int id) {
        super(id);
    }

    @Override
    public void reduce(List<GroupByPair<Character, WordInfo>> groupByPairs) {
        groupByPairs.stream().forEach(gp -> {
            final int sumLength = gp.getValues().stream().mapToInt(WordInfo::getLength).sum();
            final int sumCount = gp.getValues().stream().mapToInt(WordInfo::getCount).sum();

            getResultPairs().add(new Pair<>(gp.getKey(), (double) sumLength / sumCount));
        });
    }
}
