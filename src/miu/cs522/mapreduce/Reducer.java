package miu.cs522.mapreduce;

import java.util.ArrayList;
import java.util.List;

/**
 * @author XIII
 */
public abstract class Reducer<K extends Comparable<K>, V, O> {

    private int id;

    private List<Pair<K, O>> resultPairs = new ArrayList<>();

    public Reducer() {
        this.id = 0;
    }

    public Reducer(int id) {
        this.id = id;
    }

    public String getName() {
        return String.format("%s %d", "Reducer", id);
    }

    public List<Pair<K, O>> getResultPairs() {
        return resultPairs;
    }

    public abstract void reduce(List<GroupByPair<K, V>> groupByPairs);
}
