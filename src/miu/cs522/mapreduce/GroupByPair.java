package miu.cs522.mapreduce;

import java.util.ArrayList;
import java.util.List;

/**
 * @author XIII
 */
public class GroupByPair<K extends Comparable<K>, V> {

    private K key;
    private List<V> values;

    public GroupByPair(K key) {
        this.key = key;
        this.values = new ArrayList<>();
    }

    public GroupByPair(K key, List<V> values) {
        this.key = key;
        this.values = values;
    }

    public K getKey() {
        return key;
    }

    public List<V> getValues() {
        return values;
    }

    @Override
    public String toString() {
        return String.format("< %s , %s >", key.toString(), values.toString());
    }
}
