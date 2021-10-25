package miu.cs522.mapreduce;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * @author XIII
 */
public abstract class Mapper<I, K extends Comparable<K>, V> {

    private int id;

    private List<Pair<K, V>> pairs = new ArrayList<>();

    public Mapper() {
        this.id = 0;
    }

    public Mapper(int id) {
        this.id = id;
    }

    public String getName() {
        return String.format("%s %d", "Mapper", id);
    }

    public List<Pair<K, V>> getPairs() {
        return pairs;
    }

    public void addPair(K key, V value) {
        pairs.add(new Pair<>(key, value));
    }

    public abstract void map(Stream<I> data);
}
