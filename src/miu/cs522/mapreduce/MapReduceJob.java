package miu.cs522.mapreduce;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * @author XIII
 */
public class MapReduceJob<I, K extends Comparable<K>, V, O> {

    protected Map<Integer, Mapper<I, K, V>> mappers = new HashMap<>();
    protected Map<Integer, Reducer<K, V, O>> reducers = new HashMap<>();

    protected Map<Integer, List<Pair<K, V>>> reducerTaskMap = new HashMap<>();

    public MapReduceJob() {}

    public boolean hasMapper(int id) {
        return mappers.containsKey(id);
    }

    public boolean hasReducer(int id) {
        return reducers.containsKey(id);
    }

    public int getNumOfMappers() {
        return mappers.size();
    }

    public int getNumOfReducers() {
        return reducers.size();
    }

    public int getPartition(Pair<K, V> pair) {
        return Math.abs(pair.getKey().hashCode()) % getNumOfReducers();
    }

    public Map<Integer, Mapper<I, K, V>> getMappers() {
        return mappers;
    }

    public Map<Integer, Reducer<K, V, O>> getReducers() {
        return reducers;
    }

    public void performMapping(int mapperId, Stream<I> data) {
        if (hasMapper(mapperId)) {
            mappers.get(mapperId).map(data);
        }
    }

    public Map<Integer, Map<Integer, List<Pair<K, V>>>> performShuffling() {
        final Map<Integer, Map<Integer, List<Pair<K, V>>>> mapReduceSenderMap = new HashMap<>();

        reducerTaskMap = mappers.values()
                .stream()
                .flatMap(wm -> wm.getPairs().stream())
                .sorted(Comparator.comparing(Pair::getKey))
                .collect(Collectors.groupingBy(this::getPartition, Collectors.toList()));

        mappers.entrySet().stream().forEach(e -> {
            final Map<Integer, List<Pair<K, V>>> taskMap = e.getValue().getPairs()
                    .stream()
                    .sorted(Comparator.comparing(Pair::getKey))
                    .collect(Collectors.groupingBy(this::getPartition, Collectors.toList()));

            mapReduceSenderMap.put(e.getKey(), taskMap);
        });

        return mapReduceSenderMap;
    }

    public Map<Integer, List<GroupByPair<K, V>>> performGroupingAndSorting() {
        final Map<Integer, List<GroupByPair<K, V>>> result = new HashMap<>();

        reducerTaskMap.entrySet()
                .stream()
                .forEach(entry -> {
                    final List<GroupByPair<K, V>> groupPairs = entry.getValue()
                            .stream()
                            .collect(Collectors.groupingBy(Pair::getKey, Collectors.mapping(Pair::getValue, Collectors.toList())))
                            .entrySet()
                            .stream()
                            .map(e -> (new GroupByPair<>(e.getKey(), e.getValue())))
                            .sorted(Comparator.comparing(GroupByPair::getKey))
                            .collect(Collectors.toList());

                    result.put(entry.getKey(), groupPairs);
                });

        return result;
    }

    public void performReducing(int reducerId, List<GroupByPair<K, V>> groupByPairs) {
        if (hasReducer(reducerId)) {
            reducers.get(reducerId).reduce(groupByPairs);
        }
    }
}
