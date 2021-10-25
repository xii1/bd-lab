package miu.cs522;

import miu.cs522.mapreduce.GroupByPair;
import miu.cs522.mapreduce.MapReduceJob;
import miu.cs522.mapreduce.Pair;
import miu.cs522.question1.WordCountJob;
import miu.cs522.question2.AverageWordLengthJob;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class Main {

    private static final String QUESTION1_INPUT_FILE = "testDataForW1D2.txt";
    private static final String QUESTION1_OUTPUT_FILE = "outputDataForQuestion1.txt";

    private static final int QUESTION1_NUM_OF_INPUT_SPLITS = 3;
    private static final int QUESTION1_NUM_OF_REDUCERS = 4;

    private static final String QUESTION2_INPUT_FILE = "testDataForW1D4.txt";
    private static final String QUESTION2_OUTPUT_FILE = "outputDataForQuestion2.txt";

    private static final int QUESTION2_NUM_OF_INPUT_SPLITS = 4;
    private static final int QUESTION2_NUM_OF_REDUCERS = 3;

    public static void main(String[] args) {
        final WordCountJob wordCountJob = new WordCountJob(QUESTION1_NUM_OF_INPUT_SPLITS, QUESTION1_NUM_OF_REDUCERS);
        processData(QUESTION1_INPUT_FILE, QUESTION1_OUTPUT_FILE, wordCountJob);

        final AverageWordLengthJob wordLengthJob = new AverageWordLengthJob(QUESTION2_NUM_OF_INPUT_SPLITS, QUESTION2_NUM_OF_REDUCERS);
        processData(QUESTION2_INPUT_FILE, QUESTION2_OUTPUT_FILE, wordLengthJob);
    }

    private static <K extends Comparable<K>, V, O> void processData(String inputFile, String outputFile, MapReduceJob<String, K, V, O> job) {
        try (Stream<String> lines = Files.lines(Paths.get(inputFile));
             PrintWriter pw = new PrintWriter(Files.newBufferedWriter(Paths.get(outputFile)))) {

            final int numOfMappers = job.getNumOfMappers();
            final int numOfReducers = job.getNumOfReducers();

            final List<String> content = lines.collect(Collectors.toList());
            final int numOfLines = (int) Math.ceil(1.0 * content.size() / numOfMappers);

            final Map<Integer, List<String>> inputMap = new HashMap<>();
            for (int i = 0; i < numOfMappers; ++i) {
                inputMap.put(i, content.stream().skip(i * numOfLines).limit(numOfLines).collect(Collectors.toList()));
                job.performMapping(i, inputMap.get(i).stream().map(line -> line.trim().split("\\s+")).flatMap(Arrays::stream));
            }

            final Map<Integer, Map<Integer, List<Pair<K, V>>>> mapReduceSenderMap = job.performShuffling();
            final Map<Integer, List<GroupByPair<K, V>>> reducerTaskMap = job.performGroupingAndSorting();
            reducerTaskMap.entrySet().forEach(e -> job.performReducing(e.getKey(), e.getValue()));

            pw.println(String.format("%s: %d", "Number of Input-Splits", numOfMappers));
            pw.println(String.format("%s: %d", "Number of Reducers", numOfReducers));

            inputMap.entrySet().stream().forEach(e -> {
                pw.println(String.format("%s Input", job.getMappers().get(e.getKey()).getName()));
                e.getValue().stream().forEach(pw::println);
            });

            job.getMappers().values().stream().forEach(m -> {
                pw.println(String.format("%s Output", m.getName()));
                m.getPairs().stream().map(Object::toString).forEach(pw::println);
            });

            mapReduceSenderMap.entrySet().stream().forEach(entry -> {
                entry.getValue().entrySet().stream().forEach(e -> {
                    pw.println(String.format("Pairs send from %s %s",
                            job.getMappers().get(entry.getKey()).getName(),
                            job.getReducers().get(e.getKey()).getName()));
                    e.getValue().stream().forEach(pw::println);
                });
            });

            reducerTaskMap.entrySet().stream().forEach(e -> {
                pw.println(String.format("%s input", job.getReducers().get(e.getKey()).getName()));
                e.getValue().stream().forEach(pw::println);
            });

            job.getReducers().values().stream().forEach(r -> {
                pw.println(String.format("%s output", r.getName()));
                r.getResultPairs().stream().map(Object::toString).forEach(pw::println);
            });
        } catch (IOException e) {
            System.out.println("Error: " + e);
        }
    }
}
