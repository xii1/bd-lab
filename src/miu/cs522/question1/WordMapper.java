package miu.cs522.question1;

import miu.cs522.mapreduce.Mapper;

import java.util.Arrays;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * @author XIII
 */
public class WordMapper extends Mapper<String, String, Integer> {

    private static final Pattern pattern1 = Pattern.compile(".*[\\d_].*");
    private static final Pattern pattern2 = Pattern.compile(".*\\..+");

    public WordMapper(int id) {
        super(id);
    }

    @Override
    public void map(Stream<String> data) {
        final Predicate<String> isWord = pattern1.asPredicate().or(pattern2.asPredicate()).negate();
        data.filter(isWord)
                .map(String::toLowerCase)
                .map(word -> word.split("-"))
                .flatMap(Arrays::stream)
                .map(word -> word.replaceAll("[\'\"\\.\\!\\,\\?]", ""))
                .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()))
                .entrySet()
                .stream()
                .forEach(e -> addPair(e.getKey(), e.getValue().intValue()));
    }
}
