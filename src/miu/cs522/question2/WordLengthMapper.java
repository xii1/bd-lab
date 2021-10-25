package miu.cs522.question2;

import miu.cs522.mapreduce.Mapper;

import java.util.Arrays;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * @author XIII
 */
public class WordLengthMapper extends Mapper<String, Character, WordInfo> {

    private static final Pattern pattern1 = Pattern.compile(".*[\\d_].*");
    private static final Pattern pattern2 = Pattern.compile(".*\\..+");

    public WordLengthMapper(int id) {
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
                .collect(Collectors.groupingBy(word -> word.charAt(0)))
                .entrySet()
                .stream()
                .forEach(e -> {
                    final int length = e.getValue().stream().mapToInt(String::length).sum();
                    final int count = e.getValue().size();

                    addPair(e.getKey(), new WordInfo(length, count));
                });
    }
}
