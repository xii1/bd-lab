package miu.cs522.question1;

import miu.cs522.mapreduce.MapReduceJob;

/**
 * @author XIII
 */
public class WordCountJob extends MapReduceJob<String, String, Integer, Integer> {

    public WordCountJob(int numOfMappers, int numOfReducers) {
        for (int i = 0; i < numOfMappers; ++i) {
            mappers.put(i, new WordMapper(i));
        }
        for (int i = 0; i < numOfReducers; ++i) {
            reducers.put(i, new WordReducer(i));
        }
    }
}
