package miu.cs522.question2;

import miu.cs522.mapreduce.MapReduceJob;

/**
 * @author XIII
 */
public class AverageWordLengthJob extends MapReduceJob<String, Character, WordInfo, Double> {

    public AverageWordLengthJob(int numOfMappers, int numOfReducers) {
        for (int i = 0; i < numOfMappers; ++i) {
            mappers.put(i, new WordLengthMapper(i));
        }
        for (int i = 0; i < numOfReducers; ++i) {
            reducers.put(i, new WordLengthReducer(i));
        }
    }
}
