package miu.cs522.question2;

/**
 * @author XIII
 */
public class WordInfo {

    private int length;
    private int count;

    public WordInfo(int length, int count) {
        this.length = length;
        this.count = count;
    }

    public int getLength() {
        return length;
    }

    public int getCount() {
        return count;
    }

    @Override
    public String toString() {
        return String.format("[ %d, %d ]", length, count);
    }
}
