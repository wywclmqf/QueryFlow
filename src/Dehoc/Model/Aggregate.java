package Dehoc.Model;

public enum Aggregate {
    COUNT, SUM;

    public Long empty() {
        if (this == COUNT) {
            return 0L;
        }
        return null;
    }

    public long increment(int value) {
        return this == COUNT ? 1 : value;
    }

    public Long merge(Long left, Long right) {
        if (left == null) {
            return right;
        }
        if (right == null) {
            return left;
        }
        return left + right;
    }
}
