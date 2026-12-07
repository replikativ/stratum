package stratum.internal;

import java.util.BitSet;
import java.util.List;

/** Selection and gather kernels for primitive scan projections. */
public final class ProjectionOps {
    private ProjectionOps() {}

    public static final int LT = 0, LTE = 1, GT = 2, GTE = 3, EQ = 4, NEQ = 5,
                            RANGE = 6, IS_NULL = 7, IS_NOT_NULL = 8;

    private static boolean matches(double value, int op, double lo, double hi, boolean missing) {
        if (op == IS_NULL) return missing;
        if (op == IS_NOT_NULL) return !missing;
        if (missing) return false;
        return switch (op) {
            case LT -> value < lo;
            case LTE -> value <= lo;
            case GT -> value > lo;
            case GTE -> value >= lo;
            case EQ -> value == lo;
            case NEQ -> value != lo;
            case RANGE -> value >= lo && value <= hi;
            default -> throw new IllegalArgumentException("Unsupported predicate " + op);
        };
    }

    public static void identity(int[] rows, int length) {
        for (int i = 0; i < length; i++) rows[i] = i;
    }

    public static int filterLong(int[] rows, int length, long[] values, int offset,
                                 int op, double lo, double hi) {
        int selected = 0;
        for (int i = 0; i < length; i++) {
            int row = rows[i];
            long value = values[offset + row];
            if (matches(value, op, lo, hi, value == Long.MIN_VALUE)) rows[selected++] = row;
        }
        return selected;
    }

    public static int filterDouble(int[] rows, int length, double[] values, int offset,
                                   int op, double lo, double hi) {
        int selected = 0;
        for (int i = 0; i < length; i++) {
            int row = rows[i];
            double value = values[offset + row];
            if (matches(value, op, lo, hi, Double.isNaN(value))) rows[selected++] = row;
        }
        return selected;
    }

    public static int filterDictionary(int[] rows, int length, long[] values, int offset, BitSet allowed) {
        int selected = 0;
        for (int i = 0; i < length; i++) {
            int row = rows[i];
            long value = values[offset + row];
            if (value >= 0 && value <= Integer.MAX_VALUE && allowed.get((int) value)) {
                rows[selected++] = row;
            }
        }
        return selected;
    }

    public static void gather(Object source, int offset, int[] rows, int length,
                              Object target, int start) {
        if (rows == null) {
            System.arraycopy(source, offset, target, start, length);
        } else if (source instanceof long[] longs) {
            long[] out = (long[]) target;
            for (int i = 0; i < length; i++) out[start + i] = longs[offset + rows[i]];
        } else {
            double[] doubles = (double[]) source;
            double[] out = (double[]) target;
            for (int i = 0; i < length; i++) out[start + i] = doubles[offset + rows[i]];
        }
    }

    private static int compareKey(Object key, Object dictionaryOrder, int i, int j) {
        if (key instanceof long[] values) {
            long a = values[i], b = values[j];
            if (a == b) return 0;
            if (a == Long.MIN_VALUE) return 1;
            if (b == Long.MIN_VALUE) return -1;
            if (dictionaryOrder == null) return Long.compare(a, b);
            if (dictionaryOrder instanceof int[] ranks) return Integer.compare(ranks[(int) a], ranks[(int) b]);
            if (dictionaryOrder instanceof String[] labels) return labels[(int) a].compareTo(labels[(int) b]);
            List<?> labels = (List<?>) dictionaryOrder;
            return ((String) labels.get((int) a)).compareTo((String) labels.get((int) b));
        }
        double[] values = (double[]) key;
        double a = values[i], b = values[j];
        if (a == b) return 0; // Clojure numeric comparison treats signed zeroes as equal.
        return Double.compare(a, b); // NaN, the NULL sentinel, sorts last in ASC.
    }

    public static int[] sort(Object[] keys, Object[] dictionaryOrder, boolean[] descending, int length) {
        return ColumnOpsAnalytics.stableArgSort(length, (i, j) -> {
            for (int k = 0; k < keys.length; k++) {
                int comparison = compareKey(keys[k], dictionaryOrder[k], i, j);
                if (comparison != 0) return descending[k] ? -comparison : comparison;
            }
            return 0;
        });
    }
}
