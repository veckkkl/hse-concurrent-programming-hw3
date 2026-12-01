package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class MetricsRegistryImpl implements MetricsRegistry {

    private static final String COUNTER_SUFFIX = "_total";
    private static final String TIMER_SUFFIX = "_seconds";
    private static final List<String> GAUGE_FORBIDDEN_SUFFIXES =
            List.of(COUNTER_SUFFIX, TIMER_SUFFIX, "_bucket", "_count", "_sum");

    private final Object registryMonitor = new Object();
    private final Map<MetricId, MetricEntry> metrics = new HashMap<>();
    private final Map<String, long[]> timerBounds = new HashMap<>();
    private final CopyOnWriteArrayList<Subscription> subscriptions = new CopyOnWriteArrayList<>();

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        MetricId id = metricId(name, tags);
        if (!name.endsWith(COUNTER_SUFFIX)) {
            throw new IllegalArgumentException("Counter name must end with " + COUNTER_SUFFIX);
        }

        MetricEntry entry;
        boolean created = false;
        synchronized (registryMonitor) {
            entry = metrics.get(id);
            if (entry == null) {
                entry = new MetricEntry(id, MetricType.COUNTER, new CounterImpl(), null);
                metrics.put(id, entry);
                created = true;
            }
        }
        if (created) {
            notifyRegistration(id, MetricType.COUNTER);
        }
        return (Counter) entry.metric();
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        MetricId id = metricId(name, tags);
        if (GAUGE_FORBIDDEN_SUFFIXES.stream().anyMatch(name::endsWith)) {
            throw new IllegalArgumentException("Invalid gauge name: " + name);
        }

        MetricEntry entry;
        boolean created = false;
        synchronized (registryMonitor) {
            entry = metrics.get(id);
            if (entry == null) {
                entry = new MetricEntry(id, MetricType.GAUGE, new GaugeImpl(), null);
                metrics.put(id, entry);
                created = true;
            }
        }
        if (created) {
            notifyRegistration(id, MetricType.GAUGE);
        }
        return (Gauge) entry.metric();
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(name, "name");
        requireTags(tags);
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith(TIMER_SUFFIX)) {
            throw new IllegalArgumentException("Timer name must end with " + TIMER_SUFFIX);
        }
        long[] bounds = validateBounds(upperBoundsNanos);

        MetricEntry entry;
        boolean created = false;
        synchronized (registryMonitor) {
            long[] registeredBounds = timerBounds.get(name);
            if (registeredBounds != null && !Arrays.equals(registeredBounds, bounds)) {
                throw new IllegalArgumentException("Timer bounds differ for " + name);
            }
            entry = metrics.get(id);
            if (entry == null) {
                if (registeredBounds == null) {
                    timerBounds.put(name, bounds.clone());
                }
                entry = new MetricEntry(id, MetricType.TIMER, new TimerImpl(bounds), bounds.clone());
                metrics.put(id, entry);
                created = true;
            }
        }
        if (created) {
            notifyRegistration(id, MetricType.TIMER);
        }
        return (Timer) entry.metric();
    }

    @Override
    public String scrape() {
        List<MetricEntry> snapshot;
        synchronized (registryMonitor) {
            snapshot = List.copyOf(metrics.values());
        }
        if (snapshot.isEmpty()) {
            return "";
        }

        snapshot = new ArrayList<>(snapshot);
        snapshot.sort(Comparator.comparing((MetricEntry entry) -> entry.id().name())
                .thenComparing(entry -> canonicalTags(entry.id().tags())));
        Map<String, List<MetricEntry>> byName = new LinkedHashMap<>();
        for (MetricEntry entry : snapshot) {
            byName.computeIfAbsent(entry.id().name(), ignored -> new ArrayList<>()).add(entry);
        }

        StringBuilder result = new StringBuilder();
        for (List<MetricEntry> entries : byName.values()) {
            MetricEntry first = entries.getFirst();
            result.append("# TYPE ").append(first.id().name()).append(' ')
                    .append(prometheusType(first.type())).append('\n');
            for (MetricEntry entry : entries) {
                appendMetric(result, entry);
            }
        }
        return result.toString();
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        Subscription subscription = new Subscription(Objects.requireNonNull(listener, "listener"));
        subscriptions.add(subscription);
        return subscription;
    }

    private static MetricId metricId(String name, Map<String, String> tags) {
        Objects.requireNonNull(name, "name");
        requireTags(tags);
        return new MetricId(name, tags);
    }

    private static void requireTags(Map<String, String> tags) {
        Objects.requireNonNull(tags, "tags");
        for (Map.Entry<String, String> tag : tags.entrySet()) {
            Objects.requireNonNull(tag.getKey(), "tag key");
            Objects.requireNonNull(tag.getValue(), "tag value");
        }
    }

    private static long[] validateBounds(long[] source) {
        if (source.length < 1 || source.length > 20) {
            throw new IllegalArgumentException("Timer must have from 1 to 20 bounds");
        }
        long[] bounds = source.clone();
        for (int i = 0; i < bounds.length; i++) {
            if (bounds[i] < 0 || i > 0 && bounds[i - 1] >= bounds[i]) {
                throw new IllegalArgumentException("Timer bounds must be non-negative and increasing");
            }
        }
        return bounds;
    }

    private void notifyRegistration(MetricId id, MetricType type) {
        List<Subscription> current = List.copyOf(subscriptions);
        for (Subscription subscription : current) {
            try {
                subscription.listener.onRegistration(id, type);
            } catch (RuntimeException ignored) {
            }
        }
    }

    private static String prometheusType(MetricType type) {
        return switch (type) {
            case COUNTER -> "counter";
            case GAUGE -> "gauge";
            case TIMER -> "histogram";
        };
    }

    private static void appendMetric(StringBuilder result, MetricEntry entry) {
        switch (entry.type()) {
            case COUNTER -> appendSample(result, entry.id().name(), entry.id().tags(), null,
                    ((Counter) entry.metric()).count());
            case GAUGE -> appendSample(result, entry.id().name(), entry.id().tags(), null,
                    ((Gauge) entry.metric()).get());
            case TIMER -> appendTimer(result, entry);
        }
    }

    private static void appendTimer(StringBuilder result, MetricEntry entry) {
        TimerSnapshot snapshot = ((Timer) entry.metric()).snapshot();
        List<Long> buckets = snapshot.cumulativeBuckets();
        long[] bounds = entry.bounds();
        for (int i = 0; i < bounds.length; i++) {
            appendSample(result, entry.id().name() + "_bucket", entry.id().tags(),
                    seconds(bounds[i]), buckets.get(i));
        }
        appendSample(result, entry.id().name() + "_bucket", entry.id().tags(), "+Inf",
                buckets.getLast());
        appendSample(result, entry.id().name() + "_count", entry.id().tags(), null, snapshot.count());
        appendSample(result, entry.id().name() + "_sum", entry.id().tags(), null,
                seconds(snapshot.totalNanos()));
    }

    private static void appendSample(
            StringBuilder result,
            String name,
            Map<String, String> tags,
            String bucket,
            long value
    ) {
        appendKey(result, name, tags, bucket);
        result.append(' ').append(value).append('\n');
    }

    private static void appendSample(
            StringBuilder result,
            String name,
            Map<String, String> tags,
            String bucket,
            String value
    ) {
        appendKey(result, name, tags, bucket);
        result.append(' ').append(value).append('\n');
    }

    private static void appendKey(StringBuilder result, String name, Map<String, String> tags, String bucket) {
        result.append(name);
        if (!tags.isEmpty() || bucket != null) {
            result.append('{');
            boolean first = true;
            for (Map.Entry<String, String> tag : tags.entrySet()) {
                if (!first) {
                    result.append(',');
                }
                appendTag(result, tag.getKey(), tag.getValue());
                first = false;
            }
            if (bucket != null) {
                if (!first) {
                    result.append(',');
                }
                appendTag(result, "le", bucket);
            }
            result.append('}');
        }
    }

    private static void appendTag(StringBuilder result, String key, String value) {
        result.append(key).append("=\"");
        for (int i = 0; i < value.length(); i++) {
            char character = value.charAt(i);
            switch (character) {
                case '\\' -> result.append("\\\\");
                case '"' -> result.append("\\\"");
                case '\n' -> result.append("\\n");
                default -> result.append(character);
            }
        }
        result.append('"');
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos, 9).stripTrailingZeros().toPlainString();
    }

    private static String canonicalTags(Map<String, String> tags) {
        StringBuilder result = new StringBuilder();
        tags.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(tag -> result
                .append(tag.getKey()).append('\u0000').append(tag.getValue()).append('\u0000'));
        return result.toString();
    }

    private record MetricEntry(MetricId id, MetricType type, Object metric, long[] bounds) {
    }

    private static final class CounterImpl implements Counter {

        private final AtomicLong value = new AtomicLong();

        @Override
        public void increment() {
            value.incrementAndGet();
        }

        @Override
        public long count() {
            return value.get();
        }
    }

    private static final class GaugeImpl implements Gauge {

        private final AtomicLong value = new AtomicLong();

        @Override
        public void set(long value) {
            this.value.set(value);
        }

        @Override
        public long get() {
            return value.get();
        }
    }

    private static final class TimerImpl implements Timer {

        private final long[] bounds;
        private final AtomicReference<TimerState> state;

        private TimerImpl(long[] bounds) {
            this.bounds = bounds.clone();
            this.state = new AtomicReference<>(new TimerState(0, 0, 0, new long[bounds.length + 1]));
        }

        @Override
        public void record(long nanos) {
            if (nanos < 0) {
                throw new IllegalArgumentException("Timer value must be non-negative");
            }
            TimerState current;
            TimerState updated;
            do {
                current = state.get();
                long[] buckets = current.cumulativeBuckets().clone();
                for (int i = 0; i < bounds.length; i++) {
                    if (nanos <= bounds[i]) {
                        buckets[i]++;
                    }
                }
                buckets[buckets.length - 1]++;
                updated = new TimerState(
                        current.count() + 1,
                        current.totalNanos() + nanos,
                        Math.max(current.maxNanos(), nanos),
                        buckets
                );
            } while (!state.compareAndSet(current, updated));
        }

        @Override
        public TimerSnapshot snapshot() {
            TimerState current = state.get();
            List<Long> buckets = new ArrayList<>(current.cumulativeBuckets().length);
            for (long bucket : current.cumulativeBuckets()) {
                buckets.add(bucket);
            }
            return new TimerSnapshot(current.count(), current.totalNanos(), current.maxNanos(), buckets);
        }
    }

    private record TimerState(long count, long totalNanos, long maxNanos, long[] cumulativeBuckets) {
    }

    private final class Subscription implements Registration {

        private final RegistrationListener listener;
        private final AtomicBoolean closed = new AtomicBoolean();

        private Subscription(RegistrationListener listener) {
            this.listener = listener;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                subscriptions.remove(this);
            }
        }
    }
}
