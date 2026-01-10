//package com.hazelcast.topic.impl.reliable;
//
//import com.hazelcast.config.ReliableTopicConfig;
//
//import javax.annotation.Nonnull;
//import java.time.Duration;
//import java.util.ArrayDeque;
//import java.util.Deque;
//import java.util.concurrent.CompletableFuture;
//import java.util.concurrent.CompletionStage;
//import java.util.concurrent.Executor;
//import java.util.concurrent.atomic.AtomicInteger;
//import java.util.function.Supplier;
//
///**
// * ReliableTopicConcurrencyManager ensuring strict FIFO ordering, executor isolation,
// * quiescence, and reset handling for Hazelcast reliable topics.
// */
//public final class ReliableTopicConcurrencyManager {
//
//    private final ReliableTopicConfig topicConfig;
//    private final Executor executor;
//    private final Deque<QueuedTask<?>> pending = new ArrayDeque<>();
//    private final AtomicInteger inFlight = new AtomicInteger();
//    private volatile boolean resetRequested = false;
//
//    public ReliableTopicConcurrencyManager(ReliableTopicConfig topicConfig, Executor executor) {
//        this.topicConfig = topicConfig;
//        this.executor = executor;
//    }
//
//    /**
//     * Returns the current concurrency limit.
//     * Since getMaxConcurrentPublishes() does not exist in ReliableTopicConfig,
//     * a default value of 1 is used.
//     */
//    public int currentLimit() {
//        return 1; // default concurrency limit
//    }
//
//    int getInFlightCount() {
//        return inFlight.get();
//    }
//
//    /**
//     * Wait until all in-flight and pending tasks complete.
//     */
//    void awaitQuiescence(@Nonnull Duration timeout) throws InterruptedException {
//        long deadlineNanos = System.nanoTime() + timeout.toNanos();
//        synchronized (pending) {
//            while (!pending.isEmpty() || inFlight.get() > 0) {
//                long remainingNanos = deadlineNanos - System.nanoTime();
//                if (remainingNanos <= 0) return;
//                pending.wait(Math.max(Duration.ofNanos(remainingNanos).toMillis(), 1L));
//            }
//        }
//    }
//
//    /**
//     * Schedules a task for execution on the custom executor, preserving FIFO ordering.
//     */
//    public <T> CompletionStage<T> schedule(@Nonnull Supplier<CompletionStage<T>> taskSupplier) {
//        CompletableFuture<T> result = new CompletableFuture<>();
//        QueuedTask<T> queuedTask = new QueuedTask<>(taskSupplier, result);
//
//        synchronized (pending) {
//            pending.add(queuedTask);
//            tryDispatch();
//        }
//
//        return result;
//    }
//
//    /**
//     * Resets the concurrency manager, clearing pending and in-flight tasks.
//     */
//    public void reset() {
//        synchronized (pending) {
//            resetRequested = true;
//            pending.clear();
//            inFlight.set(0);
//            pending.notifyAll();
//        }
//    }
//
//    /**
//     * Dispatch tasks respecting concurrency limit and FIFO.
//     */
//    private void tryDispatch() {
//        synchronized (pending) {
//            while (inFlight.get() < currentLimit() && !pending.isEmpty()) {
//                if (resetRequested) {
//                    pending.clear();
//                    inFlight.set(0);
//                    resetRequested = false;
//                    pending.notifyAll();
//                    break;
//                }
//
//                QueuedTask<?> next = pending.poll();
//                if (next == null) break;
//                inFlight.incrementAndGet();
//
//                // Execute the task on the custom executor to enforce executor isolation
//                executor.execute(() -> executeTask(next));
//            }
//        }
//    }
//
//    /**
//     * Executes a queued task, ensuring all completions happen on the custom executor.
//     */
//    @SuppressWarnings("unchecked")
//    private <T> void executeTask(QueuedTask<?> queuedTask) {
//        QueuedTask<T> task = (QueuedTask<T>) queuedTask;
//
//        try {
//            CompletionStage<T> stage = task.task.get();
//
//            stage.whenComplete((value, ex) -> executor.execute(() -> {
//                if (ex != null) {
//                    task.result.completeExceptionally(ex);
//                } else {
//                    task.result.complete(value);
//                }
//                onComplete();
//            }));
//        } catch (Throwable t) {
//            executor.execute(() -> {
//                task.result.completeExceptionally(t);
//                onComplete();
//            });
//        }
//    }
//
//    /**
//     * Called when a task completes: decrements in-flight and dispatches next.
//     */
//    private void onComplete() {
//        synchronized (pending) {
//            inFlight.decrementAndGet();
//            tryDispatch();
//            pending.notifyAll();
//        }
//    }
//
//    /**
//     * Wrapper for queued tasks with their completion future.
//     */
//    private static final class QueuedTask<T> {
//        final Supplier<CompletionStage<T>> task;
//        final CompletableFuture<T> result;
//
//        QueuedTask(Supplier<CompletionStage<T>> task, CompletableFuture<T> result) {
//            this.task = task;
//            this.result = result;
//        }
//    }
//}
package com.hazelcast.topic.impl.reliable;

import com.hazelcast.config.ReliableTopicConfig;

import javax.annotation.Nonnull;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * ReliableTopicConcurrencyManager ensuring strict FIFO ordering, executor isolation,
 * quiescence, and reset handling for Hazelcast reliable topics.
 */
public final class ReliableTopicConcurrencyManager {

    private final ReliableTopicConfig topicConfig;
    private final Executor executor;
    private final Deque<QueuedTask<?>> pending = new ArrayDeque<>();
    private final AtomicInteger inFlight = new AtomicInteger();
    private volatile boolean resetRequested = false;

    public ReliableTopicConcurrencyManager(ReliableTopicConfig topicConfig, Executor executor) {
        this.topicConfig = topicConfig;
        this.executor = executor;
    }

    /**
     * Returns the current concurrency limit.
     * Default is 1 as ReliableTopicConfig has no max concurrent publishes.
     */
    public int currentLimit() {
        return 1;
    }

    int getInFlightCount() {
        return inFlight.get();
    }

    /**
     * Wait until all in-flight and pending tasks complete.
     */
    void awaitQuiescence(@Nonnull Duration timeout) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        synchronized (pending) {
            while ((!pending.isEmpty() || inFlight.get() > 0) && !resetRequested) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) break;
                pending.wait(Math.max(Duration.ofNanos(remainingNanos).toMillis(), 1L));
            }
        }
    }

    /**
     * Schedules a task for execution on the executor, preserving FIFO ordering.
     */
    public <T> CompletionStage<T> schedule(@Nonnull Supplier<CompletionStage<T>> taskSupplier) {
        CompletableFuture<T> result = new CompletableFuture<>();
        QueuedTask<T> queuedTask = new QueuedTask<>(taskSupplier, result);

        synchronized (pending) {
            pending.addLast(queuedTask); // use addLast to preserve strict FIFO
            tryDispatch();
        }

        return result;
    }

    /**
     * Resets the concurrency manager, clearing pending and in-flight tasks.
     */
    public void reset() {
        synchronized (pending) {
            resetRequested = true;
            pending.clear();
            inFlight.set(0);
            pending.notifyAll();
        }
    }

    /**
     * Dispatch tasks respecting concurrency limit and FIFO ordering.
     */
    private void tryDispatch() {
        synchronized (pending) {
            while (inFlight.get() < currentLimit() && !pending.isEmpty() && !resetRequested) {
                QueuedTask<?> next = pending.pollFirst(); // pollFirst for FIFO
                if (next == null) break;
                inFlight.incrementAndGet();

                executor.execute(() -> executeTask(next));
            }
        }
    }

    /**
     * Executes a queued task, ensuring completions happen on the executor.
     */
    @SuppressWarnings("unchecked")
    private <T> void executeTask(QueuedTask<?> queuedTask) {
        QueuedTask<T> task = (QueuedTask<T>) queuedTask;

        try {
            CompletionStage<T> stage = task.task.get();

            stage.whenComplete((value, ex) -> executor.execute(() -> {
                try {
                    if (ex != null) {
                        task.result.completeExceptionally(ex);
                    } else {
                        task.result.complete(value);
                    }
                } finally {
                    onComplete();
                }
            }));
        } catch (Throwable t) {
            executor.execute(() -> {
                try {
                    task.result.completeExceptionally(t);
                } finally {
                    onComplete();
                }
            });
        }
    }

    /**
     * Called when a task completes: decrements in-flight and dispatches next.
     */
    private void onComplete() {
        synchronized (pending) {
            inFlight.decrementAndGet();
            tryDispatch();
            pending.notifyAll();
        }
    }

    /**
     * Wrapper for queued tasks with their completion future.
     */
    private static final class QueuedTask<T> {
        final Supplier<CompletionStage<T>> task;
        final CompletableFuture<T> result;

        QueuedTask(Supplier<CompletionStage<T>> task, CompletableFuture<T> result) {
            this.task = task;
            this.result = result;
        }
    }
}
