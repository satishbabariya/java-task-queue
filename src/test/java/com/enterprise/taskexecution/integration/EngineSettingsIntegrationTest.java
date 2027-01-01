package com.enterprise.taskexecution.integration;

import com.enterprise.taskexecution.TaskExecutionEngineFactory;
import com.enterprise.taskexecution.config.TaskExecutionConfig;
import com.enterprise.taskexecution.core.*;
import com.enterprise.taskexecution.queue.PersistentTaskQueue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

import java.io.File;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/**
 * Checks that the engine keeps its threads busy, and that its retry and cleanup settings take effect
 */
class EngineSettingsIntegrationTest {
    
    private static final TaskResult SUCCESS = TaskResult.success(Map.of(), 1);
    private static final TaskResult FAILURE = TaskResult.failure("Not yet", null, true, 1);
    
    @TempDir
    File tempDir;
    
    private TaskExecutionEngine engine;
    
    @AfterEach
    void tearDown() throws Exception {
        if (engine != null) {
            engine.stop().get(20, TimeUnit.SECONDS);
        }
    }
    
    // Speed
    
    @Test
    void testBurstUsesEveryThreadAndNoMore() throws Exception {
        start(config(2, 6, 100));
        AtomicInteger active = new AtomicInteger();
        AtomicInteger mostActive = new AtomicInteger();
        handle(task -> {
            mostActive.accumulateAndGet(active.incrementAndGet(), Math::max);
            sleep(100);
            active.decrementAndGet();
            return SUCCESS;
        });
        
        // 5 seconds of work. One start per 100 ms would take 6 seconds, six threads take 1
        assertAllSucceed(submit(60, i -> task()), 4);
        
        assertEquals(6, mostActive.get());
    }
    
    @Test
    void testBurstOfRetriesLargerThanThePoolIsNotDeadLettered() throws Exception {
        start(config(1, 2, 1));
        Set<UUID> failedOnce = ConcurrentHashMap.newKeySet();
        handle(task -> failedOnce.add(task.getId()) ? FAILURE : SUCCESS);
        
        assertAllSucceed(submit(100, i -> task().maxRetries(1).retryDelayMs(1000)), 15);
        
        assertEquals(100, failedOnce.size());
        assertTrue(engine.getAllDeadLetterEntries().get().isEmpty());
    }
    
    @Test
    void testBurstOfScheduledTasksLargerThanThePoolRunsOnce() throws Exception {
        start(config(1, 2, 1));
        AtomicInteger runs = new AtomicInteger();
        handle(task -> {
            runs.incrementAndGet();
            return SUCCESS;
        });
        Instant due = Instant.now().plusSeconds(1);
        
        assertAllSucceed(submit(100, i -> task().scheduledFor(due)), 15);
        
        assertEquals(100, runs.get());
        assertFalse(Instant.now().isBefore(due));
    }
    
    @Test
    void testHigherPriorityGoesFirstWhenThreadsAreBusy() throws Exception {
        start(config(1, 1, 100));
        CountDownLatch release = new CountDownLatch(1);
        List<Integer> order = Collections.synchronizedList(new ArrayList<>());
        handle(task -> {
            if (task.getPriority() == 0) {
                await(release);
            }
            order.add(task.getPriority());
            return SUCCESS;
        });
        engine.submit(task().priority(0).build());
        for (int i = 0; i < 100 && engine.getTasksByStatus(TaskStatus.RUNNING).get().isEmpty(); i++) {
            sleep(20);
        }
        
        List<CompletableFuture<TaskResult>> futures = submit(3, i -> task().priority(i + 1));
        release.countDown();
        assertAllSucceed(futures, 5);
        
        assertEquals(List.of(0, 3, 2, 1), order);
    }
    
    @Test
    void testHandlerThatNeverFinishesItsFutureFreesItsThreadOnTimeout() throws Exception {
        start(config(1, 1, 100));
        engine.registerHandler(handler("stuck", task -> new CompletableFuture<>()));
        handle(task -> SUCCESS);
        
        CompletableFuture<TaskResult> stuck = engine.submit(
            TaskImpl.builder().type("stuck").timeoutMs(200).maxRetries(0).build());
        CompletableFuture<TaskResult> next = engine.submit(task().build());
        
        TaskResult result = stuck.get(5, TimeUnit.SECONDS);
        assertFalse(result.isSuccess());
        assertInstanceOf(TimeoutException.class, result.getException());
        assertTrue(next.get(5, TimeUnit.SECONDS).isSuccess());
    }
    
    @Test
    void testTimeoutIsReportedWhileTheCommonPoolIsBlocked() throws Exception {
        start(config(1, 1, 100));
        CountDownLatch release = new CountDownLatch(1);
        handle(task -> {
            await(release);
            return SUCCESS;
        });
        for (int i = 0; i < ForkJoinPool.commonPool().getParallelism(); i++) {
            ForkJoinPool.commonPool().execute(() -> await(release));
        }
        
        try {
            TaskResult result = engine.submit(task().timeoutMs(100).maxRetries(0).build()).get(5, TimeUnit.SECONDS);
            assertInstanceOf(TimeoutException.class, result.getException());
        } finally {
            release.countDown();
        }
    }
    
    @Test
    void testRetrySurvivesAStorageErrorWhenItIsQueued() throws Exception {
        AtomicBoolean failed = new AtomicBoolean();
        PersistentTaskQueue queue = new PersistentTaskQueue(newFile()) {
            @Override
            public void requeue(UUID taskId) {
                if (failed.compareAndSet(false, true)) {
                    throw new RuntimeException("Simulated storage error");
                }
                super.requeue(taskId);
            }
        };
        engine = new TaskExecutionEngineImpl(queue,
            new AsyncTaskExecutor(1, 1, 1, TimeUnit.SECONDS, new LinkedBlockingQueue<>(1)), null);
        engine.start();
        handle(task -> task.getRetryCount() == 0 ? FAILURE : SUCCESS);
        
        assertTrue(engine.submit(task().retryDelayMs(10).build()).get(5, TimeUnit.SECONDS).isSuccess());
        assertTrue(failed.get());
    }
    
    // Retry configuration
    
    @Test
    void testBackoffMultiplierMustBeFiniteAndPositive() {
        for (double multiplier : new double[] {Double.NaN, Double.POSITIVE_INFINITY, 0}) {
            TaskExecutionConfig config = config(2, 4, 100).retryConfig(new TaskExecutionConfig.RetryConfig(
                3, Duration.ofSeconds(1), multiplier, Duration.ofSeconds(5), true)).build();
            assertThrows(IllegalArgumentException.class, () -> TaskExecutionEngineFactory.create(config));
        }
    }
    
    @Test
    void testRetryConfigAppliesToTasksWithoutTheirOwnSettings() throws Exception {
        start(config(2, 4, 100).retryConfig(new TaskExecutionConfig.RetryConfig(
            4, Duration.ofMillis(200), 3.0, Duration.ofMillis(600), false)));
        
        List<Long> delays = delaysUntilFailure(task());
        
        assertDelays(List.of(200, 600, 600, 600), delays);
    }
    
    @Test
    void testTaskSettingsOverrideRetryConfig() throws Exception {
        start(config(2, 4, 100).retryConfig(new TaskExecutionConfig.RetryConfig(
            4, Duration.ofMillis(10), 3.0, Duration.ofMillis(300), false)));
        
        // Backoff still applies, but the maximum does not shorten a delay the task asked for
        assertDelays(List.of(150, 300), delaysUntilFailure(task().maxRetries(2).retryDelayMs(150)));
        assertDelays(List.of(500, 500), delaysUntilFailure(task().maxRetries(2).retryDelayMs(500)));
    }
    
    // Dead letter queue cleanup
    
    @Test
    void testExpiredDeadLettersAreRemovedAutomatically() throws Exception {
        start(config(2, 4, 100).dlqConfig(dlqConfig(0, Duration.ofMillis(200))));
        
        engine.submit(task().build()); // no handler, so straight to the dead letter queue
        
        for (int i = 0; i < 100 && engine.getDeadLetterQueueStatistics().get().getTotalRemoved() == 0; i++) {
            sleep(50);
        }
        assertEquals(1, engine.getDeadLetterQueueStatistics().get().getTotalRemoved());
        assertTrue(engine.getAllDeadLetterEntries().get().isEmpty());
    }
    
    @Test
    void testZeroCleanupIntervalAndUnlimitedRetentionKeepDeadLetters() throws Exception {
        for (TaskExecutionConfig.DeadLetterQueueConfig dlqConfig : List.of(
                dlqConfig(0, Duration.ZERO), dlqConfig(Long.MAX_VALUE, Duration.ofMillis(50)))) {
            start(config(2, 4, 100).dlqConfig(dlqConfig));
            CompletableFuture<TaskResult> future = engine.submit(task().build());
            assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
            
            sleep(400);
            
            assertEquals(1, engine.getAllDeadLetterEntries().get().size());
            engine.stop().get(20, TimeUnit.SECONDS);
        }
    }
    
    @Test
    void testNegativeCleanupSettingsAreRejected() {
        for (TaskExecutionConfig.DeadLetterQueueConfig dlqConfig : List.of(
                dlqConfig(-1, Duration.ofHours(1)), dlqConfig(1, Duration.ofHours(-1)))) {
            TaskExecutionConfig config = config(2, 4, 100).dlqConfig(dlqConfig).build();
            assertThrows(IllegalArgumentException.class, () -> TaskExecutionEngineFactory.create(config));
        }
    }
    
    // Finished task cleanup
    
    @Test
    void testFinishedTasksAreRemovedAutomatically() throws Exception {
        start(config(2, 4, 100).queueConfig(queueConfig(Duration.ofMillis(100), Duration.ofMillis(300))));
        handle(task -> task.getPriority() == 1 ? SUCCESS : TaskResult.failure("Broken", null, false, 1));
        Task completed = task().priority(1).build();
        Task failed = task().build();
        Task cancelled = task().scheduledFor(Instant.now().plusSeconds(60)).build();
        Task waiting = task().scheduledFor(Instant.now().plusSeconds(60)).build();
        engine.submit(completed).get(5, TimeUnit.SECONDS);
        engine.submit(failed).get(5, TimeUnit.SECONDS);
        engine.schedule(cancelled);
        engine.schedule(waiting);
        engine.cancel(cancelled.getId()).get();
        
        for (Task task : List.of(completed, failed, cancelled)) {
            assertTrue(isForgotten(task), "Still known: " + task.getId());
        }
        assertEquals(1, engine.getTasksByStatus(TaskStatus.PENDING).get().size());
        assertTrue(engine.getDeadLetterEntry(failed.getId()).get().isPresent());
    }
    
    @Test
    void testZeroRetentionOrIntervalKeepsFinishedTasks() throws Exception {
        for (TaskExecutionConfig.QueueConfig queueConfig : List.of(
                queueConfig(Duration.ofMillis(20), Duration.ZERO),
                queueConfig(Duration.ZERO, Duration.ofMillis(20)))) {
            start(config(2, 4, 100).queueConfig(queueConfig));
            handle(task -> SUCCESS);
            Task task = task().build();
            engine.submit(task).get(5, TimeUnit.SECONDS);
            
            sleep(300);
            
            assertEquals(TaskStatus.COMPLETED, engine.getTaskStatus(task.getId()).get());
            engine.stop().get(20, TimeUnit.SECONDS);
        }
    }
    
    @Test
    void testNegativeTaskRetentionIsRejected() {
        TaskExecutionConfig config = config(2, 4, 100)
            .queueConfig(queueConfig(Duration.ofHours(1), Duration.ofDays(-1))).build();
        assertThrows(IllegalArgumentException.class, () -> TaskExecutionEngineFactory.create(config));
    }
    
    // Helpers
    
    private TaskExecutionConfig.QueueConfig queueConfig(Duration cleanupInterval, Duration retention) {
        return new TaskExecutionConfig.QueueConfig(newFile(), true, 1000, cleanupInterval, retention);
    }
    
    /** Waits up to 5 seconds for the engine to no longer know the task. */
    private boolean isForgotten(Task task) throws Exception {
        for (int i = 0; i < 100; i++) {
            try {
                engine.getTaskStatus(task.getId()).get();
            } catch (ExecutionException e) {
                return true;
            }
            sleep(50);
        }
        return false;
    }
    
    private TaskExecutionConfig.Builder config(int coreThreads, int maxThreads, int queueCapacity) {
        return TaskExecutionConfig.builder()
            .executorConfig(new TaskExecutionConfig.ExecutorConfig(
                coreThreads, maxThreads, Duration.ofMinutes(1), queueCapacity, Duration.ofSeconds(30)))
            .queueConfig(new TaskExecutionConfig.QueueConfig(newFile(), true, 1000, Duration.ofMinutes(5)))
            .dlqConfig(dlqConfig(30, Duration.ofHours(6)));
    }
    
    private TaskExecutionConfig.DeadLetterQueueConfig dlqConfig(long retentionDays, Duration cleanupInterval) {
        return new TaskExecutionConfig.DeadLetterQueueConfig(
            true, newFile(), 1000, true, retentionDays, cleanupInterval);
    }
    
    private String newFile() {
        return new File(tempDir, UUID.randomUUID() + ".db").getAbsolutePath();
    }
    
    private void start(TaskExecutionConfig.Builder config) {
        engine = TaskExecutionEngineFactory.create(config.build());
        engine.start();
    }
    
    private void handle(Function<Task, TaskResult> work) {
        engine.registerHandler(handler("test", task -> CompletableFuture.completedFuture(work.apply(task))));
    }
    
    private static TaskHandler handler(String type, Function<Task, CompletableFuture<TaskResult>> work) {
        return new TaskHandler() {
            @Override
            public CompletableFuture<TaskResult> handle(Task task) {
                return work.apply(task);
            }
            
            @Override
            public String getSupportedTaskType() {
                return type;
            }
        };
    }
    
    private static TaskImpl.Builder task() {
        return TaskImpl.builder().type("test");
    }
    
    private List<CompletableFuture<TaskResult>> submit(int count, Function<Integer, TaskImpl.Builder> task) {
        List<CompletableFuture<TaskResult>> futures = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            futures.add(engine.submit(task.apply(i).build()));
        }
        return futures;
    }
    
    private static void assertAllSucceed(List<CompletableFuture<TaskResult>> futures, int seconds) throws Exception {
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(seconds, TimeUnit.SECONDS);
        for (CompletableFuture<TaskResult> future : futures) {
            assertTrue(future.get().isSuccess());
        }
    }
    
    /** Runs a task that always fails, and returns the milliseconds between its attempts. */
    private List<Long> delaysUntilFailure(TaskImpl.Builder task) throws Exception {
        List<Long> attempts = Collections.synchronizedList(new ArrayList<>());
        handle(t -> {
            attempts.add(System.nanoTime());
            return FAILURE;
        });
        assertFalse(engine.submit(task.build()).get(10, TimeUnit.SECONDS).isSuccess());
        List<Long> delays = new ArrayList<>();
        for (int i = 1; i < attempts.size(); i++) {
            delays.add(TimeUnit.NANOSECONDS.toMillis(attempts.get(i) - attempts.get(i - 1)));
        }
        return delays;
    }
    
    private static void assertDelays(List<Integer> expected, List<Long> actual) {
        assertEquals(expected.size(), actual.size(), "Delays were " + actual);
        for (int i = 0; i < expected.size(); i++) {
            assertTrue(actual.get(i) >= expected.get(i) && actual.get(i) < expected.get(i) + 500,
                "Expected about " + expected + " but delays were " + actual);
        }
    }
    
    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
    
    private static void await(CountDownLatch latch) {
        try {
            latch.await(15, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
