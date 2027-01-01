package com.enterprise.taskexecution.integration;

import com.enterprise.taskexecution.TaskExecutionEngineFactory;
import com.enterprise.taskexecution.config.TaskExecutionConfig;
import com.enterprise.taskexecution.core.*;
import com.enterprise.taskexecution.dlq.DeadLetterEntry;
import com.enterprise.taskexecution.dlq.DeadLetterQueueStatistics;
import com.enterprise.taskexecution.exception.HandlerNotFoundException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for Dead Letter Queue functionality
 */
class DeadLetterQueueIntegrationTest {
    
    @TempDir
    File tempDir;
    
    private TaskExecutionEngine engine;
    private TaskExecutionConfig config;
    
    @BeforeEach
    void setUp() {
        // Configure engine with DLQ enabled
        config = TaskExecutionConfig.builder()
            .executorConfig(new TaskExecutionConfig.ExecutorConfig(
                4, 8, Duration.ofMinutes(1), 100, Duration.ofSeconds(30)
            ))
            .queueConfig(new TaskExecutionConfig.QueueConfig(
                new File(tempDir, "test-queue.db").getAbsolutePath(),
                true, 1000, Duration.ofMinutes(5)
            ))
            .retryConfig(new TaskExecutionConfig.RetryConfig(
                2, Duration.ofMillis(100), 2.0, Duration.ofMillis(1000), true
            ))
            .dlqConfig(new TaskExecutionConfig.DeadLetterQueueConfig(
                true,
                new File(tempDir, "test-dlq.db").getAbsolutePath(),
                1000,
                true,
                30,
                Duration.ofHours(6)
            ))
            .build();
        
        engine = TaskExecutionEngineFactory.create(config);
        engine.start();
    }
    
    @AfterEach
    void tearDown() throws Exception {
        engine.stop().get(20, TimeUnit.SECONDS);
    }
    
    @Test
    void testTaskMovedToDlqOnHandlerNotFound() throws Exception {
        // Submit task without registering handler
        Task task = TaskImpl.builder()
            .type("unknown-task")
            .payload(new HashMap<>())
            .maxRetries(1)
            .retryDelayMs(50)
            .build();
        
        CompletableFuture<TaskResult> future = engine.submit(task);
        
        // Wait for task to fail
        try {
            TaskResult result = future.get(5, TimeUnit.SECONDS);
            assertFalse(result.isSuccess());
        } catch (ExecutionException e) {
            // Expected - task should fail with HandlerNotFoundException
            assertTrue(e.getCause() instanceof HandlerNotFoundException);
        }
        
        // Check if task is in DLQ
        Optional<DeadLetterEntry> dlqEntry = engine.getDeadLetterEntry(task.getId()).get();
        assertTrue(dlqEntry.isPresent());
        assertEquals(task.getId(), dlqEntry.get().getTaskId());
        assertTrue(dlqEntry.get().getFailureReason().contains("No handler found"));
    }
    
    @Test
    void testTaskMovedToDlqAfterRetriesExhausted() throws Exception {
        // Register failing handler
        engine.registerHandler(new FailingTaskHandler());
        
        // Submit task that will fail
        Map<String, Object> payload = new HashMap<>();
        payload.put("shouldFail", true);
        Task task = TaskImpl.builder()
            .type("failing-task")
            .payload(payload)
            .maxRetries(2)
            .retryDelayMs(50)
            .build();
        
        CompletableFuture<TaskResult> future = engine.submit(task);
        
        // Wait for task to fail after retries
        try {
            TaskResult result = future.get(10, TimeUnit.SECONDS);
            assertFalse(result.isSuccess());
        } catch (ExecutionException e) {
            // Expected - task should fail after retries
            assertTrue(e.getCause() instanceof RuntimeException);
        }
        
        // Wait a bit for DLQ operation to complete
        Thread.sleep(500);
        
        // Check DLQ statistics first
        DeadLetterQueueStatistics stats = engine.getDeadLetterQueueStatistics().get();
        assertTrue(stats.getCurrentSize() > 0, "DLQ should have at least one entry");
        
        // Check if task is in DLQ
        Optional<DeadLetterEntry> dlqEntry = engine.getDeadLetterEntry(task.getId()).get();
        assertTrue(dlqEntry.isPresent(), "Task should be in DLQ");
        assertEquals(task.getId(), dlqEntry.get().getTaskId());
        
        assertTrue(dlqEntry.get().getFailureReason().contains("Retry failed"));
    }
    
    @Test
    void testTaskMovedToDlqOnExecutionException() throws Exception {
        // Register handler that throws exception
        engine.registerHandler(new ExceptionThrowingHandler());
        
        Task task = TaskImpl.builder()
            .type("exception-task")
            .payload(new HashMap<>())
            .maxRetries(1)
            .retryDelayMs(50)
            .build();
        
        CompletableFuture<TaskResult> future = engine.submit(task);
        
        // Wait for task to fail
        TaskResult result = future.get(5, TimeUnit.SECONDS);
        assertFalse(result.isSuccess());
        
        // Check if task is in DLQ
        Optional<DeadLetterEntry> dlqEntry = engine.getDeadLetterEntry(task.getId()).get();
        assertTrue(dlqEntry.isPresent());
        assertTrue(dlqEntry.get().getFailureReason().contains("Task execution failed"));
        assertEquals("RuntimeException", dlqEntry.get().getErrorType());
        assertTrue(dlqEntry.get().getStackTrace().contains("Handler threw exception"));
    }
    
    @Test
    void testGetAllDeadLetterEntries() throws Exception {
        // Register failing handler
        engine.registerHandler(new FailingTaskHandler());
        
        // Submit multiple failing tasks
        Map<String, Object> payload = new HashMap<>();
        payload.put("shouldFail", true);
        
        Task task1 = TaskImpl.builder().type("failing-task").payload(payload).maxRetries(1).retryDelayMs(50).build();
        Task task2 = TaskImpl.builder().type("failing-task").payload(payload).maxRetries(1).retryDelayMs(50).build();
        Task task3 = TaskImpl.builder().type("failing-task").payload(payload).maxRetries(1).retryDelayMs(50).build();
        
        CompletableFuture<TaskResult> future1 = engine.submit(task1);
        CompletableFuture<TaskResult> future2 = engine.submit(task2);
        CompletableFuture<TaskResult> future3 = engine.submit(task3);
        
        // Wait for all tasks to fail
        future1.get(5, TimeUnit.SECONDS);
        future2.get(5, TimeUnit.SECONDS);
        future3.get(5, TimeUnit.SECONDS);
        
        // Get all DLQ entries
        List<DeadLetterEntry> entries = engine.getAllDeadLetterEntries().get();
        assertEquals(3, entries.size());
        
        // Verify all tasks are in DLQ
        assertTrue(entries.stream().anyMatch(e -> e.getTaskId().equals(task1.getId())));
        assertTrue(entries.stream().anyMatch(e -> e.getTaskId().equals(task2.getId())));
        assertTrue(entries.stream().anyMatch(e -> e.getTaskId().equals(task3.getId())));
    }
    
    @Test
    void testGetDeadLetterEntriesWithPagination() throws Exception {
        // Register failing handler
        engine.registerHandler(new FailingTaskHandler());
        
        // Submit multiple failing tasks
        Map<String, Object> payload = new HashMap<>();
        payload.put("shouldFail", true);
        
        for (int i = 0; i < 5; i++) {
            Task task = TaskImpl.builder()
                .type("failing-task")
                .payload(payload)
                .maxRetries(1)
                .retryDelayMs(50)
                .build();
            engine.submit(task).get(5, TimeUnit.SECONDS);
        }
        
        // Test pagination
        List<DeadLetterEntry> page1 = engine.getDeadLetterEntries(0, 2).get();
        List<DeadLetterEntry> page2 = engine.getDeadLetterEntries(2, 2).get();
        List<DeadLetterEntry> page3 = engine.getDeadLetterEntries(4, 2).get();
        
        assertEquals(2, page1.size());
        assertEquals(2, page2.size());
        assertEquals(1, page3.size());
    }
    
    @Test
    void testRemoveFromDeadLetterQueue() throws Exception {
        // Register failing handler
        engine.registerHandler(new FailingTaskHandler());
        
        Map<String, Object> payload = new HashMap<>();
        payload.put("shouldFail", true);
        Task task = TaskImpl.builder()
            .type("failing-task")
            .payload(payload)
            .maxRetries(1)
            .retryDelayMs(50)
            .build();
        
        CompletableFuture<TaskResult> future = engine.submit(task);
        future.get(5, TimeUnit.SECONDS);
        
        // Verify task is in DLQ
        Optional<DeadLetterEntry> dlqEntry = engine.getDeadLetterEntry(task.getId()).get();
        assertTrue(dlqEntry.isPresent());
        
        // Remove from DLQ
        boolean removed = engine.removeFromDeadLetterQueue(task.getId()).get();
        assertTrue(removed);
        
        // Verify task is no longer in DLQ
        Optional<DeadLetterEntry> dlqEntryAfter = engine.getDeadLetterEntry(task.getId()).get();
        assertFalse(dlqEntryAfter.isPresent());
    }
    
    @Test
    void testClearDeadLetterQueue() throws Exception {
        // Register failing handler
        engine.registerHandler(new FailingTaskHandler());
        
        Map<String, Object> payload = new HashMap<>();
        payload.put("shouldFail", true);
        
        // Submit multiple failing tasks
        for (int i = 0; i < 3; i++) {
            Task task = TaskImpl.builder()
                .type("failing-task")
                .payload(payload)
                .maxRetries(1)
                .retryDelayMs(50)
                .build();
            engine.submit(task).get(5, TimeUnit.SECONDS);
        }
        
        // Verify tasks are in DLQ
        List<DeadLetterEntry> entries = engine.getAllDeadLetterEntries().get();
        assertEquals(3, entries.size());
        
        // Clear DLQ
        int cleared = engine.clearDeadLetterQueue().get();
        assertEquals(3, cleared);
        
        // Verify DLQ is empty
        List<DeadLetterEntry> entriesAfter = engine.getAllDeadLetterEntries().get();
        assertEquals(0, entriesAfter.size());
    }
    
    @Test
    void testGetDeadLetterQueueStatistics() throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put("shouldFail", true);
        
        engine.registerHandler(new FailingTaskHandler("email-task"));
        engine.registerHandler(new FailingTaskHandler("report-task"));
        
        // Submit tasks with different types
        Task task1 = TaskImpl.builder().type("email-task").payload(payload).maxRetries(1).retryDelayMs(50).build();
        Task task2 = TaskImpl.builder().type("email-task").payload(payload).maxRetries(1).retryDelayMs(50).build();
        Task task3 = TaskImpl.builder().type("report-task").payload(payload).maxRetries(1).retryDelayMs(50).build();
        
        engine.submit(task1).get(5, TimeUnit.SECONDS);
        engine.submit(task2).get(5, TimeUnit.SECONDS);
        engine.submit(task3).get(5, TimeUnit.SECONDS);
        
        // Get statistics
        DeadLetterQueueStatistics stats = engine.getDeadLetterQueueStatistics().get();
        
        assertEquals(3, stats.getCurrentSize());
        assertEquals(3, stats.getTotalAdded());
        assertEquals(0, stats.getTotalRemoved());
        
        Map<String, Integer> taskTypeCounts = stats.getTaskTypeCounts();
        assertEquals(2, taskTypeCounts.get("email-task"));
        assertEquals(1, taskTypeCounts.get("report-task"));
    }
    
    @Test
    void testRetryFromDeadLetterQueue() throws Exception {
        // Register failing handler first
        engine.registerHandler(new FailingTaskHandler());
        
        Map<String, Object> payload = new HashMap<>();
        payload.put("shouldFail", true);
        Task task = TaskImpl.builder()
            .type("failing-task")
            .payload(payload)
            .maxRetries(1)
            .retryDelayMs(50)
            .build();
        
        CompletableFuture<TaskResult> future = engine.submit(task);
        future.get(5, TimeUnit.SECONDS);
        
        // Verify task is in DLQ
        Optional<DeadLetterEntry> dlqEntry = engine.getDeadLetterEntry(task.getId()).get();
        assertTrue(dlqEntry.isPresent());
        
        // Register successful handler
        engine.registerHandler(new TestTaskHandler());
        
        // Retry from DLQ
        CompletableFuture<TaskResult> retryFuture = engine.retryFromDeadLetterQueue(task.getId());
        TaskResult retryResult = retryFuture.get(5, TimeUnit.SECONDS);
        
        assertTrue(retryResult.isSuccess());
        
        // Verify task is no longer in DLQ
        Optional<DeadLetterEntry> dlqEntryAfter = engine.getDeadLetterEntry(task.getId()).get();
        assertFalse(dlqEntryAfter.isPresent());
    }
    
    @Test
    void testRetryFromDeadLetterQueueWithNonExistentTask() {
        UUID nonExistentId = UUID.randomUUID();
        
        CompletableFuture<TaskResult> future = engine.retryFromDeadLetterQueue(nonExistentId);
        
        assertThrows(Exception.class, () -> {
            try {
                future.get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                if (e.getCause() instanceof IllegalArgumentException) {
                    throw (IllegalArgumentException) e.getCause();
                }
                throw e;
            }
        });
    }
    
    @Test
    void testHandlerRunsOncePerRetryBeforeDlq() throws Exception {
        CountingHandler handler = new CountingHandler(Integer.MAX_VALUE);
        engine.registerHandler(handler);
        Task task = TaskImpl.builder().type("counting-task").maxRetries(3).retryDelayMs(20).build();
        
        assertFalse(engine.submit(task).get(5, TimeUnit.SECONDS).isSuccess());
        
        assertEquals(4, handler.attempts.get(), "First attempt plus three retries");
        assertEquals(3, engine.getDeadLetterEntry(task.getId()).get().orElseThrow().getRetryCount());
    }
    
    @Test
    void testTaskThatSucceedsOnLastRetryIsNotInDlq() throws Exception {
        CountingHandler handler = new CountingHandler(4);
        engine.registerHandler(handler);
        Task task = TaskImpl.builder().type("counting-task").maxRetries(3).retryDelayMs(20).build();
        
        assertTrue(engine.submit(task).get(5, TimeUnit.SECONDS).isSuccess());
        
        assertEquals(4, handler.attempts.get());
        assertEquals(TaskStatus.COMPLETED, engine.getTaskStatus(task.getId()).get());
        assertTrue(engine.getAllDeadLetterEntries().get().isEmpty());
    }
    
    @Test
    void testCancelledTaskIsNotRetriedOrDeadLettered() throws Exception {
        CountingHandler handler = new CountingHandler(Integer.MAX_VALUE);
        engine.registerHandler(handler);
        Task task = TaskImpl.builder().type("counting-task").maxRetries(3).retryDelayMs(500).build();
        engine.submit(task);
        for (int i = 0; i < 100 && engine.getTasksByStatus(TaskStatus.RETRYING).get().isEmpty(); i++) {
            Thread.sleep(20);
        }
        
        assertTrue(engine.cancel(task.getId()).get());
        Thread.sleep(800);
        
        assertEquals(1, handler.attempts.get());
        assertEquals(TaskStatus.CANCELLED, engine.getTaskStatus(task.getId()).get());
        assertTrue(engine.getAllDeadLetterEntries().get().isEmpty());
    }
    
    @Test
    void testDlqSurvivesEngineRestart() throws Exception {
        Task task = TaskImpl.builder().type("unknown-task").build();
        assertThrows(ExecutionException.class, () -> engine.submit(task).get(5, TimeUnit.SECONDS));
        
        engine.stop().get(20, TimeUnit.SECONDS);
        engine = TaskExecutionEngineFactory.create(config);
        engine.start();
        
        assertTrue(engine.getDeadLetterEntry(task.getId()).get().isPresent());
    }
    
    @Test
    void testRetryOnStoppedEngineKeepsDlqEntry() throws Exception {
        Task task = TaskImpl.builder().type("unknown-task").build();
        assertThrows(ExecutionException.class, () -> engine.submit(task).get(5, TimeUnit.SECONDS));
        DeadLetterEntry before = engine.getDeadLetterEntry(task.getId()).get().orElseThrow();
        engine.stop().get(20, TimeUnit.SECONDS);
        engine = TaskExecutionEngineFactory.create(config); // not started
        
        assertThrows(ExecutionException.class, () -> engine.retryFromDeadLetterQueue(task.getId()).get());
        
        DeadLetterEntry after = engine.getDeadLetterEntry(task.getId()).get().orElseThrow();
        assertEquals("HandlerNotFoundException", after.getErrorType());
        assertEquals(before.getAddedToDlqTime(), after.getAddedToDlqTime());
        engine.start(); // so tearDown can stop it
    }
    
    @Test
    void testTaskWaitingForThreadAtStopRunsAfterRestart() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        TaskHandler blocking = new TaskHandler() {
            @Override
            public CompletableFuture<TaskResult> handle(Task task) {
                try {
                    release.await(15, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return CompletableFuture.completedFuture(TaskResult.success(Map.of(), 1));
            }
            
            @Override
            public String getSupportedTaskType() {
                return "blocking-task";
            }
        };
        CountingHandler counting = new CountingHandler(1);
        engine.registerHandler(blocking);
        engine.registerHandler(counting);
        
        // Each running task holds two of the four pool threads
        engine.submit(TaskImpl.builder().type("blocking-task").priority(1).build());
        engine.submit(TaskImpl.builder().type("blocking-task").priority(1).build());
        Task waiting = TaskImpl.builder().type("counting-task").maxRetries(0).build();
        engine.submit(waiting);
        for (int i = 0; i < 100 && engine.getTasksByStatus(TaskStatus.RUNNING).get().size() < 3; i++) {
            Thread.sleep(20);
        }
        
        CompletableFuture<Void> stopped = engine.stop();
        Thread.sleep(1000); // let stop() close the pool before the threads free up
        release.countDown();
        stopped.get(20, TimeUnit.SECONDS);
        assertEquals(0, counting.attempts.get());
        
        engine = TaskExecutionEngineFactory.create(config);
        engine.registerHandler(counting);
        engine.start();
        for (int i = 0; i < 100 && counting.attempts.get() == 0; i++) {
            Thread.sleep(50);
        }
        assertEquals(1, counting.attempts.get());
        assertTrue(engine.getAllDeadLetterEntries().get().isEmpty());
    }
    
    @Test
    void testHandlerRejectionDuringStopIsNotRunAgain() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        TaskHandler rejecting = new TaskHandler() {
            @Override
            public CompletableFuture<TaskResult> handle(Task task) {
                attempts.incrementAndGet();
                try {
                    release.await(15, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return CompletableFuture.completedFuture(TaskResult.failure(
                    "Downstream is full", new RejectedExecutionException("downstream"), false, 1));
            }
            
            @Override
            public String getSupportedTaskType() {
                return "rejecting-task";
            }
        };
        engine.registerHandler(rejecting);
        Task task = TaskImpl.builder().type("rejecting-task").build();
        engine.submit(task);
        for (int i = 0; i < 100 && attempts.get() == 0; i++) {
            Thread.sleep(20);
        }
        
        CompletableFuture<Void> stopped = engine.stop();
        for (int i = 0; i < 100 && engine.isRunning(); i++) {
            Thread.sleep(20);
        }
        release.countDown();
        stopped.get(20, TimeUnit.SECONDS);
        
        engine = TaskExecutionEngineFactory.create(config);
        engine.registerHandler(rejecting);
        engine.start();
        Thread.sleep(500);
        assertEquals(1, attempts.get());
        assertEquals("RejectedExecutionException",
            engine.getDeadLetterEntry(task.getId()).get().orElseThrow().getErrorType());
    }
    
    // Test handlers
    
    private static class FailingTaskHandler implements TaskHandler {
        private final String taskType;
        
        FailingTaskHandler() {
            this("failing-task");
        }
        
        FailingTaskHandler(String taskType) {
            this.taskType = taskType;
        }
        
        @Override
        public CompletableFuture<TaskResult> handle(Task task) {
            Map<String, Object> payload = task.getPayload();
            boolean shouldFail = (Boolean) payload.getOrDefault("shouldFail", false);
            
            if (shouldFail) {
                return CompletableFuture.completedFuture(
                    TaskResult.failure("Task failed as requested", null, true, 100)
                );
            }
            
            return CompletableFuture.completedFuture(TaskResult.success(Map.of("message", "Task completed"), 100));
        }
        
        @Override
        public String getSupportedTaskType() {
            return taskType;
        }
    }
    
    private static class ExceptionThrowingHandler implements TaskHandler {
        @Override
        public CompletableFuture<TaskResult> handle(Task task) {
            throw new RuntimeException("Handler threw exception");
        }
        
        @Override
        public String getSupportedTaskType() {
            return "exception-task";
        }
    }
    
    private static class TestTaskHandler implements TaskHandler {
        @Override
        public CompletableFuture<TaskResult> handle(Task task) {
            return CompletableFuture.completedFuture(TaskResult.success(Map.of("message", "Task completed successfully"), 100));
        }
        
        @Override
        public String getSupportedTaskType() {
            return "failing-task";
        }
    }
    
    /** Fails until it has been called {@code succeedOnAttempt} times. */
    private static class CountingHandler implements TaskHandler {
        private final AtomicInteger attempts = new AtomicInteger();
        private final int succeedOnAttempt;
        
        CountingHandler(int succeedOnAttempt) {
            this.succeedOnAttempt = succeedOnAttempt;
        }
        
        @Override
        public CompletableFuture<TaskResult> handle(Task task) {
            return CompletableFuture.completedFuture(attempts.incrementAndGet() >= succeedOnAttempt
                ? TaskResult.success(Map.of(), 1)
                : TaskResult.failure("Not yet", null, true, 1));
        }
        
        @Override
        public String getSupportedTaskType() {
            return "counting-task";
        }
    }
}
