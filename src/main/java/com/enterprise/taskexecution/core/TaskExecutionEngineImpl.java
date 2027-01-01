package com.enterprise.taskexecution.core;

import com.enterprise.taskexecution.config.TaskExecutionConfig;
import com.enterprise.taskexecution.dlq.DeadLetterEntry;
import com.enterprise.taskexecution.dlq.DeadLetterQueue;
import com.enterprise.taskexecution.dlq.DeadLetterQueueStatistics;
import com.enterprise.taskexecution.dlq.MapDBDeadLetterQueue;
import com.enterprise.taskexecution.exception.HandlerNotFoundException;
import com.enterprise.taskexecution.exception.TaskNotFoundException;
import com.enterprise.taskexecution.queue.PersistentTaskQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Main implementation of the TaskExecutionEngine
 */
public class TaskExecutionEngineImpl implements TaskExecutionEngine {
    
    private static final Logger logger = LoggerFactory.getLogger(TaskExecutionEngineImpl.class);
    
    private final PersistentTaskQueue queue;
    private final AsyncTaskExecutor executor;
    private final DeadLetterQueue deadLetterQueue;
    private final Map<String, TaskHandler> handlers = new ConcurrentHashMap<>();
    private final Map<UUID, CompletableFuture<TaskResult>> runningTasks = new ConcurrentHashMap<>();
    private final Map<UUID, TaskStatus> finalStatuses = new ConcurrentHashMap<>();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong totalTasksSubmitted = new AtomicLong(0);
    private final Instant startedAt;
    private final TaskExecutionConfig.RetryConfig retryConfig;
    private final Duration dlqCleanupInterval;
    private final TaskExecutionConfig.QueueConfig queueConfig;
    private final AtomicBoolean dispatchRequested = new AtomicBoolean(false);
    
    private ScheduledExecutorService scheduler;
    // Its own thread, because working through a backlog must not hold up the scheduler
    private volatile ScheduledExecutorService dispatcher;
    private ScheduledFuture<?> queueProcessor;
    private ScheduledFuture<?> scheduledTaskProcessor;
    
    public TaskExecutionEngineImpl(PersistentTaskQueue queue, AsyncTaskExecutor executor, DeadLetterQueue deadLetterQueue) {
        this(queue, executor, deadLetterQueue, TaskExecutionConfig.builder().build());
    }
    
    /**
     * @param config its retry and cleanup settings apply. The other parts of the engine
     *               are passed in ready to use, so their settings in it do not.
     */
    public TaskExecutionEngineImpl(PersistentTaskQueue queue, AsyncTaskExecutor executor,
                                   DeadLetterQueue deadLetterQueue, TaskExecutionConfig config) {
        this.queue = queue;
        this.executor = executor;
        this.deadLetterQueue = deadLetterQueue;
        this.startedAt = Instant.now();
        this.retryConfig = config.getRetryConfig();
        this.dlqCleanupInterval = config.getDlqConfig().getCleanupInterval();
        this.queueConfig = config.getQueueConfig();
        executor.setThreadFreeListener(this::requestDispatch);
    }
    
    @Override
    public CompletableFuture<TaskResult> submit(Task task) {
        if (!running.get()) {
            throw new IllegalStateException("TaskExecutionEngine is not running");
        }
        
        totalTasksSubmitted.incrementAndGet();
        logger.debug("Submitting task {} of type {}", task.getId(), task.getType());
        
        return enqueue(task);
    }
    
    @Override
    public CompletableFuture<Void> schedule(Task task) {
        if (!running.get()) {
            throw new IllegalStateException("TaskExecutionEngine is not running");
        }
        
        totalTasksSubmitted.incrementAndGet();
        logger.debug("Scheduling task {} of type {} for {}", 
                    task.getId(), task.getType(), task.getScheduledFor());
        
        CompletableFuture<Void> future = new CompletableFuture<>();
        CompletableFuture<TaskResult> resultFuture = enqueue(task);
        
        resultFuture.whenComplete((result, throwable) -> {
            if (throwable != null) {
                future.completeExceptionally(throwable);
            } else {
                future.complete(null);
            }
        });
        
        return future;
    }
    
    /**
     * Register the task's future before queueing it, so that the queue processor
     * can never pick up a task whose future does not exist yet.
     */
    private CompletableFuture<TaskResult> enqueue(Task submitted) {
        // Settle the retry settings now, so that they are stored with the task
        Task task = submitted instanceof TaskImpl impl
            ? impl.withRetryDefaults(retryConfig.getMaxRetries(), retryConfig.getBaseDelay().toMillis())
            : submitted;
        CompletableFuture<TaskResult> future = new CompletableFuture<>();
        TaskStatus previousStatus = finalStatuses.remove(task.getId());
        runningTasks.put(task.getId(), future);
        try {
            queue.enqueue(task);
        } catch (RuntimeException e) {
            runningTasks.remove(task.getId(), future);
            if (previousStatus != null) {
                finalStatuses.put(task.getId(), previousStatus);
            }
            throw e;
        }
        requestDispatch();
        return future;
    }
    
    @Override
    public CompletableFuture<Boolean> cancel(UUID taskId) {
        logger.debug("Cancelling task {}", taskId);
        
        CompletableFuture<TaskResult> runningTask = runningTasks.get(taskId);
        if (runningTask != null) {
            runningTask.cancel(true);
            runningTasks.remove(taskId);
        }
        
        boolean removed = queue.removeTask(taskId);
        if (removed) {
            queue.updateTaskStatus(taskId, TaskStatus.CANCELLED);
            finalStatuses.put(taskId, TaskStatus.CANCELLED);
        }
        
        return CompletableFuture.completedFuture(removed);
    }
    
    @Override
    public CompletableFuture<TaskStatus> getTaskStatus(UUID taskId) {
        return CompletableFuture.supplyAsync(() -> {
            // If currently running
            if (runningTasks.containsKey(taskId)) {
                return TaskStatus.RUNNING;
            }
            // Terminal status if known
            TaskStatus terminal = finalStatuses.get(taskId);
            if (terminal != null) {
                return terminal;
            }
            Optional<Task> task = queue.getTaskById(taskId);
            if (task.isEmpty()) {
                // If not found in storage, but we have a terminal state recorded already handled above
                throw new RuntimeException(new TaskNotFoundException(taskId));
            }
            
            
            // Get status from queue
            List<Task> pendingTasks = queue.getTasksByStatus(TaskStatus.PENDING);
            List<Task> runningTasks = queue.getTasksByStatus(TaskStatus.RUNNING);
            List<Task> completedTasks = queue.getTasksByStatus(TaskStatus.COMPLETED);
            List<Task> failedTasks = queue.getTasksByStatus(TaskStatus.FAILED);
            List<Task> cancelledTasks = queue.getTasksByStatus(TaskStatus.CANCELLED);
            
            if (pendingTasks.stream().anyMatch(t -> t.getId().equals(taskId))) {
                return TaskStatus.PENDING;
            }
            if (runningTasks.stream().anyMatch(t -> t.getId().equals(taskId))) {
                return TaskStatus.RUNNING;
            }
            if (completedTasks.stream().anyMatch(t -> t.getId().equals(taskId))) {
                return TaskStatus.COMPLETED;
            }
            if (failedTasks.stream().anyMatch(t -> t.getId().equals(taskId))) {
                return TaskStatus.FAILED;
            }
            if (cancelledTasks.stream().anyMatch(t -> t.getId().equals(taskId))) {
                return TaskStatus.CANCELLED;
            }
            
            return TaskStatus.PENDING; // Default
        });
    }
    
    @Override
    public CompletableFuture<List<Task>> getTasksByStatus(TaskStatus status) {
        return CompletableFuture.completedFuture(queue.getTasksByStatus(status));
    }
    
    @Override
    public void registerHandler(TaskHandler handler) {
        String taskType = handler.getSupportedTaskType();
        handlers.put(taskType, handler);
        logger.info("Registered handler for task type: {}", taskType);
    }
    
    @Override
    public void unregisterHandler(String taskType) {
        TaskHandler removed = handlers.remove(taskType);
        if (removed != null) {
            logger.info("Unregistered handler for task type: {}", taskType);
        }
    }
    
    @Override
    public void start() {
        if (running.compareAndSet(false, true)) {
            logger.info("Starting TaskExecutionEngine...");
            
            // Start scheduler
            scheduler = Executors.newScheduledThreadPool(2, r -> {
                Thread t = new Thread(r, "task-scheduler");
                t.setDaemon(false);
                return t;
            });
            
            // Start queue processor. New tasks and freed threads trigger it right away,
            // so this only picks up what they missed
            dispatcher = Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "task-dispatcher"));
            queueProcessor = dispatcher.scheduleWithFixedDelay(
                this::processQueue, 0, 100, TimeUnit.MILLISECONDS);
            
            // Start scheduled task processor
            scheduledTaskProcessor = scheduler.scheduleWithFixedDelay(
                this::processScheduledTasks, 0, 1000, TimeUnit.MILLISECONDS);
            
            if (deadLetterQueue != null) {
                scheduleCleanup(this::cleanUpDeadLetterQueue, dlqCleanupInterval);
            }
            if (!queueConfig.getFinishedTaskRetention().isZero()) {
                scheduleCleanup(this::cleanUpFinishedTasks, queueConfig.getCleanupInterval());
            }
            
            logger.info("TaskExecutionEngine started successfully");
        }
    }
    
    @Override
    public CompletableFuture<Void> stop() {
        return CompletableFuture.runAsync(() -> {
            if (running.compareAndSet(true, false)) {
                logger.info("Stopping TaskExecutionEngine...");
                
                // Stop schedulers
                if (queueProcessor != null) {
                    queueProcessor.cancel(false);
                }
                if (scheduledTaskProcessor != null) {
                    scheduledTaskProcessor.cancel(false);
                }
                
                // Shutdown scheduler and dispatcher
                for (ScheduledExecutorService service : Arrays.asList(scheduler, dispatcher)) {
                    if (service == null) {
                        continue;
                    }
                    service.shutdown();
                    try {
                        if (!service.awaitTermination(10, TimeUnit.SECONDS)) {
                            service.shutdownNow();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                
                // Cancel all running tasks
                runningTasks.values().forEach(future -> future.cancel(true));
                runningTasks.clear();
                
                // Shutdown executor
                executor.shutdown().join();
                
                // Close queue and DLQ, releasing their database files
                queue.close();
                if (deadLetterQueue != null) {
                    deadLetterQueue.close();
                }
                
                logger.info("TaskExecutionEngine stopped successfully");
            }
        });
    }
    
    @Override
    public boolean isRunning() {
        return running.get();
    }
    
    @Override
    public EngineStatistics getStatistics() {
        AsyncTaskExecutor.ExecutorStatistics executorStats = executor.getStatistics();
        
        return new EngineStatistics() {
            @Override
            public long getTotalTasksSubmitted() {
                return totalTasksSubmitted.get();
            }
            
            @Override
            public long getTotalTasksCompleted() {
                return executorStats.getTotalTasksCompleted();
            }
            
            @Override
            public long getTotalTasksFailed() {
                return executorStats.getTotalTasksFailed();
            }
            
            @Override
            public long getTasksRunning() {
                return queue.getTasksByStatus(TaskStatus.RUNNING).size();
            }
            
            @Override
            public long getTasksPending() {
                return queue.getTasksByStatus(TaskStatus.PENDING).size();
            }
            
            @Override
            public double getAverageExecutionTimeMs() {
                return executorStats.getAverageExecutionTimeMs();
            }
            
            @Override
            public long getUptimeMs() {
                return Instant.now().toEpochMilli() - startedAt.toEpochMilli();
            }
            
            @Override
            public Instant getStartedAt() {
                return startedAt;
            }
            
            @Override
            public Map<TaskStatus, Long> getTaskCountsByStatus() {
                Map<TaskStatus, Long> counts = new HashMap<>();
                for (TaskStatus status : TaskStatus.values()) {
                    counts.put(status, (long) queue.getTasksByStatus(status).size());
                }
                return counts;
            }
            
            @Override
            public Map<String, Long> getTaskCountsByType() {
                Map<String, Long> counts = new HashMap<>();
                handlers.keySet().forEach(type -> {
                    long count = queue.getTasksByStatus(TaskStatus.PENDING).stream()
                        .filter(task -> task.getType().equals(type))
                        .count();
                    counts.put(type, count);
                });
                return counts;
            }
            
            @Override
            public int getQueueSize() {
                return queue.size();
            }
            
            @Override
            public int getActiveThreadCount() {
                return executorStats.getActiveThreadCount();
            }
        };
    }
    
    /**
     * Run processQueue soon on the dispatcher thread, unless that is already about to happen
     */
    private void requestDispatch() {
        ScheduledExecutorService dispatcher = this.dispatcher; // null while start() is under way
        if (running.get() && dispatcher != null && dispatchRequested.compareAndSet(false, true)) {
            try {
                dispatcher.execute(this::processQueue);
            } catch (RejectedExecutionException e) {
                logger.debug("Not dispatching, the engine is stopping");
            }
        }
    }
    
    /**
     * Start queued tasks while there are threads to run them. The rest stays in the
     * persistent queue, where priorities apply and the thread pool cannot reject it.
     */
    private void processQueue() {
        dispatchRequested.set(false);
        try {
            while (running.get() && executor.hasFreeThread()) {
                Optional<Task> task = queue.dequeue();
                if (task.isEmpty() || !processTask(task.get())) {
                    return;
                }
            }
        } catch (Exception e) {
            logger.error("Error processing queue", e);
        }
    }
    
    private void processScheduledTasks() {
        try {
            if (queue.promoteDueTasks(Instant.now()) > 0) {
                requestDispatch();
            }
        } catch (Exception e) {
            logger.error("Error processing scheduled tasks", e);
        }
    }
    
    /**
     * The first run is immediate, so that it also happens in applications that restart
     * more often than the interval. No interval, or zero, means no cleanup.
     */
    private void scheduleCleanup(Runnable cleanup, Duration interval) {
        if (interval != null && !interval.isZero()) {
            scheduler.scheduleWithFixedDelay(cleanup, 0, Math.max(1, interval.toMillis()), TimeUnit.MILLISECONDS);
        }
    }
    
    private void cleanUpFinishedTasks() {
        try {
            queue.removeFinishedTasks(queueConfig.getFinishedTaskRetention()).forEach(finalStatuses::remove);
        } catch (Exception e) {
            logger.error("Error cleaning up finished tasks", e);
        }
    }
    
    private void cleanUpDeadLetterQueue() {
        try {
            deadLetterQueue.cleanupOldEntries();
        } catch (Exception e) {
            logger.error("Error cleaning up dead letter queue", e);
        }
    }
    
    /**
     * @return false if the thread pool had no room and the task went back to the queue
     */
    private boolean processTask(Task task) {
        if (isCancelled(task)) {
            return true;
        }
        // Tasks recovered from a previous run have no caller waiting, so give them a future
        CompletableFuture<TaskResult> future =
            runningTasks.computeIfAbsent(task.getId(), id -> new CompletableFuture<>());
        TaskHandler handler = handlers.get(task.getType());
        if (handler == null) {
            logger.error("No handler found for task type: {}", task.getType());
            HandlerNotFoundException exception = new HandlerNotFoundException(task.getType());
            deadLetter(task, "No handler found for task type: " + task.getType(), exception);
            finish(task, TaskStatus.FAILED, () -> future.completeExceptionally(exception));
            return true;
        }
        
        return runAttempt(task, handler, future);
    }
    
    /**
     * Run the handler once. {@code task.getRetryCount()} is the number of retries
     * used so far, including this attempt.
     * 
     * @return false if the thread pool had no room and the task went back to the queue
     */
    private boolean runAttempt(Task task, TaskHandler handler, CompletableFuture<TaskResult> future) {
        CompletableFuture<TaskResult> execution;
        try {
            execution = executor.execute(task, handler);
        } catch (RejectedExecutionException e) {
            if (running.get()) {
                requeue(task.getId());
                return false;
            }
            execution = CompletableFuture.failedFuture(e);
        }
        execution.whenComplete((result, throwable) -> onAttemptFinished(task, future, result, throwable));
        return true;
    }
    
    private void onAttemptFinished(Task task, CompletableFuture<TaskResult> future,
                                   TaskResult result, Throwable throwable) {
        if (isCancelled(task)) {
            runningTasks.remove(task.getId(), future);
            return;
        }
        Throwable error = throwable != null ? throwable : result.getException();
        if (!running.get() && error instanceof AsyncTaskExecutor.PoolRejectedException) {
            // The pool closed before the handler ran. Keep the stored status so that a restart runs the task.
            runningTasks.remove(task.getId(), future);
            return;
        }
        if (throwable != null) {
            deadLetter(task, "Task execution failed: " + throwable.getMessage(), throwable);
            finish(task, TaskStatus.FAILED, () -> future.completeExceptionally(throwable));
        } else if (result.isSuccess()) {
            finish(task, TaskStatus.COMPLETED, () -> future.complete(result));
        } else if (result.shouldRetry() && task.getRetryCount() < task.getMaxRetries()) {
            scheduleRetry(task, result);
        } else {
            String reason = task.getRetryCount() > 0
                ? "Retry failed: " + result.getErrorMessage()
                : "Task failed after 0 retries: " + result.getErrorMessage();
            deadLetter(task, reason, result.getException());
            finish(task, TaskStatus.FAILED, () -> future.complete(result));
        }
    }
    
    private void scheduleRetry(Task task, TaskResult result) {
        Duration delay = retryDelay(task, result);
        logger.debug("Retrying task {} in {}ms", task.getId(), delay.toMillis());
        queue.markRetrying(task.withRetryCount(task.getRetryCount() + 1));
        CompletableFuture.delayedExecutor(delay.toMillis(), TimeUnit.MILLISECONDS).execute(() -> {
            requeue(task.getId());
            requestDispatch();
        });
    }
    
    /**
     * Put a task back in line, trying again each second for as long as storage fails
     */
    private void requeue(UUID taskId) {
        if (!running.get()) {
            return; // stored as unfinished, so a restart runs it
        }
        try {
            queue.requeue(taskId);
        } catch (RuntimeException e) {
            logger.error("Failed to queue task {} again, trying again in a second", taskId, e);
            CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS).execute(() -> requeue(taskId));
        }
    }
    
    /**
     * The task's own retry delay, growing with each retry as the retry configuration says.
     * The configured maximum limits that growth, but never shortens the task's own delay.
     */
    private Duration retryDelay(Task task, TaskResult result) {
        Duration baseDelay = Duration.ofMillis(task.getRetryDelayMs());
        Duration maxDelay = retryConfig.getMaxDelay();
        return RetryPolicy.builder()
            .baseDelay(baseDelay)
            .backoffMultiplier(retryConfig.getBackoffMultiplier())
            .maxDelay(maxDelay.compareTo(baseDelay) > 0 ? maxDelay : baseDelay)
            .enableJitter(retryConfig.isEnableJitter())
            .build()
            .getRetryDelay(task, result, task.getRetryCount());
    }
    
    private boolean isCancelled(Task task) {
        return finalStatuses.get(task.getId()) == TaskStatus.CANCELLED;
    }
    
    private void deadLetter(Task task, String reason, Throwable error) {
        if (deadLetterQueue != null) {
            deadLetterQueue.addToDeadLetterQueue(task, reason, Instant.now(), error);
        }
    }
    
    /**
     * Record a terminal status, then complete the caller's future. The future comes
     * last so that a caller waiting on it sees the final status and the DLQ entry.
     */
    private void finish(Task task, TaskStatus status, Runnable completeFuture) {
        try {
            finalStatuses.put(task.getId(), status);
            queue.updateTaskStatus(task.getId(), status);
        } finally {
            runningTasks.remove(task.getId());
            completeFuture.run();
        }
    }
    
    // Dead Letter Queue Management Methods
    
    @Override
    public CompletableFuture<Optional<DeadLetterEntry>> getDeadLetterEntry(UUID taskId) {
        return CompletableFuture.supplyAsync(() -> {
            if (deadLetterQueue == null) {
                return Optional.empty();
            }
            return deadLetterQueue.getDeadLetterEntry(taskId);
        });
    }
    
    @Override
    public CompletableFuture<List<DeadLetterEntry>> getAllDeadLetterEntries() {
        return CompletableFuture.supplyAsync(() -> {
            if (deadLetterQueue == null) {
                return List.of();
            }
            return deadLetterQueue.getAllDeadLetterEntries();
        });
    }
    
    @Override
    public CompletableFuture<List<DeadLetterEntry>> getDeadLetterEntries(int offset, int limit) {
        return CompletableFuture.supplyAsync(() -> {
            if (deadLetterQueue == null) {
                return List.of();
            }
            return deadLetterQueue.getDeadLetterEntries(offset, limit);
        });
    }
    
    @Override
    public CompletableFuture<Boolean> removeFromDeadLetterQueue(UUID taskId) {
        return CompletableFuture.supplyAsync(() -> {
            if (deadLetterQueue == null) {
                return false;
            }
            return deadLetterQueue.removeFromDeadLetterQueue(taskId);
        });
    }
    
    @Override
    public CompletableFuture<Integer> clearDeadLetterQueue() {
        return CompletableFuture.supplyAsync(() -> {
            if (deadLetterQueue == null) {
                return 0;
            }
            return deadLetterQueue.clearDeadLetterQueue();
        });
    }
    
    @Override
    public CompletableFuture<DeadLetterQueueStatistics> getDeadLetterQueueStatistics() {
        return CompletableFuture.supplyAsync(() -> {
            if (deadLetterQueue == null) {
                return new DeadLetterQueueStatistics(0, 0, 0, null, null, Map.of(), Map.of());
            }
            return deadLetterQueue.getStatistics();
        });
    }
    
    @Override
    public CompletableFuture<TaskResult> retryFromDeadLetterQueue(UUID taskId) {
        return CompletableFuture.supplyAsync(() -> {
            if (deadLetterQueue == null) {
                throw new IllegalStateException("Dead Letter Queue is not enabled");
            }
            if (!running.get()) {
                throw new IllegalStateException("TaskExecutionEngine is not running");
            }
            
            Optional<DeadLetterEntry> entry = deadLetterQueue.getDeadLetterEntry(taskId);
            if (entry.isEmpty()) {
                throw new IllegalArgumentException("Task not found in Dead Letter Queue: " + taskId);
            }
            
            DeadLetterEntry dlqEntry = entry.get();
            Task originalTask = dlqEntry.getOriginalTask();
            
            // Create a new task with reset retry count
            Task retryTask = originalTask.withRetryCount(0);
            
            // Remove from DLQ
            deadLetterQueue.removeFromDeadLetterQueue(taskId);
            
            // Submit for retry, putting the entry back if the engine does not accept it
            CompletableFuture<TaskResult> future;
            try {
                future = submit(retryTask);
            } catch (RuntimeException e) {
                deadLetterQueue.addToDeadLetterQueue(originalTask, dlqEntry.getFailureReason(),
                    dlqEntry.getLastAttemptTime());
                throw e;
            }
            
            try {
                return future.get();
            } catch (Exception e) {
                throw new RuntimeException("Failed to retry task from DLQ", e);
            }
        });
    }
}