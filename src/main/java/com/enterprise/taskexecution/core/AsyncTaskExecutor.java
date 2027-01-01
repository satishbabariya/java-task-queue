package com.enterprise.taskexecution.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Async task executor with thread pool management and monitoring
 */
public class AsyncTaskExecutor {
    
    private static final Logger logger = LoggerFactory.getLogger(AsyncTaskExecutor.class);
    
    private final ThreadPoolExecutor executor;
    private final ScheduledThreadPoolExecutor scheduler;
    // Reports timeouts, which runs the caller's code and so must not hold up the timers
    private final ExecutorService timeoutReporter = Executors.newCachedThreadPool(new TaskThreadFactory());
    private final int corePoolSize;
    private final AtomicInteger occupiedThreads = new AtomicInteger(0);
    private volatile Runnable threadFreeListener = () -> { };
    private final AtomicLong totalTasksExecuted = new AtomicLong(0);
    private final AtomicLong totalTasksCompleted = new AtomicLong(0);
    private final AtomicLong totalTasksFailed = new AtomicLong(0);
    private final AtomicLong totalExecutionTime = new AtomicLong(0);
    
    public AsyncTaskExecutor(int corePoolSize, int maximumPoolSize, 
                           long keepAliveTime, TimeUnit unit,
                           BlockingQueue<Runnable> workQueue) {
        
        this.corePoolSize = corePoolSize;
        this.executor = new ThreadPoolExecutor(
            corePoolSize,
            maximumPoolSize,
            keepAliveTime,
            unit,
            workQueue,
            new TaskThreadFactory(),
            new TaskRejectedExecutionHandler()
        );
        
        this.scheduler = new ScheduledThreadPoolExecutor(2, new TaskThreadFactory());
        this.scheduler.setRemoveOnCancelPolicy(true); // drop the timers of finished tasks
        
        logger.info("AsyncTaskExecutor initialized with core={}, max={}, keepAlive={}ms", 
                   corePoolSize, maximumPoolSize, keepAliveTime);
    }
    
    /**
     * Execute a task asynchronously. The task holds one pool thread until its handler
     * is done, even if it is reported as timed out before that.
     * 
     * @throws RejectedExecutionException if the pool is shut down, or full with a full work queue
     */
    public CompletableFuture<TaskResult> execute(Task task, TaskHandler handler) {
        CompletableFuture<TaskResult> future = new CompletableFuture<>();
        occupyThread();
        try {
            executor.execute(() -> {
                try {
                    runHandler(task, handler, future);
                } finally {
                    releaseThread();
                    threadFreeListener.run();
                }
            });
        } catch (RejectedExecutionException e) {
            releaseThread();
            throw e;
        }
        totalTasksExecuted.incrementAndGet();
        return future;
    }
    
    private void runHandler(Task task, TaskHandler handler, CompletableFuture<TaskResult> future) {
        if (executor.isShutdown()) {
            future.completeExceptionally(new PoolRejectedException("Task execution rejected - shutting down"));
            return;
        }
        logger.debug("Executing task {} of type {}", task.getId(), task.getType());
        long startTime = System.currentTimeMillis();
        // Set by whichever comes first, the handler or the timeout
        AtomicBoolean finished = new AtomicBoolean(false);
        ScheduledFuture<?> timer = scheduler.schedule(() -> {
            if (finished.compareAndSet(false, true)) {
                timeoutReporter.execute(() -> reportTimeout(task, startTime, future));
            }
        }, task.getTimeoutMs(), TimeUnit.MILLISECONDS);
        
        TaskResult result;
        try {
            CompletableFuture<TaskResult> handlerFuture = handler.handle(task);
            long remainingMs = task.getTimeoutMs() - (System.currentTimeMillis() - startTime);
            if (remainingMs < 0) {
                throw new TimeoutException(); // too late, even if the result is there
            }
            result = Objects.requireNonNull(
                handlerFuture.get(remainingMs, TimeUnit.MILLISECONDS), "Handler returned no result");
        } catch (TimeoutException e) {
            timer.cancel(false);
            if (finished.compareAndSet(false, true)) {
                reportTimeout(task, startTime, future);
            }
            return;
        } catch (Throwable e) {
            logger.error("Task {} execution failed", task.getId(), e);
            ExecutionException error = new ExecutionException(e);
            result = TaskResult.failure("Task execution failed: " + error.getMessage(), error, true,
                System.currentTimeMillis() - startTime);
        } finally {
            // An interrupt is meant for the handler. Left set, it would break the database
            // files when this thread stores the result
            Thread.interrupted();
        }
        timer.cancel(false);
        
        if (!finished.compareAndSet(false, true)) {
            return;
        }
        long executionTime = System.currentTimeMillis() - startTime;
        totalExecutionTime.addAndGet(executionTime);
        if (result.isSuccess()) {
            totalTasksCompleted.incrementAndGet();
            logger.debug("Task {} completed successfully in {}ms", task.getId(), executionTime);
        } else {
            totalTasksFailed.incrementAndGet();
            logger.warn("Task {} failed: {}", task.getId(), result.getErrorMessage());
        }
        future.complete(result);
    }
    
    private void reportTimeout(Task task, long startTime, CompletableFuture<TaskResult> future) {
        totalTasksFailed.incrementAndGet();
        long executionTime = System.currentTimeMillis() - startTime;
        logger.error("Task {} timed out after {}ms", task.getId(), executionTime);
        future.complete(TaskResult.failure("Task execution timed out",
            new TimeoutException("No result within " + task.getTimeoutMs() + "ms"), true, executionTime));
    }
    
    /**
     * Whether a task would get a thread now, rather than wait in the work queue
     */
    boolean hasFreeThread() {
        return occupiedThreads.get() < executor.getMaximumPoolSize();
    }
    
    /**
     * Set what to run each time a thread becomes free
     */
    void setThreadFreeListener(Runnable listener) {
        this.threadFreeListener = listener;
    }
    
    private synchronized void occupyThread() {
        occupiedThreads.incrementAndGet();
        resizePool();
    }
    
    private synchronized void releaseThread() {
        occupiedThreads.decrementAndGet();
        resizePool();
    }
    
    /**
     * A ThreadPoolExecutor only grows past its core size once its work queue is full. Raise
     * the core size with demand instead, so that the pool uses its maximum size under load.
     */
    private void resizePool() {
        int size = Math.max(corePoolSize, Math.min(occupiedThreads.get(), executor.getMaximumPoolSize()));
        if (size != executor.getCorePoolSize()) {
            executor.setCorePoolSize(size);
        }
    }
    
    /**
     * Schedule a task for delayed execution
     */
    public CompletableFuture<Void> schedule(Task task, TaskHandler handler, long delayMs) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        
        scheduler.schedule(() -> {
            try {
                execute(task, handler).whenComplete((result, throwable) -> {
                    if (throwable != null) {
                        future.completeExceptionally(throwable);
                    } else {
                        future.complete(null);
                    }
                });
            } catch (Exception e) {
                future.completeExceptionally(e);
            }
        }, delayMs, TimeUnit.MILLISECONDS);
        
        return future;
    }
    
    /**
     * Get executor statistics
     */
    public ExecutorStatistics getStatistics() {
        return new ExecutorStatistics() {
            @Override
            public long getTotalTasksExecuted() {
                return totalTasksExecuted.get();
            }
            
            @Override
            public long getTotalTasksCompleted() {
                return totalTasksCompleted.get();
            }
            
            @Override
            public long getTotalTasksFailed() {
                return totalTasksFailed.get();
            }
            
            @Override
            public double getAverageExecutionTimeMs() {
                long executed = totalTasksExecuted.get();
                return executed > 0 ? (double) totalExecutionTime.get() / executed : 0.0;
            }
            
            @Override
            public int getActiveThreadCount() {
                return executor.getActiveCount();
            }
            
            @Override
            public int getPoolSize() {
                return executor.getPoolSize();
            }
            
            @Override
            public int getCorePoolSize() {
                return corePoolSize;
            }
            
            @Override
            public int getMaximumPoolSize() {
                return executor.getMaximumPoolSize();
            }
            
            @Override
            public long getCompletedTaskCount() {
                return executor.getCompletedTaskCount();
            }
            
            @Override
            public int getQueueSize() {
                return executor.getQueue().size();
            }
        };
    }
    
    /**
     * Shutdown the executor gracefully
     */
    public CompletableFuture<Void> shutdown() {
        return CompletableFuture.runAsync(() -> {
            logger.info("Shutting down AsyncTaskExecutor...");
            
            executor.shutdown();
            
            try {
                if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                    logger.warn("Executor did not terminate gracefully, forcing shutdown");
                    executor.shutdownNow();
                }
                
                // Only now, because running tasks still need their timeouts
                scheduler.shutdown();
                if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                    logger.warn("Scheduler did not terminate gracefully, forcing shutdown");
                    scheduler.shutdownNow();
                }
                timeoutReporter.shutdown();
                if (!timeoutReporter.awaitTermination(10, TimeUnit.SECONDS)) {
                    timeoutReporter.shutdownNow();
                }
                
                logger.info("AsyncTaskExecutor shutdown completed");
                
            } catch (InterruptedException e) {
                logger.error("Interrupted during shutdown", e);
                Thread.currentThread().interrupt();
            }
        });
    }
    
    /**
     * Check if executor is running
     */
    public boolean isRunning() {
        return !executor.isShutdown() && !executor.isTerminated();
    }
    
    /**
     * Custom thread factory for task execution threads
     */
    private static class TaskThreadFactory implements ThreadFactory {
        private final AtomicLong threadNumber = new AtomicLong(1);
        private final String namePrefix = "task-executor-";
        
        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(r, namePrefix + threadNumber.getAndIncrement());
            t.setDaemon(false);
            t.setPriority(Thread.NORM_PRIORITY);
            return t;
        }
    }
    
    /**
     * Thrown only when this pool refuses work, so it can be told apart from a
     * RejectedExecutionException that a handler reports about its own work.
     */
    static class PoolRejectedException extends RejectedExecutionException {
        PoolRejectedException(String message) {
            super(message);
        }
    }
    
    /**
     * Custom rejected execution handler
     */
    private static class TaskRejectedExecutionHandler implements RejectedExecutionHandler {
        @Override
        public void rejectedExecution(Runnable r, ThreadPoolExecutor executor) {
            logger.error("Task execution rejected - thread pool is full and queue is full");
            throw new PoolRejectedException("Task execution rejected - system overloaded");
        }
    }
    
    /**
     * Statistics interface for the executor
     */
    public interface ExecutorStatistics {
        long getTotalTasksExecuted();
        long getTotalTasksCompleted();
        long getTotalTasksFailed();
        double getAverageExecutionTimeMs();
        int getActiveThreadCount();
        int getPoolSize();
        int getCorePoolSize();
        int getMaximumPoolSize();
        long getCompletedTaskCount();
        int getQueueSize();
    }
}