package com.enterprise.taskexecution.queue;

import com.enterprise.taskexecution.core.Task;
import com.enterprise.taskexecution.core.TaskStatus;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.mapdb.DB;
import org.mapdb.DBMaker;
import org.mapdb.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

/**
 * MapDB-based persistent task queue implementation.
 * Provides thread-safe, persistent storage for tasks with transaction support.
 */
public class PersistentTaskQueue {
    
    private static final Logger logger = LoggerFactory.getLogger(PersistentTaskQueue.class);
    
    // About a million years. Keeps a "forever" such as Long.MAX_VALUE seconds from overflowing
    private static final Duration MAX_RETENTION = Duration.ofDays(365_000_000L);
    // Tasks deleted per transaction, so that a large cleanup does not block the queue for long
    private static final int CLEANUP_BATCH_SIZE = 500;
    
    private final DB db;
    private final ObjectMapper objectMapper;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    
    // MapDB collections
    private final Map<UUID, String> taskStorage;
    private final Map<UUID, String> taskStatuses;
    private final Map<UUID, Long> taskPriorities;
    private final Map<UUID, Long> taskScheduledTimes;
    private final Map<UUID, Long> taskFinishedTimes;
    
    // In-memory indexes for fast access
    private final Map<TaskStatus, Set<UUID>> statusIndex = new ConcurrentHashMap<>();
    private final Map<String, Set<UUID>> typeIndex = new ConcurrentHashMap<>();
    private final PriorityQueue<UUID> priorityQueue = new PriorityQueue<>(
        Comparator.comparingLong(this::getTaskPriority).reversed()
    );
    
    public PersistentTaskQueue(String dbPath) {
        this.objectMapper = new ObjectMapper().findAndRegisterModules();
        
        // Initialize MapDB
        this.db = DBMaker.fileDB(new File(dbPath))
            .fileMmapEnable()
            .fileMmapPreclearDisable()
            .allocateStartSize(64 * 1024 * 1024) // 64MB
            .allocateIncrement(16 * 1024 * 1024) // 16MB
            .transactionEnable()
            .checksumHeaderBypass()
            .closeOnJvmShutdown() // Close on JVM shutdown
            .make();
        
        // Initialize collections
        this.taskStorage = db.hashMap("tasks", Serializer.UUID, Serializer.STRING).createOrOpen();
        this.taskStatuses = db.hashMap("taskStatuses", Serializer.UUID, Serializer.STRING).createOrOpen();
        this.taskPriorities = db.hashMap("taskPriorities", Serializer.UUID, Serializer.LONG).createOrOpen();
        this.taskScheduledTimes = db.hashMap("taskScheduledTimes", Serializer.UUID, Serializer.LONG).createOrOpen();
        this.taskFinishedTimes = db.hashMap("taskFinishedTimes", Serializer.UUID, Serializer.LONG).createOrOpen();
        
        // Initialize indexes
        initializeIndexes();
        
        logger.info("PersistentTaskQueue initialized with database at: {}", dbPath);
    }
    
    private void initializeIndexes() {
        lock.writeLock().lock();
        try {
            // Initialize status index
            for (TaskStatus status : TaskStatus.values()) {
                statusIndex.put(status, ConcurrentHashMap.newKeySet());
            }
            
            // Rebuild indexes from persistent storage
            for (UUID taskId : taskStorage.keySet()) {
                TaskStatus status = TaskStatus.valueOf(taskStatuses.get(taskId));
                
                // The previous process stopped before this task finished, so run it again
                if (status == TaskStatus.RUNNING || status == TaskStatus.RETRYING) {
                    status = TaskStatus.PENDING;
                    taskStatuses.put(taskId, status.name());
                }
                statusIndex.get(status).add(taskId);
                
                // Add to priority queue if pending, leaving scheduled tasks to promoteDueTasks
                if (status == TaskStatus.PENDING && !taskScheduledTimes.containsKey(taskId)) {
                    priorityQueue.offer(taskId);
                }
            }
            
            // Databases from before finish times were stored: count these tasks as finished now
            long now = System.currentTimeMillis();
            for (Map.Entry<UUID, String> entry : taskStatuses.entrySet()) {
                if (isFinished(TaskStatus.valueOf(entry.getValue())) && !taskFinishedTimes.containsKey(entry.getKey())) {
                    taskFinishedTimes.put(entry.getKey(), now);
                }
            }
            db.commit();
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Add a task to the queue
     */
    public void enqueue(Task task) {
        lock.writeLock().lock();
        try {
            UUID taskId = task.getId();
            
            // Serialize and store task
            String taskJson = objectMapper.writeValueAsString(task);
            taskStorage.put(taskId, taskJson);
            taskStatuses.put(taskId, TaskStatus.PENDING.name());
            taskPriorities.put(taskId, (long) task.getPriority());
            taskFinishedTimes.remove(taskId);
            
            if (task.getScheduledFor() != null) {
                taskScheduledTimes.put(taskId, task.getScheduledFor().toEpochMilli());
            }
            
            // Update indexes. A task that runs again may still be listed under its last status
            statusIndex.values().forEach(taskIds -> taskIds.remove(taskId));
            statusIndex.get(TaskStatus.PENDING).add(taskId);
            updateTypeIndex(task);
            
            // Add to priority queue if immediate execution. Scheduled tasks, even overdue
            // ones, only run through promoteDueTasks so that they cannot be picked up twice
            if (task.getScheduledFor() == null) {
                priorityQueue.offer(taskId);
            }
            
            db.commit();
            logger.debug("Task {} enqueued successfully", taskId);
            
        } catch (Exception e) {
            db.rollback();
            logger.error("Failed to enqueue task {}", task.getId(), e);
            throw new RuntimeException("Failed to enqueue task", e);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Remove and return the highest priority task
     */
    public Optional<Task> dequeue() {
        lock.writeLock().lock();
        try {
            UUID taskId = priorityQueue.poll();
            if (taskId == null) {
                return Optional.empty();
            }
            
            // Check if task is still pending
            if (!statusIndex.get(TaskStatus.PENDING).contains(taskId)) {
                return dequeue(); // Recursively try next task
            }
            
            // Update status
            taskStatuses.put(taskId, TaskStatus.RUNNING.name());
            statusIndex.get(TaskStatus.PENDING).remove(taskId);
            statusIndex.get(TaskStatus.RUNNING).add(taskId);
            
            // Deserialize and return task
            String taskJson = taskStorage.get(taskId);
            Task task = objectMapper.readValue(taskJson, com.enterprise.taskexecution.core.TaskImpl.class);
            
            db.commit();
            logger.debug("Task {} dequeued successfully", taskId);
            
            return Optional.of(task);
            
        } catch (Exception e) {
            db.rollback();
            logger.error("Failed to dequeue task", e);
            throw new RuntimeException("Failed to dequeue task", e);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Update task status
     */
    public void updateTaskStatus(UUID taskId, TaskStatus status) {
        lock.writeLock().lock();
        try {
            String oldStatusStr = taskStatuses.get(taskId);
            TaskStatus oldStatus = oldStatusStr != null ? TaskStatus.valueOf(oldStatusStr) : null;
            
            taskStatuses.put(taskId, status.name());
            if (isFinished(status)) {
                taskFinishedTimes.put(taskId, System.currentTimeMillis());
            } else {
                taskFinishedTimes.remove(taskId);
            }
            db.commit();
            
            // Only after the commit, so that a failed one leaves the indexes as they were
            if (oldStatus != null) {
                statusIndex.get(oldStatus).remove(taskId);
            }
            statusIndex.get(status).add(taskId);
            
            // Remove from priority queue if no longer pending
            if (status != TaskStatus.PENDING) {
                priorityQueue.remove(taskId);
            }
            
            logger.debug("Task {} status updated from {} to {}", taskId, oldStatus, status);
            
        } catch (Exception e) {
            db.rollback();
            logger.error("Failed to update task status for {}", taskId, e);
            throw new RuntimeException("Failed to update task status", e);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Store a task that is waiting for its next retry, with its new retry count.
     * It stays out of the pending queue: whoever schedules the retry runs it.
     */
    public void markRetrying(Task task) {
        lock.writeLock().lock();
        try {
            // Cancelling removes the task from storage, so do not store it again
            if (!taskStorage.containsKey(task.getId())) {
                return;
            }
            taskStorage.put(task.getId(), objectMapper.writeValueAsString(task));
            updateTaskStatus(task.getId(), TaskStatus.RETRYING);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to store retry of task " + task.getId(), e);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Put a task that was waiting for a retry, or that could not be started, back in line.
     * Does nothing if the task is already in line or was removed. If this fails at any point,
     * calling it again completes it.
     */
    public void requeue(UUID taskId) {
        lock.writeLock().lock();
        try {
            if (taskStorage.containsKey(taskId) && !priorityQueue.contains(taskId)) {
                updateTaskStatus(taskId, TaskStatus.PENDING);
                priorityQueue.offer(taskId);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Move scheduled tasks that are due into the priority queue
     * 
     * @return the number of tasks moved
     */
    public int promoteDueTasks(Instant now) {
        lock.writeLock().lock();
        try {
            List<UUID> due = taskScheduledTimes.entrySet().stream()
                .filter(entry -> entry.getValue() <= now.toEpochMilli())
                .map(Map.Entry::getKey)
                .filter(taskId -> statusIndex.get(TaskStatus.PENDING).contains(taskId))
                .collect(Collectors.toList());
            if (due.isEmpty()) {
                return 0;
            }
            // Without its scheduled time a task is an ordinary pending one, also after a restart
            due.forEach(taskScheduledTimes::remove);
            db.commit();
            priorityQueue.addAll(due);
            return due.size();
        } catch (Exception e) {
            db.rollback();
            throw new RuntimeException("Failed to promote scheduled tasks", e);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Get tasks by status
     */
    public List<Task> getTasksByStatus(TaskStatus status) {
        lock.readLock().lock();
        try {
            return statusIndex.get(status).stream()
                .map(this::getTaskById)
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Get task by ID
     */
    public Optional<Task> getTaskById(UUID taskId) {
        lock.readLock().lock();
        try {
            String taskJson = taskStorage.get(taskId);
            if (taskJson == null) {
                return Optional.empty();
            }
            
            Task task = objectMapper.readValue(taskJson, com.enterprise.taskexecution.core.TaskImpl.class);
            return Optional.of(task);
            
        } catch (Exception e) {
            logger.error("Failed to get task {}", taskId, e);
            return Optional.empty();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Get current queue size
     */
    public int size() {
        lock.readLock().lock();
        try {
            return statusIndex.get(TaskStatus.PENDING).size();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Check if queue is empty
     */
    public boolean isEmpty() {
        return size() == 0;
    }
    
    /**
     * Get tasks scheduled for execution
     */
    public List<Task> getScheduledTasks(Instant now) {
        lock.readLock().lock();
        try {
            return taskScheduledTimes.entrySet().stream()
                .filter(entry -> entry.getValue() <= now.toEpochMilli())
                .map(Map.Entry::getKey)
                .filter(taskId -> statusIndex.get(TaskStatus.PENDING).contains(taskId))
                .map(this::getTaskById)
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
    }
    
    /**
     * Remove task from queue
     */
    public boolean removeTask(UUID taskId) {
        lock.writeLock().lock();
        try {
            if (!taskStorage.containsKey(taskId)) {
                return false;
            }
            
            TaskStatus status = TaskStatus.valueOf(taskStatuses.get(taskId));
            
            // Remove from storage
            taskStorage.remove(taskId);
            taskStatuses.remove(taskId);
            taskPriorities.remove(taskId);
            taskScheduledTimes.remove(taskId);
            taskFinishedTimes.remove(taskId);
            
            // Update indexes
            statusIndex.get(status).remove(taskId);
            priorityQueue.remove(taskId);
            removeFromTypeIndex(taskId);
            
            db.commit();
            logger.debug("Task {} removed from queue", taskId);
            
            return true;
            
        } catch (Exception e) {
            db.rollback();
            logger.error("Failed to remove task {}", taskId, e);
            throw new RuntimeException("Failed to remove task", e);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    /**
     * Delete tasks that completed, failed or were cancelled longer ago than the given time
     * 
     * @return the IDs of the deleted tasks
     */
    public List<UUID> removeFinishedTasks(Duration retention) {
        Duration limit = retention.compareTo(MAX_RETENTION) < 0 ? retention : MAX_RETENTION;
        long cutoff = System.currentTimeMillis() - limit.toMillis();
        
        List<UUID> expired;
        lock.readLock().lock();
        try {
            expired = taskFinishedTimes.entrySet().stream()
                .filter(entry -> entry.getValue() < cutoff)
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
        } finally {
            lock.readLock().unlock();
        }
        
        List<UUID> removed = new ArrayList<>();
        for (int i = 0; i < expired.size(); i += CLEANUP_BATCH_SIZE) {
            removed.addAll(removeIfFinishedBefore(cutoff,
                expired.subList(i, Math.min(i + CLEANUP_BATCH_SIZE, expired.size()))));
        }
        if (!removed.isEmpty()) {
            logger.info("Removed {} finished tasks from the queue database", removed.size());
        }
        return removed;
    }
    
    private List<UUID> removeIfFinishedBefore(long cutoff, List<UUID> taskIds) {
        lock.writeLock().lock();
        try {
            // Look again, because a task may have been submitted again in the meantime
            List<UUID> toRemove = taskIds.stream()
                .filter(taskId -> taskFinishedTimes.getOrDefault(taskId, Long.MAX_VALUE) < cutoff)
                .collect(Collectors.toList());
            for (UUID taskId : toRemove) {
                taskStorage.remove(taskId);
                taskStatuses.remove(taskId);
                taskPriorities.remove(taskId);
                taskScheduledTimes.remove(taskId);
                taskFinishedTimes.remove(taskId);
            }
            db.commit();
            
            for (UUID taskId : toRemove) {
                statusIndex.values().forEach(ids -> ids.remove(taskId));
                removeFromTypeIndex(taskId);
            }
            return toRemove;
        } catch (RuntimeException e) {
            db.rollback();
            throw e;
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private static boolean isFinished(TaskStatus status) {
        return status == TaskStatus.COMPLETED || status == TaskStatus.FAILED || status == TaskStatus.CANCELLED;
    }
    
    /**
     * Close the queue and database
     */
    public void close() {
        lock.writeLock().lock();
        try {
            db.close();
            logger.info("PersistentTaskQueue closed");
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private void updateTypeIndex(Task task) {
        typeIndex.computeIfAbsent(task.getType(), k -> ConcurrentHashMap.newKeySet())
            .add(task.getId());
    }
    
    private void removeFromTypeIndex(UUID taskId) {
        typeIndex.values().forEach(set -> set.remove(taskId));
    }
    
    private long getTaskPriority(UUID taskId) {
        Long priority = taskPriorities.get(taskId);
        return priority != null ? priority : 0L;
    }
}