package com.enterprise.taskexecution.queue;

import com.enterprise.taskexecution.core.Task;
import com.enterprise.taskexecution.core.TaskImpl;
import com.enterprise.taskexecution.core.TaskStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

import org.mapdb.DB;
import org.mapdb.DBMaker;
import org.mapdb.Serializer;

import java.io.File;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

class PersistentTaskQueueTest {
    
    @TempDir
    File tempDir;
    
    @Test
    void testRequeueCanBeRepeatedAfterFailingHalfway() {
        AtomicBoolean failNext = new AtomicBoolean();
        PersistentTaskQueue queue = new PersistentTaskQueue(new File(tempDir, "queue.db").getAbsolutePath()) {
            @Override
            public void updateTaskStatus(UUID taskId, TaskStatus status) {
                super.updateTaskStatus(taskId, status);
                if (failNext.compareAndSet(true, false)) {
                    throw new RuntimeException("Simulated storage error");
                }
            }
        };
        try {
            Task task = TaskImpl.builder().type("test").build();
            queue.enqueue(task);
            queue.dequeue();
            queue.markRetrying(task.withRetryCount(1));
            
            failNext.set(true);
            assertThrows(RuntimeException.class, () -> queue.requeue(task.getId()));
            assertTrue(queue.dequeue().isEmpty());
            
            queue.requeue(task.getId());
            queue.requeue(task.getId()); // already in line
            
            assertEquals(1, queue.dequeue().orElseThrow().getRetryCount());
            assertTrue(queue.dequeue().isEmpty());
        } finally {
            queue.close();
        }
    }
    
    @Test
    void testOnlyTasksFinishedBeforeTheRetentionAreRemoved() throws Exception {
        PersistentTaskQueue queue = new PersistentTaskQueue(new File(tempDir, "queue.db").getAbsolutePath());
        try {
            Task finished = finish(queue);
            Task submittedAgain = finish(queue);
            queue.enqueue(submittedAgain);
            Thread.sleep(20);
            
            assertTrue(queue.removeFinishedTasks(Duration.ofHours(1)).isEmpty());
            assertTrue(queue.removeFinishedTasks(Duration.ofSeconds(Long.MAX_VALUE)).isEmpty());
            assertEquals(List.of(finished.getId()), queue.removeFinishedTasks(Duration.ofMillis(10)));
            
            assertTrue(queue.getTaskById(finished.getId()).isEmpty());
            assertTrue(queue.getTasksByStatus(TaskStatus.COMPLETED).isEmpty());
            assertEquals(submittedAgain.getId(), queue.dequeue().orElseThrow().getId());
        } finally {
            queue.close();
        }
    }
    
    @Test
    void testLargeCleanupRemovesEveryBatch() throws Exception {
        PersistentTaskQueue queue = new PersistentTaskQueue(new File(tempDir, "queue.db").getAbsolutePath());
        try {
            for (int i = 0; i < 501; i++) {
                finish(queue);
            }
            Thread.sleep(20);
            assertEquals(501, queue.removeFinishedTasks(Duration.ofMillis(10)).size());
            assertTrue(queue.getTasksByStatus(TaskStatus.COMPLETED).isEmpty());
        } finally {
            queue.close();
        }
    }
    
    @Test
    void testRetentionOfTasksFromOlderDatabasesStartsWhenOpened() throws Exception {
        File file = new File(tempDir, "queue.db");
        PersistentTaskQueue queue = new PersistentTaskQueue(file.getAbsolutePath());
        Task task = finish(queue);
        queue.close();
        DB db = DBMaker.fileDB(file).fileMmapEnable().transactionEnable().checksumHeaderBypass().make();
        db.hashMap("taskFinishedTimes", Serializer.UUID, Serializer.LONG).open().clear();
        db.commit();
        db.close();
        
        queue = new PersistentTaskQueue(file.getAbsolutePath());
        try {
            assertTrue(queue.removeFinishedTasks(Duration.ofMinutes(1)).isEmpty());
            Thread.sleep(20);
            assertEquals(List.of(task.getId()), queue.removeFinishedTasks(Duration.ofMillis(10)));
        } finally {
            queue.close();
        }
    }
    
    private static Task finish(PersistentTaskQueue queue) {
        Task task = TaskImpl.builder().type("test").build();
        queue.enqueue(task);
        queue.updateTaskStatus(task.getId(), TaskStatus.COMPLETED);
        return task;
    }
}
