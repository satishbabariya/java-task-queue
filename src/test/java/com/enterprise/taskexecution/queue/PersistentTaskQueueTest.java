package com.enterprise.taskexecution.queue;

import com.enterprise.taskexecution.core.Task;
import com.enterprise.taskexecution.core.TaskImpl;
import com.enterprise.taskexecution.core.TaskStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

import java.io.File;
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
}
