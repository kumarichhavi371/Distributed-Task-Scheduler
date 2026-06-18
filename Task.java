/**
 * Represents a single unit of work submitted to the scheduler.
 * Implements Comparable so it can be ordered inside a PriorityBlockingQueue
 * (higher priority value = processed sooner).
 */
public class Task implements Comparable<Task> {
    private final int taskId;
    private final String name;
    private final int priority; // higher number = more urgent
    private final long durationMillis; // simulated work time

    public Task(int taskId, String name, int priority, long durationMillis) {
        this.taskId = taskId;
        this.name = name;
        this.priority = priority;
        this.durationMillis = durationMillis;
    }

    public int getTaskId() {
        return taskId;
    }

    public String getName() {
        return name;
    }

    public int getPriority() {
        return priority;
    }

    public long getDurationMillis() {
        return durationMillis;
    }

    @Override
    public int compareTo(Task other) {
        // PriorityBlockingQueue is a MIN-heap by default, so we reverse
        // the comparison to make HIGHER priority come out FIRST.
        return Integer.compare(other.priority, this.priority);
    }

    @Override
    public String toString() {
        return "Task#" + taskId + " [" + name + ", priority=" + priority + "]";
    }
}