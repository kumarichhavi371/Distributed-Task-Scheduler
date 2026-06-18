import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Simulates a single "worker node" in a distributed system (think of it
 * like one server in a cluster, or one delivery rider in Fooxo terms).
 *
 * Each Worker:
 *   - has its own current load count (used by the Scheduler for load balancing)
 *   - can "crash" randomly (simulated failure) mid-task
 *   - reports its health status so the Scheduler can detect failures
 */
public class Worker {

    private final int workerId;
    private final AtomicInteger currentLoad = new AtomicInteger(0);
    private final AtomicBoolean alive = new AtomicBoolean(true);

    public Worker(int workerId) {
        this.workerId = workerId;
    }

    public int getWorkerId() {
        return workerId;
    }

    public int getCurrentLoad() {
        return currentLoad.get();
    }

    public boolean isAlive() {
        return alive.get();
    }

    public void markDead() {
        alive.set(false);
    }

    public void markAlive() {
        alive.set(true);
    }

    /**
     * Processes a task. Simulates real work using Thread.sleep, and has
     * a small random chance of "crashing" mid-task to simulate node failure
     * in a real distributed system (network partition, hardware fault, etc.)
     *
     * Returns true if the task completed successfully, false if this
     * worker "crashed" while processing it.
     */
    public boolean process(Task task) throws InterruptedException {
        currentLoad.incrementAndGet();
        try {
            System.out.println("[Worker-" + workerId + "] STARTED " + task
                    + " | current load = " + currentLoad.get());

            Thread.sleep(task.getDurationMillis());

            // 10% random chance this worker crashes while handling the task
            if (Math.random() < 0.10) {
                markDead();
                System.out.println("[Worker-" + workerId + "] *** CRASHED *** while processing " + task);
                return false;
            }

            System.out.println("[Worker-" + workerId + "] COMPLETED " + task);
            return true;
        } finally {
            currentLoad.decrementAndGet();
        }
    }
}