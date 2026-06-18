import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The Scheduler is the "brain" of this mini distributed system.
 *
 * Responsibilities:
 *   1. Hold an incoming priority queue of Tasks (urgent tasks served first)
 *   2. Decide WHICH worker should get the next task (load balancing:
 *      always picks the currently LEAST busy alive worker)
 *   3. Detect when a worker has crashed and RE-ASSIGN its task to another
 *      worker instead of losing it (fault tolerance)
 *
 * This models the same core ideas real distributed schedulers use
 * (e.g., Kubernetes scheduling pods to nodes, or a ride-hailing app
 * assigning trips to drivers), just simplified to run in one JVM.
 */
public class Scheduler {

    private final BlockingQueue<Task> taskQueue = new PriorityBlockingQueue<>();
    private final List<Worker> workers;
    private final ExecutorService workerPool;
    private final ConcurrentHashMap<Integer, Integer> retryCount = new ConcurrentHashMap<>();

    public Scheduler(int numWorkers) {
        workers = new java.util.ArrayList<>();
        for (int i = 1; i <= numWorkers; i++) {
            workers.add(new Worker(i));
        }
        // One thread per worker, representing each "node" running independently
        workerPool = Executors.newFixedThreadPool(numWorkers);
    }

    public void submitTask(Task task) {
        taskQueue.add(task);
        System.out.println("[Scheduler] Task submitted -> " + task
                + " | queue size = " + taskQueue.size());
    }

    /**
     * Load-balancing strategy: pick the ALIVE worker with the LOWEST
     * current load. This is the "least connections" strategy, commonly
     * used by real load balancers (e.g., Nginx, AWS ELB).
     */
    private Worker pickLeastBusyWorker() {
        return workers.stream()
                .filter(Worker::isAlive)
                .min((w1, w2) -> Integer.compare(w1.getCurrentLoad(), w2.getCurrentLoad()))
                .orElse(null);
    }

    /**
     * Dispatches one task at a time to a chosen worker. If the worker
     * reports failure (crash), the task is automatically resubmitted
     * to the queue (fault tolerance) up to a max retry limit.
     */
    private void dispatch(Task task) {
        workerPool.submit(() -> {
            Worker worker = pickLeastBusyWorker();

            if (worker == null) {
                System.out.println("[Scheduler] No alive workers available! Re-queuing " + task);
                taskQueue.add(task);
                return;
            }

            try {
                boolean success = worker.process(task);

                if (!success) {
                    handleFailure(task, worker);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    /**
     * Fault tolerance: when a worker crashes mid-task, mark it dead
     * (so the load balancer skips it), then re-queue its unfinished
     * task so another worker can pick it up -- up to 3 retries.
     */
    private void handleFailure(Task task, Worker crashedWorker) {
        int retries = retryCount.merge(task.getTaskId(), 1, Integer::sum);

        if (retries > 3) {
            System.out.println("[Scheduler] " + task + " FAILED permanently after 3 retries.");
            return;
        }

        System.out.println("[Scheduler] Re-queuing " + task
                + " after Worker-" + crashedWorker.getWorkerId() + " crash (retry #" + retries + ")");
        taskQueue.add(task);

        // Simulate the crashed worker restarting after a short delay
        // (like a real node rejoining the cluster after a restart)
        new Thread(() -> {
            try {
                Thread.sleep(1500);
                crashedWorker.markAlive();
                System.out.println("[Worker-" + crashedWorker.getWorkerId() + "] back ONLINE.");
            } catch (InterruptedException ignored) {
            }
        }).start();
    }

    /**
     * Main scheduling loop: continuously takes the highest-priority task
     * from the queue and dispatches it to the least busy available worker.
     */
    public void run(int totalTasksExpected) throws InterruptedException {
        int dispatched = 0;
        while (dispatched < totalTasksExpected) {
            Task task = taskQueue.take(); // blocks until a task is available
            dispatch(task);
            dispatched++;
        }
    }

    public void shutdown() {
        workerPool.shutdown();
    }
}