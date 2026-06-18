/**
 * Entry point: simulates a stream of incoming tasks (some urgent, some
 * normal) being submitted to a scheduler that load-balances them across
 * a pool of worker nodes, with automatic recovery if a worker crashes.
 */
public class Main {
    public static void main(String[] args) throws InterruptedException {

        System.out.println("=== Distributed Task Scheduler Simulation ===\n");

        int numWorkers = 4;
        int numTasks = 12;

        Scheduler scheduler = new Scheduler(numWorkers);

        // Submit tasks with mixed priorities and durations,
        // simulating real-world unpredictable incoming load.
        for (int i = 1; i <= numTasks; i++) {
            int priority = (i % 4 == 0) ? 10 : 1; // every 4th task is "urgent"
            long duration = 500 + (long) (Math.random() * 1000);
            scheduler.submitTask(new Task(i, "Job-" + i, priority, duration));
        }

        // Run scheduler until all submitted tasks have been dispatched
        scheduler.run(numTasks);

        // Allow in-flight tasks (including any retries) time to finish
        System.out.println("\n=== All tasks dispatched. Waiting for completion... ===\n");
        Thread.sleep(8000);

        scheduler.shutdown();
        System.out.println("\n=== Simulation Ended ===");
    }
}