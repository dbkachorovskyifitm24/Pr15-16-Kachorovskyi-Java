import java.util.*;
import java.util.concurrent.*;
import java.util.stream.IntStream;

public class Main {

    public static void main(String[] args) throws InterruptedException, ExecutionException {
        // ---------------------------------------------------------
        // 1. ExecutorService (Пул потоків)
        // ---------------------------------------------------------
        System.out.println("=== ЗАВДАННЯ 1: ExecutorService ===");
        testExecutorService();
        System.out.println("\n---------------------------------------------\n");

        // ---------------------------------------------------------
        // 2. Concurrent Collections (ConcurrentHashMap)
        // ---------------------------------------------------------
        System.out.println("=== ЗАВДАННЯ 2: ConcurrentHashMap vs HashMap ===");
        testConcurrentCollection();
        System.out.println("\n---------------------------------------------\n");

        // ---------------------------------------------------------
        // 3. CompletableFuture (Асинхронні ланцюжки)
        // ---------------------------------------------------------
        System.out.println("=== ЗАВДАННЯ 3: CompletableFuture Composition ===");
        testCompletableFuture();
        System.out.println("\n---------------------------------------------\n");

        // ---------------------------------------------------------
        // 4. Обробка помилок та Таймаути
        // ---------------------------------------------------------
        System.out.println("=== ЗАВДАННЯ 4: Exception Handling ===");
        testExceptionsAndTimeouts();
        System.out.println("\n---------------------------------------------\n");

        // ---------------------------------------------------------
        // 5. Оцінка масштабованості
        // ---------------------------------------------------------
        System.out.println("=== ЗАВДАННЯ 5: Scalability Test ===");
        testScalability();
    }

    // --- 1. ExecutorService ---
    private static void testExecutorService() throws InterruptedException, ExecutionException {
        // Створюємо пул з 3 потоків
        ExecutorService executor = Executors.newFixedThreadPool(3);
        List<Future<String>> futures = new ArrayList<>();

        for (int i = 1; i <= 5; i++) {
            int taskId = i;
            // Submit повертає Future, який буде містити результат пізніше
            futures.add(executor.submit(() -> {
                Thread.sleep(200); // Імітація роботи
                return "Task " + taskId + " completed by " + Thread.currentThread().getName();
            }));
        }

        // Збираємо результати
        for (Future<String> f : futures) {
            System.out.println(f.get()); // get() блокує потік, поки результат не готовий
        }

        executor.shutdown(); // Обов'язково закриваємо пул
    }

    // --- 2. ConcurrentHashMap ---
    private static void testConcurrentCollection() throws InterruptedException {
        // Звичайна Map (небезпечна для потоків) - призвела б до втрати даних або помилки
        // Map<String, Integer> map = new HashMap<>(); 

        // Потокобезпечна Map
        Map<String, Integer> map = new ConcurrentHashMap<>();

        ExecutorService executor = Executors.newFixedThreadPool(10);

        // 1000 записів додаються паралельно
        for (int i = 0; i < 1000; i++) {
            executor.submit(() -> {
                // merge - атомарна операція: якщо ключа немає, ставить 1, якщо є - додає 1
                map.merge("counter", 1, Integer::sum);
            });
        }

        executor.shutdown();
        executor.awaitTermination(5, TimeUnit.SECONDS);

        System.out.println("Final Value (Очікуємо 1000): " + map.get("counter"));
        System.out.println("ConcurrentHashMap гарантує цілісність даних при записі з багатьох потоків.");
    }

    // --- 3. CompletableFuture ---
    private static void testCompletableFuture() throws ExecutionException, InterruptedException {
        // Задача 1: Отримати ціну товару (асинхронно)
        CompletableFuture<Double> priceTask = CompletableFuture.supplyAsync(() -> {
            try { Thread.sleep(500); } catch (InterruptedException e) { }
            System.out.println("Price calculated...");
            return 100.0;
        });

        // Задача 2: Отримати курс валют (асинхронно)
        CompletableFuture<Double> rateTask = CompletableFuture.supplyAsync(() -> {
            try { Thread.sleep(300); } catch (InterruptedException e) { }
            System.out.println("Rate received...");
            return 1.2;
        });

        // Комбінуємо результати, коли обидва готові (thenCombine)
        CompletableFuture<Double> result = priceTask.thenCombine(rateTask, (price, rate) -> price * rate);

        System.out.println("Final Price in Local Currency: " + result.get());
    }

    // --- 4. Exceptions & Timeouts ---
    private static void testExceptionsAndTimeouts() throws ExecutionException, InterruptedException {
        CompletableFuture<String> future = CompletableFuture.supplyAsync(() -> {
            if (true) throw new RuntimeException("Service unavailable!");
            return "Success";
        }).exceptionally(ex -> {
            // Обробка винятку: повертаємо дефолтне значення
            System.out.println("Exception caught: " + ex.getMessage());
            return "Default Value";
        });

        System.out.println("Result: " + future.get());
    }

    // --- 5. Scalability ---
    private static void testScalability() throws InterruptedException {
        int[] taskCounts = {10, 100, 1000, 10000};

        // Work-stealing pool краще підходить для великої кількості малих задач
        ExecutorService executor = Executors.newWorkStealingPool();

        for (int count : taskCounts) {
            long start = System.nanoTime();
            CountDownLatch latch = new CountDownLatch(count); // Щоб дочекатися всіх задач

            for (int i = 0; i < count; i++) {
                executor.submit(() -> {
                    Math.pow(10, 5); // Якась легка робота
                    latch.countDown();
                });
            }

            latch.await();
            long end = System.nanoTime();
            System.out.printf("Tasks: %-6d | Time: %6d us | Avg: %.2f us/task%n",
                    count, (end - start) / 1000, (double)(end - start) / 1000 / count);
        }
        executor.shutdown();
    }
}