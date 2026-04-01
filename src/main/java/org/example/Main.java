package org.example;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;


class CustomProcessContext {
    private volatile int counter;
    public CustomProcessContext(int counter) {
        this.counter = counter;
    }

    public void increment() {
        synchronized (this) {
            this.counter += 1;
        }
    }

    public String getCounter() {
        return String.valueOf(counter);
    }
}

class AtomicProcessContext {
    private final AtomicInteger counter;

    public AtomicProcessContext(int counter) {
        this.counter = new AtomicInteger(counter);
    }

    public void increment() {
        this.counter.incrementAndGet();
    }

    public String getCounter() {
        return String.valueOf(this.counter.get());
    }
}

class MyThread extends Thread {
    CustomProcessContext cxt;
    public MyThread(String name, CustomProcessContext cxt) {
        this.setName(name);
        this.cxt = cxt;
    }

    @Override
    public void run() {
        System.out.println("Prev thread cxt counter -> " + this.cxt.getCounter());
        System.out.println("Current thread name -> " + this.getName());

        try {
            Thread.sleep(5000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        this.cxt.increment();

        System.out.println("Current thread cxt counter -> " + this.cxt.getCounter());
    }
}

class ExecutorController {
    private static ExecutorController instance;
    private final ExecutorService executorService;

    private ExecutorController() {
        this.executorService = Executors.newFixedThreadPool(10);
    }

    public static synchronized ExecutorController getInstance() {
        if (ExecutorController.instance == null) {
            ExecutorController.instance = new ExecutorController();
        }

        return ExecutorController.instance;
    }

    public <T, R> CompletableFuture<R> submitThreadWithResult(
            Supplier<T> task,
            Function<T, R> callback
    ) {
        return CompletableFuture.supplyAsync(task, this.executorService).thenApply(callback);
    }

    public <T> CompletableFuture<Void> submitThread(Runnable toRun) {
        return CompletableFuture.runAsync(toRun);
    }
}

public class Main {
    public static void main(String[] args) throws InterruptedException {
        // Тут смотрю обычный запуск двух потоков с общим контекстом.
        CustomProcessContext cxt = runBasicThreadTest();

        // Тут смотрю запуск задач через executor и callback.
        ExecutorController controller = ExecutorController.getInstance();
        runExecutorTest(controller, cxt);

        // Тут смотрю пример дедлока на двух lock-объектах.
        runDeadlockDemo(controller);

        // Тут смотрю пример livelock на ReentrantLock.
        runLivelockDemo(controller);

        // Тут смотрю тот же счетчик, но уже через AtomicInteger.
        runAtomicCounterDemo(controller);
    }

    private static CustomProcessContext runBasicThreadTest() throws InterruptedException {
        CustomProcessContext cxt = new CustomProcessContext(0);
        MyThread t1 = new MyThread("First Thread", cxt);
        MyThread t2 = new MyThread("Second Thread", cxt);

        t1.start();
        t2.start();

        t1.join();
        t2.join();

        System.out.println("Expected counter value -> 2");
        System.out.println("Current counter value -> " + t2.cxt.getCounter());

        return cxt;
    }

    private static void runExecutorTest(ExecutorController controller, CustomProcessContext cxt) {
        System.out.println("--- Запуск асинхронного теста ---");

        CompletableFuture<Void> task1 = controller.submitThread(() -> {
            cxt.increment();
            System.out.println("[Thread 1] Iнкремент выполнен. Текущий счет: " + cxt.getCounter());
        });

        CompletableFuture<String> task2 = controller.submitThreadWithResult(
                () -> {
                    cxt.increment();
                    return Integer.parseInt(cxt.getCounter());
                },
                (count) -> {
                    return "Отформатированный результат из Callback: >>> " + count + " <<<";
                }
        );

        task2.thenAccept(System.out::println);

        CompletableFuture.allOf(task1, task2).join();

        System.out.println("--- Финал ---");
        System.out.println("Iтоговое значение счетчика: " + cxt.getCounter());
    }

    private static void runDeadlockDemo(ExecutorController controller) {
        System.out.println("--- Запуск асинхронного теста ---");

        Object lock1 = new Object();
        Object lock2 = new Object();

        CompletableFuture<Void> deadlockThread1 = controller.submitThread(() -> {
            synchronized (lock1) {
                System.out.println("Залочил объект lock1");
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                synchronized (lock2) {
                    System.out.println("Залочил объект lock2");
                }
            }
        });

        CompletableFuture<Void> deadlockThread2 = controller.submitThread(() -> {
            synchronized (lock2) {
                System.out.println("Залочил объект lock2");
                try {
                    Thread.sleep(5000);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
                synchronized (lock1) {
                    System.out.println("Залочил объект lock1");
                }
            }
        });
    }

    private static void runLivelockDemo(ExecutorController controller) {
        final Lock liveLock1 = new ReentrantLock();
        final Lock liveLock2 = new ReentrantLock();

        CompletableFuture<Void> livelockThread1 = controller.submitThread(() -> {
            while (true) {
                liveLock1.tryLock();
                System.out.println("Захватил первый поток");

                try {
                    Thread.sleep(3000);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }

                if (liveLock2.tryLock()) {
                    System.out.println("Захватил оба потока");
                    break;
                } else {
                    liveLock1.unlock();
                }
            }
        });

        CompletableFuture<Void> livelockThread2 = controller.submitThread(() -> {
            while (true) {
                liveLock2.tryLock();
                System.out.println("Захватил первый поток");

                try {
                    Thread.sleep(3000);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }

                if (liveLock1.tryLock()) {
                    System.out.println("Захватил оба потока");
                    break;
                } else {
                    liveLock2.unlock();
                }
            }
        });
    }

    private static void runAtomicCounterDemo(ExecutorController controller) {
        System.out.println("--- AtomicInteger demo ---");

        AtomicProcessContext cxt = new AtomicProcessContext(0);

        CompletableFuture<Void> task1 = controller.submitThread(() -> {
            cxt.increment();
            System.out.println("[Atomic Thread 1] Счетчик после инкремента: " + cxt.getCounter());
        });

        CompletableFuture<Void> task2 = controller.submitThread(() -> {
            cxt.increment();
            System.out.println("[Atomic Thread 2] Счетчик после инкремента: " + cxt.getCounter());
        });

        CompletableFuture<Void> task3 = controller.submitThread(() -> {
            cxt.increment();
            System.out.println("[Atomic Thread 3] Счетчик после инкремента: " + cxt.getCounter());
        });

        CompletableFuture.allOf(task1, task2, task3).join();

        System.out.println("Expected atomic counter value -> 3");
        System.out.println("Current atomic counter value -> " + cxt.getCounter());
    }
}