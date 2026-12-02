
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

public class Actor {

    static final class MiniLogger {
        final LinkedBlockingQueue<String> inbox = new LinkedBlockingQueue<>();
        final List<String> lines = new ArrayList<>();
        final Thread worker = new Thread(this::loop, "міні-лог");

        MiniLogger() {
            worker.setDaemon(true);
            worker.start();
        }

        void send(String s) {
            inbox.add(s);
        }

        private void loop() {
            try {
                for (String s = inbox.take(); !s.equals("СТОП"); s = inbox.take()) {
                    lines.add(s.toUpperCase());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    record Msg(boolean increment, CompletableFuture<Integer> answer) {}

    static final class CounterActor {

        final LinkedBlockingQueue<Msg> inbox = new LinkedBlockingQueue<>();
        private int state = 0;
        private final Set<String> touchedBy = ConcurrentHashMap.newKeySet();
        final Thread worker = new Thread(this::loop, "актор");
        volatile boolean running = true;

        CounterActor() {
            worker.setDaemon(true);
            worker.start();
        }

        void bump() {
            touchedBy.add(Thread.currentThread().getName());
            state++;
        }

        int read() {
            touchedBy.add(Thread.currentThread().getName());
            return state;
        }

        Set<String> touchedBy() {
            return touchedBy;
        }

        void inc() {
            inbox.add(new Msg(true, null));
        }

        Future<Integer> get() {
            CompletableFuture<Integer> answer = new CompletableFuture<>();
            inbox.add(new Msg(false, answer));
            return answer;
        }

        private void handle(Msg m) {
            if (m.increment()) {
                bump();
            } else {
                m.answer().complete(read());
            }
        }

        private void loop() {
            try {
                while (running) {
                    handle(inbox.take());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        void stop() {
            running = false;
            worker.interrupt();
        }
    }

    static final class RacyCounter {
        private int count = 0;

        void inc() {
            int v = count;
            Thread.onSpinWait();
            count = v + 1;
        }

        int get() {
            return count;
        }
    }

    static void load(int n, int perThread, Runnable inc) {
        Thread[] ts = new Thread[n];

        for (int i = 0; i < n; i++) {
            ts[i] = new Thread(() -> {
                for (int k = 0; k < perThread; k++) {
                    inc.run();
                }
            }, "load-" + i);

            ts[i].setDaemon(true);
            ts[i].start();
        }

        for (Thread t : ts) {
            try {
                t.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    static int value(Future<Integer> f) {
        try {
            return f == null ? -1 : f.get(2, TimeUnit.SECONDS);
        } catch (Throwable t) {
            return -1;
        }
    }

    public static void main(String[] args) throws InterruptedException {
        watchdog(20_000);

        MiniLogger log = new MiniLogger();

        for (String s : List.of("альфа", "бета", "гама", "СТОП")) {
            log.send(s);
        }

        log.worker.join(1000);

        System.out.println("MiniLogger: " + log.lines + "\n");

        System.out.println("8 потоків по 5000 інкрементів, очікуємо 40000.");

        RacyCounter racy = new RacyCounter();
        load(8, 5000, racy::inc);

        System.out.println("  без актора: " + racy.get());

        CounterActor actor = new CounterActor();

        load(8, 5000, actor::inc);

        System.out.println("  з актором:  " + value(actor.get()));
        System.out.println("  до стану зверталися потоки: " + actor.touchedBy()
                + "   (має бути тільки [актор])");

        actor.stop();

        System.out.println("\nget() відповідає на своєму місці в черзі, а не в кінці:");

        CounterActor a = new CounterActor();

        a.inc();
        a.inc();

        Future<Integer> mid = a.get();

        for (int i = 0; i < 5000; i++) {
            a.inc();
        }

        System.out.println("  два inc(), потім get(), потім ще 5000 inc() -> "
                + value(mid) + " (має бути 2)");

        System.out.println("  а в кінці черги: " + value(a.get()) + " (має бути 5002)");

        a.stop();
    }

    static void watchdog(long limitMs) {
        Thread w = new Thread(() -> {
            try {
                Thread.sleep(limitMs);
            } catch (InterruptedException e) {
                return;
            }

            System.out.println("\nВАРТОВИЙ: " + limitMs + " мс без завершення.");
            System.out.println("Найчастіше так буває, коли loop() не бере повідомлення з inbox");
            System.out.println("або get() ніколи не завершує свій CompletableFuture.");

            System.out.flush();
            Runtime.getRuntime().halt(1);
        }, "вартовий");

        w.setDaemon(true);
        w.start();
    }
}
