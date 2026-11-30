package com.nhannv.p2p.util;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Trình quản lý luồng tập trung cho toàn bộ ứng dụng (Centralized Executor Service).
 * Đảm bảo các luồng nền là Daemon, có đặt tên rõ ràng theo mục đích, và được shutdown an toàn khi tắt app.
 */
public final class AppThreadPool {

    private static final Logger LOG = Logger.getLogger(AppThreadPool.class.getName());

    private static final ExecutorService COMMON_POOL = Executors.newCachedThreadPool(new NamedThreadFactory("p2p-common-worker"));
    private static final ScheduledExecutorService SCHEDULER = Executors.newScheduledThreadPool(2, new NamedThreadFactory("p2p-scheduler"));

    private AppThreadPool() {
    }

    public static ExecutorService commonPool() {
        return COMMON_POOL;
    }

    public static ScheduledExecutorService scheduler() {
        return SCHEDULER;
    }

    public static void execute(Runnable task) {
        COMMON_POOL.execute(task);
    }

    public static void shutdownAll() {
        COMMON_POOL.shutdownNow();
        SCHEDULER.shutdownNow();
        try {
            if (!COMMON_POOL.awaitTermination(1, TimeUnit.SECONDS)) {
                LOG.fine("COMMON_POOL chưa dừng hẳn trong 1s.");
            }
            if (!SCHEDULER.awaitTermination(1, TimeUnit.SECONDS)) {
                LOG.fine("SCHEDULER chưa dừng hẳn trong 1s.");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public static class NamedThreadFactory implements ThreadFactory {
        private final String prefix;
        private final AtomicInteger counter = new AtomicInteger(1);

        public NamedThreadFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(r, prefix + "-" + counter.getAndIncrement());
            t.setDaemon(true);
            return t;
        }
    }
}
