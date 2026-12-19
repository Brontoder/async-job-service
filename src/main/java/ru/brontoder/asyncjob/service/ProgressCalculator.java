package ru.brontoder.asyncjob.service;

public final class ProgressCalculator {

    private ProgressCalculator() {
    }

    /** Процент выполнения по прошедшему и полному времени, всегда в диапазоне 0..100. */
    public static int percent(long elapsedMs, long totalMs) {
        if (totalMs <= 0) {
            return 100;               // нулевая длительность: работа уже сделана, деления нет
        }
        if (elapsedMs <= 0) {
            return 0;
        }
        if (elapsedMs >= totalMs) {
            return 100;
        }
        int value = (int) (elapsedMs * 100.0 / totalMs);
        return Math.min(value, 99);   // 100 только при полном завершении
    }

    /** Прогресс не уменьшается: берём большее из сохранённого и рассчитанного. */
    public static int nonDecreasing(int previous, int calculated) {
        int clamped = Math.max(0, Math.min(calculated, 100));
        return Math.max(previous, clamped);
    }
}