package ru.brontoder.asyncjob.dto;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.UUID;

public record TaskEventDto(UUID eventId, String name, long duration) {

    private static final char SEPARATOR = '\u0000';

    // Канонический вид: name + разделитель + duration, UTF-8, SHA-256, hex в нижнем регистре.
    public String contentHash() {
        String canonical = name + SEPARATOR + duration;
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            // SHA-256 есть в каждой JVM, это не ошибка данных.
            throw new IllegalStateException("SHA-256 недоступен", e);
        }
    }
}