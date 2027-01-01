package com.recoveryguard.security;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.*;

class EvidenceEncryptionTest {
    private static final char[] KEY = "correct-horse-battery-staple".toCharArray();
    private static final char[] WRONG = "wrong-horse-battery-staple".toCharArray();

    @Test
    void encryptsAndDecryptsEvidenceRoundTripWithFreshNonce() {
        byte[] plaintext = "{\"investigation\":\"evidence\"}".getBytes(StandardCharsets.UTF_8);
        byte[] first = EvidenceEncryption.encrypt(plaintext, KEY);
        byte[] second = EvidenceEncryption.encrypt(plaintext, KEY);
        assertTrue(EvidenceEncryption.isEncrypted(first));
        assertTrue(EvidenceEncryption.isEncrypted(second));
        assertFalse(Arrays.equals(first, second));
        assertFalse(new String(first, StandardCharsets.ISO_8859_1).contains("investigation"));
        assertArrayEquals(plaintext, EvidenceEncryption.decrypt(first, KEY));
    }

    @Test
    void rejectsWrongPassphraseAndTamperedCiphertext() {
        byte[] plaintext = "evidence-body".getBytes(StandardCharsets.UTF_8);
        byte[] encrypted = EvidenceEncryption.encrypt(plaintext, KEY);
        assertThrows(EvidenceEncryption.EvidenceEncryptionException.class,
                () -> EvidenceEncryption.decrypt(encrypted, WRONG));

        byte[] tampered = encrypted.clone();
        tampered[tampered.length - 1] ^= 0x01;
        assertThrows(EvidenceEncryption.EvidenceEncryptionException.class,
                () -> EvidenceEncryption.decrypt(tampered, KEY));
    }

    @Test
    void rejectsTruncatedHeaderAndShortPassphrases() {
        byte[] plaintext = "evidence-body".getBytes(StandardCharsets.UTF_8);
        byte[] encrypted = EvidenceEncryption.encrypt(plaintext, KEY);
        byte[] truncated = Arrays.copyOf(encrypted, 10);
        assertThrows(EvidenceEncryption.EvidenceEncryptionException.class,
                () -> EvidenceEncryption.decrypt(truncated, KEY));
        assertThrows(IllegalArgumentException.class,
                () -> EvidenceEncryption.encrypt(plaintext, "short".toCharArray()));
        assertFalse(EvidenceEncryption.isEncrypted(new byte[]{1, 2, 3}));
    }

    @Test
    void rotatesKeyAndInvalidatesOldKey() {
        byte[] plaintext = "rotate-me".getBytes(StandardCharsets.UTF_8);
        char[] newKey = "another-strong-passphrase".toCharArray();
        byte[] rotated = EvidenceEncryption.rotate(
                EvidenceEncryption.encrypt(plaintext, KEY), KEY, newKey);
        assertArrayEquals(plaintext, EvidenceEncryption.decrypt(rotated, newKey));
        assertThrows(EvidenceEncryption.EvidenceEncryptionException.class,
                () -> EvidenceEncryption.decrypt(rotated, KEY));
    }
}
