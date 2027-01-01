package com.recoveryguard.security;

import javax.crypto.Cipher;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Objects;

/**
 * Passphrase-based authenticated encryption for portable evidence exports.
 *
 * <p>Format: 8-byte ASCII magic {@code RGXENC1\n}, 16-byte random salt,
 * 12-byte random GCM IV, then AES-256-GCM ciphertext with a 128-bit tag.
 * The key is derived with PBKDF2-HMAC-SHA256. Tampered input, wrong
 * passphrases, and malformed headers fail closed without returning plaintext.
 * Database file encryption is a deployment-volume responsibility; this class
 * protects exported evidence and is also used for encrypted export round trips.</p>
 */
public final class EvidenceEncryption {
    private static final byte[] MAGIC = "RGXENC1\n".getBytes(StandardCharsets.US_ASCII);
    private static final int SALT_BYTES = 16;
    private static final int IV_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final int ITERATIONS = 210_000;
    private static final int KEY_BITS = 256;
    private static final int MAX_INPUT_BYTES = 256 * 1024 * 1024;
    private static final SecureRandom RANDOM = new SecureRandom();

    private EvidenceEncryption() { }

    /** Returns true when the bytes carry the supported encrypted-export magic header. */
    public static boolean isEncrypted(byte[] data) {
        return data != null && data.length >= MAGIC.length
                && constantTimeEquals(MAGIC, 0, data, 0, MAGIC.length);
    }

    public static byte[] encrypt(byte[] plaintext, char[] passphrase) {
        Objects.requireNonNull(plaintext, "plaintext is required");
        validatePassphrase(passphrase);
        if (plaintext.length > MAX_INPUT_BYTES) {
            throw new IllegalArgumentException("input exceeds the supported encryption size limit");
        }
        byte[] salt = randomBytes(SALT_BYTES);
        byte[] iv = randomBytes(IV_BYTES);
        PBEKeySpec spec = new PBEKeySpec(passphrase, salt, ITERATIONS, KEY_BITS);
        try {
            SecretKeySpec key = deriveKey(spec);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, iv));
            byte[] ciphertext = cipher.doFinal(plaintext);
            byte[] result = new byte[MAGIC.length + SALT_BYTES + IV_BYTES + ciphertext.length];
            System.arraycopy(MAGIC, 0, result, 0, MAGIC.length);
            System.arraycopy(salt, 0, result, MAGIC.length, SALT_BYTES);
            System.arraycopy(iv, 0, result, MAGIC.length + SALT_BYTES, IV_BYTES);
            System.arraycopy(ciphertext, 0, result,
                    MAGIC.length + SALT_BYTES + IV_BYTES, ciphertext.length);
            return result;
        } catch (GeneralSecurityException exception) {
            throw new IllegalStateException("Evidence encryption is not available", exception);
        } finally {
            spec.clearPassword();
        }
    }

    public static byte[] decrypt(byte[] encrypted, char[] passphrase) {
        Objects.requireNonNull(encrypted, "encrypted input is required");
        validatePassphrase(passphrase);
        if (encrypted.length > MAX_INPUT_BYTES) {
            throw new IllegalArgumentException("input exceeds the supported encryption size limit");
        }
        int headerLength = MAGIC.length + SALT_BYTES + IV_BYTES;
        if (encrypted.length <= headerLength
                || !constantTimeEquals(MAGIC, 0, encrypted, 0, MAGIC.length)) {
            throw new EvidenceEncryptionException(
                    "Encrypted evidence header is missing, unsupported, or truncated");
        }
        byte[] salt = Arrays.copyOfRange(encrypted, MAGIC.length, MAGIC.length + SALT_BYTES);
        byte[] iv = Arrays.copyOfRange(encrypted, MAGIC.length + SALT_BYTES, headerLength);
        PBEKeySpec spec = new PBEKeySpec(passphrase, salt, ITERATIONS, KEY_BITS);
        try {
            SecretKeySpec key = deriveKey(spec);
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, iv));
            return cipher.doFinal(encrypted, headerLength, encrypted.length - headerLength);
        } catch (javax.crypto.AEADBadTagException exception) {
            throw new EvidenceEncryptionException(
                    "Encrypted evidence could not be authenticated; wrong key or modified data");
        } catch (GeneralSecurityException exception) {
            throw new EvidenceEncryptionException("Encrypted evidence could not be decrypted");
        } finally {
            spec.clearPassword();
        }
    }

    /** Re-encrypts an existing ciphertext from one key to a new key. */
    public static byte[] rotate(byte[] encrypted, char[] oldPassphrase, char[] newPassphrase) {
        validatePassphrase(newPassphrase);
        byte[] plaintext = decrypt(encrypted, oldPassphrase);
        try {
            return encrypt(plaintext, newPassphrase);
        } finally {
            Arrays.fill(plaintext, (byte) 0);
        }
    }

    /** Reads a passphrase from the first line of a restricted key file. */
    public static char[] readPassphrase(Path keyFile) {
        Objects.requireNonNull(keyFile, "keyFile is required");
        try {
            String value = Files.readString(keyFile, StandardCharsets.UTF_8);
            String firstLine = value.lines().findFirst().orElse("");
            if (firstLine.isBlank()) {
                throw new IllegalArgumentException("key file is empty");
            }
            return firstLine.toCharArray();
        } catch (IOException exception) {
            throw new IllegalArgumentException("could not read key material file");
        }
    }

    /** Reads a passphrase from an environment variable without logging it. */
    public static char[] passphraseFromEnvironment(String variableName) {
        if (variableName == null || variableName.isBlank()) {
            throw new IllegalArgumentException("key environment variable name is required");
        }
        String value = System.getenv(variableName);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("key environment variable is not set: " + variableName);
        }
        return value.toCharArray();
    }

    private static SecretKeySpec deriveKey(PBEKeySpec spec) throws GeneralSecurityException {
        byte[] encoded = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256")
                .generateSecret(spec).getEncoded();
        try {
            return new SecretKeySpec(encoded, "AES");
        } finally {
            Arrays.fill(encoded, (byte) 0);
        }
    }

    private static void validatePassphrase(char[] passphrase) {
        if (passphrase == null || passphrase.length < 8) {
            throw new IllegalArgumentException(
                    "encryption passphrase must be at least 8 characters");
        }
    }

    private static byte[] randomBytes(int length) {
        byte[] bytes = new byte[length];
        RANDOM.nextBytes(bytes);
        return bytes;
    }

    private static boolean constantTimeEquals(byte[] left, int leftOffset,
                                              byte[] right, int rightOffset, int length) {
        if (left.length < leftOffset + length || right.length < rightOffset + length) {
            return false;
        }
        int difference = 0;
        for (int index = 0; index < length; index++) {
            difference |= left[leftOffset + index] ^ right[rightOffset + index];
        }
        return difference == 0;
    }

    /** Raised when encrypted evidence cannot be authenticated or decrypted. */
    public static final class EvidenceEncryptionException extends RuntimeException {
        public EvidenceEncryptionException(String message) {
            super(message);
        }
    }
}
