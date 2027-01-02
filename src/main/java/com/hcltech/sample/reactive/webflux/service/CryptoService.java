package com.hcltech.sample.reactive.webflux.service;

import com.hcltech.sample.reactive.webflux.exception.CryptoException;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import javax.crypto.*;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidAlgorithmParameterException;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.spec.InvalidKeySpecException;
import java.util.Base64;

/**
 * CAUTION: This crypto service is created for demo purpose, no way we are suggesting that this is the best
 * crypto techniques for production use.
 */
@Service
@Slf4j
public final class CryptoService {
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();
    private static final int SALT_LENGTH = 16;
    private static final int IV_LENGTH = 12;
    private static final String CIPHER_ALGORITHM = "AES/GCM/NoPadding";
    private static final String PBKDF2_ALGORITHM = "PBKDF2WithHmacSHA256";
    private static final int PBKDF2_ITERATIONS = 210_000;   // deliberately expensive: this is the CPU work
    private static final int GCM_TAG = 16;
    private static final int DECODED_MESSAGE_MIN_LENGTH = SALT_LENGTH + IV_LENGTH + GCM_TAG + 1; // 1 represent at least 1 byte of cipher text

    public String encrypt(@NonNull String message, @NonNull String password) {
        if (message.isBlank() || password.isBlank()) {
            throw new IllegalArgumentException("Message or password must not be blank");
        }

        log.info("Starting message encryption...");

        byte[] salt = randomBytes(SALT_LENGTH);
        byte[] iv = randomBytes(IV_LENGTH);

        try {
            Cipher cipher = Cipher.getInstance(CIPHER_ALGORITHM);
            cipher.init(Cipher.ENCRYPT_MODE, deriveKey(password, salt), new GCMParameterSpec(128, iv));
            byte[] cipherText = cipher.doFinal(message.getBytes(StandardCharsets.UTF_8));
            byte[] encryptedMessage = ByteBuffer.allocate(SALT_LENGTH + IV_LENGTH + cipherText.length)
                    .put(salt)
                    .put(iv)
                    .put(cipherText)
                    .array();
            return Base64.getEncoder().encodeToString(encryptedMessage);
        } catch (NoSuchAlgorithmException | NoSuchPaddingException |
                 InvalidKeyException | InvalidAlgorithmParameterException | BadPaddingException
                 | IllegalBlockSizeException e) {
            throw new CryptoException("Failed to encrypt message", e);
        }
    }

    public String decrypt(@NonNull String cipherText, @NonNull String password) {
        log.info("Starting message decryption...");
        if (cipherText.isBlank() || password.isBlank()) {
            throw new IllegalArgumentException("Cipher text or password must not be blank");
        }

        ByteBuffer buffer = ByteBuffer.wrap(decodeCipherText(cipherText));
        byte[] salt = new byte[SALT_LENGTH];
        byte[] iv = new byte[IV_LENGTH];
        buffer.get(salt);
        buffer.get(iv);
        byte[] cipherBytes = new byte[buffer.remaining()];
        buffer.get(cipherBytes);

        try {
            Cipher cipher = Cipher.getInstance(CIPHER_ALGORITHM);
            cipher.init(Cipher.DECRYPT_MODE, deriveKey(password, salt), new GCMParameterSpec(128, iv));
            byte[] decrypted = cipher.doFinal(cipherBytes);
            return new String(decrypted, StandardCharsets.UTF_8);
        } catch (NoSuchAlgorithmException | NoSuchPaddingException |
                 InvalidKeyException | InvalidAlgorithmParameterException | BadPaddingException
                 | IllegalBlockSizeException e) {
            throw new CryptoException("Failed to decrypt message", e);
        }
    }

    private byte[] decodeCipherText(String cipherText) {
        byte[] decodedMessage = Base64.getDecoder().decode(cipherText);
        if (decodedMessage.length < DECODED_MESSAGE_MIN_LENGTH) {
            throw new IllegalArgumentException("Cipher text is too short to be valid");
        }
        return decodedMessage;
    }

    private SecretKey deriveKey(String password, byte[] salt) {
        PBEKeySpec spec = new PBEKeySpec(password.toCharArray(), salt, PBKDF2_ITERATIONS, 256);

        try {
            byte[] key = SecretKeyFactory.getInstance(PBKDF2_ALGORITHM).generateSecret(spec).getEncoded();
            return new SecretKeySpec(key, "AES");
        } catch (NoSuchAlgorithmException | InvalidKeySpecException e) {
            throw new CryptoException("Failed to derive key", e);
        }
    }

    private byte[] randomBytes(int length) {
        byte[] bytes = new byte[length];
        SECURE_RANDOM.nextBytes(bytes);
        return bytes;
    }
}
