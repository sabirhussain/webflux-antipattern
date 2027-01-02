package com.hcltech.sample.reactive.webflux.service;

import com.hcltech.sample.reactive.webflux.exception.CryptoException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CryptoServiceTest {

    private static final String MESSAGE = "Top secret message";
    private static final String PASSWORD = "s3cr3t-P@ssw0rd";

    private CryptoService cryptoService;

    @BeforeEach
    void setUp() {
        cryptoService = new CryptoService();
    }

    @Nested
    @DisplayName("encrypt")
    class Encrypt {

        @Test
        @DisplayName("returns non-blank cipher text different from the plain message")
        void shouldReturnCipherTextDifferentFromMessage() {
            // Arrange

            // Act
            String encrypted = cryptoService.encrypt(MESSAGE, PASSWORD);

            // Assert
            assertThat(encrypted).isNotBlank().isNotEqualTo(MESSAGE).doesNotContain(MESSAGE);
        }

        @Test
        @DisplayName("produces different cipher text on each call (random salt/IV)")
        void shouldProduceDifferentCipherTextForSameInputs() {
            // Arrange

            // Act
            String first = cryptoService.encrypt(MESSAGE, PASSWORD);
            String second = cryptoService.encrypt(MESSAGE, PASSWORD);

            // Assert
            assertThat(first).isNotEqualTo(second);
        }

        @Test
        @DisplayName("produces different cipher text for different passwords")
        void shouldProduceDifferentCipherTextForDifferentPasswords() {
            // Arrange

            // Act
            String first = cryptoService.encrypt(MESSAGE, PASSWORD);
            String second = cryptoService.encrypt(MESSAGE, "another-password");

            // Assert
            assertThat(first).isNotEqualTo(second);
        }

        @Test
        @DisplayName("rejects null message")
        void shouldRejectNullMessage() {
            // Act & Assert
            assertThatThrownBy(() -> cryptoService.encrypt(null, PASSWORD))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("message is marked non-null but is null");
        }

        @ParameterizedTest
        @ValueSource(strings = {"", "   "})
        @DisplayName("rejects empty or blank message")
        void shouldRejectInvalidMessage(String message) {
            // Act & Assert
            assertThatThrownBy(() -> cryptoService.encrypt(message, PASSWORD))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Message or password must not be blank");
        }

        @Test
        @DisplayName("rejects null password")
        void shouldRejectNullPassword() {
            // Act & Assert
            assertThatThrownBy(() -> cryptoService.encrypt(MESSAGE, null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("password is marked non-null but is null");
        }

        @ParameterizedTest
        @ValueSource(strings = {"", "   "})
        @DisplayName("rejects empty or blank password")
        void shouldRejectInvalidPassword(String password) {
            // Act & Assert
            assertThatThrownBy(() -> cryptoService.encrypt(MESSAGE, password))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Message or password must not be blank");
        }
    }

    @Nested
    @DisplayName("decrypt")
    class Decrypt {

        @Test
        @DisplayName("restores the original message with the correct password")
        void shouldRestoreOriginalMessage() {
            // Arrange
            String encrypted = cryptoService.encrypt(MESSAGE, PASSWORD);

            // Act
            String decrypted = cryptoService.decrypt(encrypted, PASSWORD);

            // Assert
            assertThat(decrypted).isEqualTo(MESSAGE);
        }

        @ParameterizedTest
        @ValueSource(strings = {"a", "Unicode ✓ héllo 日本語 🔐", "line1\nline2\ttabbed", "Let's meet tomorrow at 9 PM"})
        @DisplayName("round-trips various message contents")
        void shouldRoundTripVariousMessages(String message) {
            // Arrange
            String encrypted = cryptoService.encrypt(message, PASSWORD);

            // Act
            String decrypted = cryptoService.decrypt(encrypted, PASSWORD);

            // Assert
            assertThat(decrypted).isEqualTo(message);
        }

        @Test
        @DisplayName("round-trips a large message")
        void shouldRoundTripLargeMessage() {
            // Arrange
            String largeMessage = "x".repeat(100_000);
            String encrypted = cryptoService.encrypt(largeMessage, PASSWORD);

            // Act
            String decrypted = cryptoService.decrypt(encrypted, PASSWORD);

            // Assert
            assertThat(decrypted).isEqualTo(largeMessage);
        }

        @Test
        @DisplayName("fails with the wrong password")
        void shouldFailWithWrongPassword() {
            // Arrange
            String encrypted = cryptoService.encrypt(MESSAGE, PASSWORD);

            // Act & Assert
            assertThatThrownBy(() -> cryptoService.decrypt(encrypted, "wrong-password"))
                    .isInstanceOf(CryptoException.class)
                    .hasMessage("Failed to decrypt message");
        }

        @Test
        @DisplayName("fails when the cipher text has been tampered with")
        void shouldFailWhenCipherTextTampered() {
            // Arrange
            String encrypted = cryptoService.encrypt(MESSAGE, PASSWORD);
            char last = encrypted.charAt(encrypted.length() - 2);
            char replacement = last == 'A' ? 'B' : 'A';
            String tampered = encrypted.substring(0, encrypted.length() - 2)
                    + replacement + encrypted.substring(encrypted.length() - 1);

            // Act & Assert
            assertThatThrownBy(() -> cryptoService.decrypt(tampered, PASSWORD))
                    .isInstanceOf(CryptoException.class)
                    .hasMessage("Failed to decrypt message");
        }

        @ParameterizedTest
        @ValueSource(strings = {"not-base64!!", "YQ==", "dG9vLXNob3J0"})
        @DisplayName("fails for malformed or truncated cipher text")
        void shouldFailForMalformedCipherText(String malformed) {
            // Act & Assert
            assertThatThrownBy(() -> cryptoService.decrypt(malformed, PASSWORD))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        void shouldRejectNullCipherText() {
            // Act & Assert
            assertThatThrownBy(() -> cryptoService.decrypt(null, PASSWORD))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("cipherText is marked non-null but is null");
        }

        @ParameterizedTest
        @ValueSource(strings = {"", "   "})
        @DisplayName("rejects empty or blank cipher text")
        void shouldRejectNullOrEmptyCipherText(String cipherText) {
            // Act & Assert
            assertThatThrownBy(() -> cryptoService.decrypt(cipherText, PASSWORD))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Cipher text or password must not be blank");
        }

        @Test
        @DisplayName("rejects null password")
        void shouldRejectNullPassword() {
            String encrypted = "some-encrypted-message";
            // Act & Assert
            assertThatThrownBy(() -> cryptoService.decrypt(encrypted, null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("password is marked non-null but is null");
        }

        @ParameterizedTest
        @ValueSource(strings = {"", "   "})
        @DisplayName("rejects empty or blank password")
        void shouldRejectInvalidPassword(String password) {
            String encrypted = "some-encrypted-message";
            // Act & Assert
            assertThatThrownBy(() -> cryptoService.decrypt(encrypted, password))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Cipher text or password must not be blank");
        }
    }
}
