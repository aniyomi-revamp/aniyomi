package eu.kanade.tachiyomi.data.sync

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.security.KeyFactory
import java.security.KeyPair
import java.security.KeyPairGenerator
import java.security.MessageDigest
import java.security.PrivateKey
import java.security.PublicKey
import java.security.Signature
import java.security.spec.PKCS8EncodedKeySpec
import java.security.spec.X509EncodedKeySpec
import java.util.Base64

object SyncCrypto {

    private const val ALGORITHM = "RSA"
    private const val SIGNATURE_ALGORITHM = "SHA256withRSA"
    private const val KEY_SIZE = 2048

    suspend fun generateKeyPair(): KeyPair = withContext(Dispatchers.Default) {
        val generator = KeyPairGenerator.getInstance(ALGORITHM)
        generator.initialize(KEY_SIZE)
        generator.generateKeyPair()
    }

    fun encodePublicKey(publicKey: PublicKey): String {
        return Base64.getEncoder().encodeToString(publicKey.encoded)
    }

    fun encodePrivateKey(privateKey: PrivateKey): String {
        return Base64.getEncoder().encodeToString(privateKey.encoded)
    }

    suspend fun decodePublicKey(base64: String): PublicKey = withContext(Dispatchers.Default) {
        val bytes = Base64.getDecoder().decode(base64)
        val spec = X509EncodedKeySpec(bytes)
        KeyFactory.getInstance(ALGORITHM).generatePublic(spec)
    }

    suspend fun decodePrivateKey(base64: String): PrivateKey = withContext(Dispatchers.Default) {
        val bytes = Base64.getDecoder().decode(base64)
        val spec = PKCS8EncodedKeySpec(bytes)
        KeyFactory.getInstance(ALGORITHM).generatePrivate(spec)
    }

    fun calculateFingerprint(publicKeyBase64: String): String {
        if (publicKeyBase64.isBlank()) return ""
        return try {
            val bytes = Base64.getDecoder().decode(publicKeyBase64)
            val digest = MessageDigest.getInstance("SHA-256").digest(bytes)
            digest.take(8).joinToString("") { "%02x".format(it) }
        } catch (_: Exception) {
            publicKeyBase64.take(8)
        }
    }

    suspend fun sign(data: ByteArray, privateKey: PrivateKey): String = withContext(Dispatchers.Default) {
        val signature = Signature.getInstance(SIGNATURE_ALGORITHM)
        signature.initSign(privateKey)
        signature.update(data)
        Base64.getEncoder().encodeToString(signature.sign())
    }

    suspend fun verify(data: ByteArray, signatureBase64: String, publicKey: PublicKey): Boolean = withContext(Dispatchers.Default) {
        try {
            val signature = Signature.getInstance(SIGNATURE_ALGORITHM)
            signature.initVerify(publicKey)
            signature.update(data)
            val signatureBytes = Base64.getDecoder().decode(signatureBase64)
            signature.verify(signatureBytes)
        } catch (_: Exception) {
            false
        }
    }

    fun generateNonce(): String {
        val randomBytes = ByteArray(32)
        java.security.SecureRandom().nextBytes(randomBytes)
        return Base64.getEncoder().encodeToString(randomBytes)
    }
}
