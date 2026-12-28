package com.opus.airvia

import java.io.OutputStream
import java.net.ServerSocket
import java.net.Socket
import java.security.MessageDigest
import java.security.SecureRandom
import kotlin.concurrent.thread

/**
 * Local HTTP server that serves the live capture as an endless WAV
 * stream (44.1 kHz stereo PCM16) on [PORT] — the feed DLNA renderers and
 * Chromecast pull from. Each client gets its own [BroadcastCapture]
 * consumer, so HTTP clients never disturb the AirPlay sessions.
 *
 * The WAV header uses the 0xFFFFFFFF RIFF/data sizes of a streaming WAV;
 * ffmpeg-based renderers (Sonos, most DLNA stacks) play it indefinitely.
 *
 * Hardened fork: the stream lives under a random per-session token path
 * (/<token>/stream.wav, regenerated on every [start]) so other devices
 * on the LAN cannot pull the captured audio by guessing a fixed URL.
 * The server is also started lazily by the service — only when a
 * DLNA/Chromecast session actually asks for [streamUrl] — so an
 * AirPlay-only cast never opens this port at all.
 */
class StreamServer(private val broadcast: BroadcastCapture) {
    companion object {
        const val PORT = 8899
        const val PATH = "/stream.wav"
    }

    @Volatile
    private var running = false
    private var serverSocket: ServerSocket? = null
    private val clients = mutableSetOf<Socket>()

    /** Random path token for this server session; empty when stopped. */
    @Volatile
    private var token: String = ""

    fun streamUrl(): String = "http://${NetUtil.localIp()}:$PORT/$token$PATH"

    @Synchronized
    fun start() {
        if (running) return
        token = newToken()
        val ss = try {
            ServerSocket(PORT)
        } catch (e: Exception) {
            LogBus.log("[http] server failed: ${e.message}")
            token = ""
            return
        }
        serverSocket = ss
        running = true
        // Never log the token: diagnostics bundles are user-shareable.
        LogBus.log("[http] stream server on :$PORT (token path)")
        thread(name = "airvia-http") {
            while (running) {
                val client = try {
                    ss.accept()
                } catch (_: Exception) {
                    break
                }
                synchronized(clients) { clients.add(client) }
                thread(name = "airvia-http-client", isDaemon = true) {
                    serve(client)
                }
            }
        }
    }

    private fun newToken(): String {
        val bytes = ByteArray(18) // 144 bits, URL-safe base64 below
        SecureRandom().nextBytes(bytes)
        return java.util.Base64.getUrlEncoder().withoutPadding()
            .encodeToString(bytes)
    }

    private fun serve(client: Socket) {
        try {
            client.tcpNoDelay = true
            // Consume the request headers before replying.
            val input = client.getInputStream()
            val raw = java.io.ByteArrayOutputStream()
            var window = 0L
            var count = 0
            while (true) {
                val b = input.read()
                if (b < 0) return
                raw.write(b)
                count++
                window = ((window shl 8) or b.toLong()) and 0xFFFFFFFFL
                if (window == 0x0D0A0D0AL) break // "\r\n\r\n"
                if (count > 16384) return
            }
            val requestLine = raw.toByteArray().toString(Charsets.US_ASCII)
                .lineSequence().firstOrNull() ?: ""
            // Request target is the second token of "GET <target> HTTP/1.1".
            // Compare the full token path in constant time; log only the
            // outcome, never the target (it carries the token).
            val target = requestLine.split(' ').getOrNull(1) ?: ""
            val path = target.substringBefore('?')
            val expected = "/$token$PATH"
            val authorized = token.isNotEmpty() && MessageDigest.isEqual(
                path.toByteArray(Charsets.US_ASCII),
                expected.toByteArray(Charsets.US_ASCII),
            )
            LogBus.log(
                "[http] ${if (authorized) "stream" else "rejected"} request " +
                    "from ${client.inetAddress?.hostAddress}",
            )
            val out = client.getOutputStream()
            if (!authorized) {
                out.write(
                    ("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                        .toByteArray(Charsets.US_ASCII),
                )
                out.flush()
                return
            }
            out.write(httpHeaders().toByteArray(Charsets.US_ASCII))
            out.write(wavHeader())
            out.flush()
            streamAudio(out)
        } catch (_: Exception) {
            // client went away
        } finally {
            synchronized(clients) { clients.remove(client) }
            try { client.close() } catch (_: Exception) {}
        }
    }

    private fun streamAudio(out: OutputStream) {
        val consumer = broadcast.newConsumer()
        val byteBuf = ByteArray(352 * 2 * 2 * 4)
        while (running && !broadcast.finished) {
            val frames = consumer.readFrames(352 * 4, 1000)
            if (frames.isEmpty()) continue
            var bytes = 0
            for (s in frames) {
                byteBuf[bytes++] = (s.toInt() and 0xFF).toByte()
                byteBuf[bytes++] = ((s.toInt() shr 8) and 0xFF).toByte()
            }
            out.write(byteBuf, 0, bytes)
            out.flush()
        }
    }

    fun stop() {
        running = false
        token = ""
        try { serverSocket?.close() } catch (_: Exception) {}
        serverSocket = null
        synchronized(clients) {
            for (c in clients) try { c.close() } catch (_: Exception) {}
            clients.clear()
        }
    }

    private fun httpHeaders(): String =
        "HTTP/1.1 200 OK\r\n" +
            "Content-Type: audio/wav\r\n" +
            "Cache-Control: no-cache\r\n" +
            "Connection: close\r\n" +
            "\r\n"

    /** Canonical 44-byte WAV header with streaming (max) sizes. */
    private fun wavHeader(): ByteArray {
        val sampleRate = broadcast.sampleRate
        val channels = 2
        val bits = 16
        val byteRate = sampleRate * channels * bits / 8
        val blockAlign = channels * bits / 8
        val h = ByteArray(44)
        fun putStr(off: Int, s: String) {
            for (i in s.indices) h[off + i] = s[i].code.toByte()
        }
        fun putU32(off: Int, v: Long) {
            for (i in 0..3) h[off + i] = ((v shr (8 * i)) and 0xFF).toByte()
        }
        fun putU16(off: Int, v: Int) {
            h[off] = (v and 0xFF).toByte()
            h[off + 1] = ((v shr 8) and 0xFF).toByte()
        }
        putStr(0, "RIFF")
        putU32(4, 0xFFFFFFFFL)
        putStr(8, "WAVE")
        putStr(12, "fmt ")
        putU32(16, 16)
        putU16(20, 1) // PCM
        putU16(22, channels)
        putU32(24, sampleRate.toLong())
        putU32(28, byteRate.toLong())
        putU16(32, blockAlign)
        putU16(34, bits)
        putStr(36, "data")
        putU32(40, 0xFFFFFFFFL)
        return h
    }
}
