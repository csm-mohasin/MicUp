package com.micplugin.audio

import android.content.Context
import android.media.MediaCodec
import android.media.MediaExtractor
import android.media.MediaFormat
import android.net.Uri
import android.util.Log
import kotlinx.coroutines.*
import java.nio.ByteOrder
import kotlin.coroutines.coroutineContext

/**
 * Decodes an audio file the user picks (mp3/m4a/wav/ogg — anything MediaExtractor supports)
 * to mono float PCM at the engine's sample rate, and pushes it into [AudioEngine.pushFileFrames]
 * at roughly real-time pace so the native ring buffer never gets too far ahead.
 *
 * Usage:
 *   val source = FileAudioSource(context, audioEngine)
 *   source.play(uri, loop = true)
 *   ...
 *   source.stop()
 */
class FileAudioSource(
    private val context: Context,
    private val engine: AudioEngine,
) {
    companion object { private const val TAG = "FileAudioSource" }

    private var job: Job? = null
    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())

    @Volatile var isPlaying: Boolean = false
        private set

    /** Starts decoding [uri] and feeding it into the engine as the "microphone" input. */
    fun play(uri: Uri, loop: Boolean = true) {
        stop()
        engine.setFileInputMode(true)
        isPlaying = true
        job = scope.launch {
            try {
                do {
                    decodeAndPump(uri)
                } while (loop && isActive)
            } catch (e: Exception) {
                Log.e(TAG, "File playback failed: $e")
            } finally {
                isPlaying = false
            }
        }
    }

    /** Stops playback and switches the engine back to the live microphone. */
    fun stop() {
        job?.cancel()
        job = null
        isPlaying = false
        engine.setFileInputMode(false)
    }

    // ── Decode loop ──────────────────────────────────────────────────────────
    private suspend fun decodeAndPump(uri: Uri) {
        val targetRate = engine.getSampleRate().takeIf { it > 0 } ?: 48000
        val extractor = MediaExtractor()
        extractor.setDataSource(context, uri, null)

        var trackIndex = -1
        var format: MediaFormat? = null
        for (i in 0 until extractor.trackCount) {
            val f = extractor.getTrackFormat(i)
            val mime = f.getString(MediaFormat.KEY_MIME) ?: continue
            if (mime.startsWith("audio/")) { trackIndex = i; format = f; break }
        }
        if (trackIndex < 0 || format == null) {
            Log.e(TAG, "No audio track found in $uri")
            extractor.release()
            return
        }
        extractor.selectTrack(trackIndex)

        val mime = format.getString(MediaFormat.KEY_MIME)!!
        val srcRate = format.getInteger(MediaFormat.KEY_SAMPLE_RATE)
        val srcChannels = format.getInteger(MediaFormat.KEY_CHANNEL_COUNT)

        val codec = MediaCodec.createDecoderByType(mime)
        codec.configure(format, null, null, 0)
        codec.start()

        val bufferInfo = MediaCodec.BufferInfo()
        var sawInputEOS = false
        var sawOutputEOS = false

        // Resampler state (simple linear interpolation, good enough for voice/music over
        // a lossy voice-chat codec anyway).
        var resamplePos = 0.0
        val ratio = srcRate.toDouble() / targetRate.toDouble()
        var prevSample = 0f

        // Chunk size pushed per call — ~20ms at the engine's rate keeps latency low
        // while not spamming JNI calls.
        val chunkFrames = max(1, targetRate / 50)
        val outChunk = FloatArray(chunkFrames)
        var outChunkPos = 0

        // Real-time pacing: track how many frames we've pushed vs. wall-clock time so a
        // fast decoder doesn't flood the native ring buffer.
        val startNanos = System.nanoTime()
        var framesPushed = 0L

        fun pushFrame(sample: Float) {
            outChunk[outChunkPos++] = sample
            if (outChunkPos == chunkFrames) {
                engine.pushFileFrames(outChunk, chunkFrames)
                outChunkPos = 0
                framesPushed += chunkFrames

                // Pace to real time: sleep if we're more than ~100ms ahead of schedule.
                val elapsedNanos = System.nanoTime() - startNanos
                val scheduledNanos = (framesPushed * 1_000_000_000L) / targetRate
                val aheadNanos = scheduledNanos - elapsedNanos
                if (aheadNanos > 100_000_000L) {
                    Thread.sleep((aheadNanos - 50_000_000L) / 1_000_000L)
                }
            }
        }

        try {
            while (!sawOutputEOS && coroutineContext.isActive) {
                if (!sawInputEOS) {
                    val inIndex = codec.dequeueInputBuffer(10_000)
                    if (inIndex >= 0) {
                        val inBuf = codec.getInputBuffer(inIndex)!!
                        val sampleSize = extractor.readSampleData(inBuf, 0)
                        if (sampleSize < 0) {
                            codec.queueInputBuffer(inIndex, 0, 0, 0, MediaCodec.BUFFER_FLAG_END_OF_STREAM)
                            sawInputEOS = true
                        } else {
                            codec.queueInputBuffer(inIndex, 0, sampleSize, extractor.sampleTime, 0)
                            extractor.advance()
                        }
                    }
                }

                val outIndex = codec.dequeueOutputBuffer(bufferInfo, 10_000)
                if (outIndex >= 0) {
                    val outBuf = codec.getOutputBuffer(outIndex)!!
                    outBuf.order(ByteOrder.LITTLE_ENDIAN)

                    // Decoded PCM is 16-bit signed, interleaved by srcChannels.
                    val shortBuf = outBuf.asShortBuffer()
                    val totalSamples = shortBuf.remaining()
                    val framesInBuf = totalSamples / srcChannels

                    // Downmix to mono as we go, then resample to targetRate via linear interp.
                    val mono = FloatArray(framesInBuf)
                    for (f in 0 until framesInBuf) {
                        var sum = 0f
                        for (c in 0 until srcChannels) sum += shortBuf.get(f * srcChannels + c) / 32768f
                        mono[f] = sum / srcChannels
                    }

                    var i = resamplePos.toInt()
                    while (i < framesInBuf - 1) {
                        val frac = (resamplePos - i).toFloat()
                        val s = mono[i] + (mono[i + 1] - mono[i]) * frac
                        pushFrame(s)
                        prevSample = s
                        resamplePos += ratio
                        i = resamplePos.toInt()
                    }
                    resamplePos -= framesInBuf

                    codec.releaseOutputBuffer(outIndex, false)

                    if (bufferInfo.flags and MediaCodec.BUFFER_FLAG_END_OF_STREAM != 0) {
                        sawOutputEOS = true
                    }
                }
            }
            // Flush any partial chunk with silence so it still gets pushed.
            if (outChunkPos > 0) {
                for (i in outChunkPos until chunkFrames) outChunk[i] = 0f
                engine.pushFileFrames(outChunk, chunkFrames)
            }
        } finally {
            codec.stop()
            codec.release()
            extractor.release()
        }
    }

    private fun max(a: Int, b: Int) = if (a > b) a else b
}
