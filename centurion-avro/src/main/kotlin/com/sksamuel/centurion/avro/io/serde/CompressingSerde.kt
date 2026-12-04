package com.sksamuel.centurion.avro.io.serde

import org.apache.avro.file.Codec
import java.nio.ByteBuffer

/**
 * A [CompressingSerde] wraps another [Serde] applying compression after serialization,
 * and applying decompression before deserialization, using avro [Codec]s.
 *
 * Note: Compression is not super effective on objects with low repeatabilty of strings.
 *
 * Avro [Codec] instances are stateful (eg they reuse a Deflater and output buffer between calls) and
 * are not thread-safe, so calls to the codec are serialized on the codec instance. The wrapped
 * [serde] is invoked outside the lock. Instances of this class are therefore thread-safe provided
 * the delegate [serde] is thread-safe.
 *
 * @param codec the Avro [Codec] to use for compression.
 * @param serde the delegate [Serde].
 */
class CompressingSerde<T : Any>(
   private val codec: Codec,
   private val serde: Serde<T>,
) : Serde<T> {

   override fun serialize(obj: T): ByteArray {
      val bytes = serde.serialize(obj)
      // the returned buffer may be backed by the codec's internal (reused) buffer,
      // so it must be copied out before the lock is released
      return synchronized(codec) {
         val compressed = codec.compress(ByteBuffer.wrap(bytes))
         val b = ByteArray(compressed.remaining())
         compressed.get(b)
         b
      }
   }

   override fun deserialize(bytes: ByteArray): T {
      val b = synchronized(codec) {
         val decompressed = codec.decompress(ByteBuffer.wrap(bytes))
         val b = ByteArray(decompressed.remaining())
         decompressed.get(b)
         b
      }
      return serde.deserialize(b)
   }
}
