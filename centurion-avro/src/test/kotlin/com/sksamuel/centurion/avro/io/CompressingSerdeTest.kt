package com.sksamuel.centurion.avro.io

import com.sksamuel.centurion.avro.io.serde.BinarySerdeFactory
import com.sksamuel.centurion.avro.io.serde.CompressingSerde
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.apache.avro.file.Codec
import org.apache.avro.file.DeflateCodec
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

data class CompressingPayload(val id: Int, val name: String, val tags: List<String>)

class CompressingSerdeTest : FunSpec({

   fun payload(thread: Int, i: Int) = CompressingPayload(
      id = thread * 100_000 + i,
      name = "name-$thread-$i".repeat(i % 7 + 1),
      tags = List(i % 5) { "tag$it-$thread" },
   )

   fun codecs(): List<Codec> = listOf(DeflateCodec(6), DeflateCodec(1))

   test("round trip") {
      for (codec in codecs()) {
         val serde = CompressingSerde(codec, BinarySerdeFactory().serdeFor(CompressingPayload::class))
         serde.deserialize(serde.serialize(payload(1, 3))) shouldBe payload(1, 3)
      }
   }

   test("a single instance can be used concurrently") {
      for (codec in codecs()) {
         val serde = CompressingSerde(codec, BinarySerdeFactory().serdeFor(CompressingPayload::class))
         val threads = 8
         val pool = Executors.newFixedThreadPool(threads)
         try {
            val futures = (0 until threads).map { t ->
               pool.submit(Callable {
                  var mismatches = 0
                  repeat(500) { i ->
                     val p = payload(t, i)
                     if (serde.deserialize(serde.serialize(p)) != p) mismatches++
                  }
                  mismatches
               })
            }
            futures.sumOf { it.get(2, TimeUnit.MINUTES) } shouldBe 0
         } finally {
            pool.shutdownNow()
         }
      }
   }
})
