package com.sksamuel.centurion.avro.io

import com.sksamuel.centurion.avro.io.serde.BinarySerdeFactory
import com.sksamuel.centurion.avro.io.serde.DataSerdeFactory
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.apache.avro.file.CodecFactory
import org.apache.avro.io.DecoderFactory
import org.apache.avro.io.EncoderFactory
import java.nio.ByteBuffer

data class WithByteArray(val bytes: ByteArray, val nullable: ByteArray?)
data class WithByteBuffer(val buffer: ByteBuffer)

class BytesRoundTripTest : FunSpec({

   test("round trip ByteArray fields through BinarySerde") {
      val serde = BinarySerdeFactory().serdeFor(WithByteArray::class)
      val result = serde.deserialize(serde.serialize(WithByteArray(byteArrayOf(1, 2, 3), byteArrayOf(4))))
      result.bytes shouldBe byteArrayOf(1, 2, 3)
      result.nullable shouldBe byteArrayOf(4)
   }

   test("round trip ByteBuffer fields through BinarySerde") {
      val serde = BinarySerdeFactory().serdeFor(WithByteBuffer::class)
      val source = ByteBuffer.wrap(byteArrayOf(9, 1, 2, 3))
      source.position(1)
      serde.deserialize(serde.serialize(WithByteBuffer(source))).buffer shouldBe ByteBuffer.wrap(byteArrayOf(1, 2, 3))
   }

   test("round trip ByteArray fields through DataSerde") {
      val serde = DataSerdeFactory(EncoderFactory.get(), DecoderFactory.get(), CodecFactory.nullCodec())
         .serdeFor(WithByteArray::class)
      val result = serde.deserialize(serde.serialize(WithByteArray(byteArrayOf(1, 2, 3), null)))
      result.bytes shouldBe byteArrayOf(1, 2, 3)
      result.nullable shouldBe null
   }
})
