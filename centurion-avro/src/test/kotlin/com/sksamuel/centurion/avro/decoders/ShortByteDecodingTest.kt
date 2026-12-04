package com.sksamuel.centurion.avro.decoders

import com.sksamuel.centurion.avro.io.serde.BinarySerdeFactory
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.apache.avro.Schema

data class WithShortAndByte(
   val s: Short,
   val b: Byte,
   val ns: Short?,
   val nb: Byte?,
   val shorts: List<Short>,
   val bytes: List<Byte>,
   val shortSet: Set<Short>,
   val byteSet: Set<Byte>,
)

class ShortByteDecodingTest : FunSpec({

   val int = Schema.create(Schema.Type.INT)

   test("ShortDecoder narrows in-range Ints") {
      ShortDecoder.decode(int, 123) shouldBe 123.toShort()
      ShortDecoder.decode(int, Short.MIN_VALUE.toInt()) shouldBe Short.MIN_VALUE
      ShortDecoder.decode(int, Short.MAX_VALUE.toInt()) shouldBe Short.MAX_VALUE
   }

   test("ShortDecoder rejects out of range Ints") {
      shouldThrow<IllegalStateException> { ShortDecoder.decode(int, Short.MAX_VALUE + 1) }
   }

   test("ByteDecoder narrows in-range Ints") {
      ByteDecoder.decode(int, 12) shouldBe 12.toByte()
      ByteDecoder.decode(int, -128) shouldBe Byte.MIN_VALUE
   }

   test("ByteDecoder rejects out of range Ints") {
      shouldThrow<IllegalStateException> { ByteDecoder.decode(int, 128) }
   }

   test("round trip Short and Byte fields and collections through BinarySerde") {
      val serde = BinarySerdeFactory().serdeFor(WithShortAndByte::class)
      val value = WithShortAndByte(
         s = 1, b = 2, ns = 3, nb = null,
         shorts = listOf(4, 5), bytes = listOf(6, 7),
         shortSet = setOf(8), byteSet = setOf(9),
      )
      val result = serde.deserialize(serde.serialize(value))
      result shouldBe value
      // elements must really be Shorts / Bytes, not Integers hiding behind an erased generic
      result.shorts.first()::class shouldBe Short::class
      result.bytes.first()::class shouldBe Byte::class
      result.shortSet.first()::class shouldBe Short::class
      result.byteSet.first()::class shouldBe Byte::class
   }
})
