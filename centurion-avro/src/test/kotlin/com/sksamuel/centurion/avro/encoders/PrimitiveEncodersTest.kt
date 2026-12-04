package com.sksamuel.centurion.avro.encoders

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import org.apache.avro.Schema

class PrimitiveEncodersTest : FunSpec({

   test("ByteEncoder widens the input Byte to an Int") {
      val encoded = ByteEncoder.encode(Schema.create(Schema.Type.INT), 7.toByte())
      encoded.shouldBeInstanceOf<Int>()
      encoded shouldBe 7
   }

   test("ShortEncoder widens the input Short to an Int") {
      val encoded = ShortEncoder.encode(Schema.create(Schema.Type.INT), 3.toShort())
      encoded.shouldBeInstanceOf<Int>()
      encoded shouldBe 3
   }

   test("IntEncoder returns the input Int") {
      IntEncoder.encode(Schema.create(Schema.Type.INT), 42) shouldBe 42
   }

   test("LongEncoder returns the input Long") {
      LongEncoder.encode(Schema.create(Schema.Type.LONG), 9_999_999_999L) shouldBe 9_999_999_999L
   }

   test("BooleanEncoder returns the input Boolean") {
      BooleanEncoder.encode(Schema.create(Schema.Type.BOOLEAN), true) shouldBe true
      BooleanEncoder.encode(Schema.create(Schema.Type.BOOLEAN), false) shouldBe false
   }

   test("FloatEncoder returns the input Float") {
      FloatEncoder.encode(Schema.create(Schema.Type.FLOAT), 1.25f) shouldBe 1.25f
   }

   test("DoubleEncoder returns the input Double") {
      DoubleEncoder.encode(Schema.create(Schema.Type.DOUBLE), 3.14) shouldBe 3.14
   }
})
