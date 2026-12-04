package com.sksamuel.centurion.avro.encoders

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldContain
import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory
import org.apache.avro.io.EncoderFactory
import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer

class ByteArrayEncoderTest : FunSpec({

   test("BYTES: wraps the input ByteArray in a ByteBuffer") {
      val schema = Schema.create(Schema.Type.BYTES)
      val bytes = byteArrayOf(1, 2, 3)
      ByteArrayEncoder.encode(schema, bytes) shouldBe ByteBuffer.wrap(bytes)
   }

   test("BYTES: encoded value can be written by GenericDatumWriter") {
      val schema = SchemaBuilder.record("Foo").fields().requiredBytes("b").endRecord()
      val record = GenericData.Record(schema)
      record.put("b", ByteArrayEncoder.encode(schema.getField("b").schema(), byteArrayOf(1, 2, 3)))
      val out = ByteArrayOutputStream()
      val encoder = EncoderFactory.get().binaryEncoder(out, null)
      GenericDatumWriter<GenericRecord>(schema).write(record, encoder)
      encoder.flush()
      val decoded = GenericDatumReader<GenericRecord>(schema)
         .read(null, DecoderFactory.get().binaryDecoder(out.toByteArray(), null))
      decoded["b"] shouldBe ByteBuffer.wrap(byteArrayOf(1, 2, 3))
   }

   test("FIXED: routes through FixedByteArrayEncoder") {
      val schema = SchemaBuilder.builder().fixed("f").size(3)
      val encoded = ByteArrayEncoder.encode(schema, byteArrayOf(7, 8, 9)) as GenericData.Fixed
      encoded.bytes() shouldBe byteArrayOf(7, 8, 9)
   }

   test("ByteArrayEncoder rejects unsupported schema type") {
      val schema = Schema.create(Schema.Type.STRING)
      shouldThrow<IllegalStateException> {
         ByteArrayEncoder.encode(schema, byteArrayOf(1))
      }
   }

   test("FixedByteArrayEncoder encodes an exact-size array") {
      val schema = SchemaBuilder.builder().fixed("f").size(4)
      val encoded = FixedByteArrayEncoder.encode(schema, byteArrayOf(1, 2, 3, 4)) as GenericData.Fixed
      encoded.bytes() shouldBe byteArrayOf(1, 2, 3, 4)
   }

   test("FixedByteArrayEncoder zero-pads shorter input") {
      val schema = SchemaBuilder.builder().fixed("f").size(5)
      val encoded = FixedByteArrayEncoder.encode(schema, byteArrayOf(1, 2)) as GenericData.Fixed
      encoded.bytes() shouldBe byteArrayOf(1, 2, 0, 0, 0)
   }

   test("FixedByteArrayEncoder rejects oversize input with a useful error") {
      val schema = SchemaBuilder.builder().fixed("f").size(2)
      val ex = shouldThrow<IllegalStateException> {
         FixedByteArrayEncoder.encode(schema, byteArrayOf(1, 2, 3))
      }
      ex.message!! shouldContain "3"
      ex.message!! shouldContain "2"
   }

   test("FixedByteArrayEncoder requires a FIXED schema") {
      val schema = Schema.create(Schema.Type.BYTES)
      shouldThrow<IllegalArgumentException> {
         FixedByteArrayEncoder.encode(schema, byteArrayOf(1))
      }
   }
})
