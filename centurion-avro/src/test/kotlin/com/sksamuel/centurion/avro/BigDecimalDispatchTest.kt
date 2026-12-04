package com.sksamuel.centurion.avro

import com.sksamuel.centurion.avro.decoders.ReflectionRecordDecoder
import com.sksamuel.centurion.avro.encoders.ReflectionRecordEncoder
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.apache.avro.LogicalTypes
import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory
import org.apache.avro.io.EncoderFactory
import java.io.ByteArrayOutputStream
import java.math.BigDecimal

data class WithDecimal(val d: BigDecimal, val n: BigDecimal?)

class BigDecimalDispatchTest : FunSpec({

   fun roundTrip(fieldSchema: Schema) {
      val schema = SchemaBuilder.record("WithDecimal").fields()
         .name("d").type(fieldSchema).noDefault()
         .name("n").type(SchemaBuilder.unionOf().nullType().and().type(fieldSchema).endUnion()).noDefault()
         .endRecord()
      val value = WithDecimal(BigDecimal("123.45"), BigDecimal("-0.01"))

      val record = ReflectionRecordEncoder(schema, WithDecimal::class).encode(schema, value)

      // write and read through avro to make sure the encoded representation is valid for the schema
      val out = ByteArrayOutputStream()
      val encoder = EncoderFactory.get().binaryEncoder(out, null)
      GenericDatumWriter<GenericRecord>(schema).write(record, encoder)
      encoder.flush()
      val read = GenericDatumReader<GenericRecord>(schema)
         .read(null, DecoderFactory.get().binaryDecoder(out.toByteArray(), null))

      ReflectionRecordDecoder(schema, WithDecimal::class).decode(schema, read) shouldBe value
   }

   test("BigDecimal fields with a decimal BYTES schema") {
      roundTrip(LogicalTypes.decimal(10, 2).addToSchema(Schema.create(Schema.Type.BYTES)))
   }

   test("BigDecimal fields with a decimal FIXED schema") {
      roundTrip(LogicalTypes.decimal(10, 2).addToSchema(Schema.createFixed("dec", null, null, 8)))
   }

   test("BigDecimal fields with a STRING schema") {
      roundTrip(Schema.create(Schema.Type.STRING))
   }
})
