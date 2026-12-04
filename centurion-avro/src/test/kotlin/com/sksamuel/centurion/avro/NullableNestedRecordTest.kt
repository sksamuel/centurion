package com.sksamuel.centurion.avro

import com.sksamuel.centurion.avro.decoders.ReflectionRecordDecoder
import com.sksamuel.centurion.avro.encoders.ReflectionRecordEncoder
import com.sksamuel.centurion.avro.io.serde.BinarySerdeFactory
import com.sksamuel.centurion.avro.io.serde.DataSerdeFactory
import com.sksamuel.centurion.avro.schemas.ReflectionSchemaBuilder
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.apache.avro.file.CodecFactory
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory
import org.apache.avro.io.EncoderFactory

data class NestedInner(val a: Int, val b: String)
data class NestedOuter(val inner: NestedInner?, val name: String)
data class NestedInCollections(val list: List<NestedInner?>, val map: Map<String, NestedInner?>)

class NullableNestedRecordTest : FunSpec({

   test("encode a nullable nested data class") {
      val schema = ReflectionSchemaBuilder().schema(NestedOuter::class)
      val record = ReflectionRecordEncoder(schema, NestedOuter::class)
         .encode(schema, NestedOuter(NestedInner(1, "x"), "outer"))
      val inner = record["inner"] as GenericRecord
      inner["a"] shouldBe 1
   }

   test("decode a nullable nested data class") {
      val schema = ReflectionSchemaBuilder().schema(NestedOuter::class)
      val encoder = ReflectionRecordEncoder(schema, NestedOuter::class)
      val decoder = ReflectionRecordDecoder(schema, NestedOuter::class)
      val value = NestedOuter(NestedInner(1, "x"), "outer")
      decoder.decode(schema, encoder.encode(schema, value)) shouldBe value
   }

   test("round trip nullable nested data class with null and non-null values") {
      val serde = BinarySerdeFactory().serdeFor(NestedOuter::class)
      serde.deserialize(serde.serialize(NestedOuter(NestedInner(1, "x"), "outer"))) shouldBe
         NestedOuter(NestedInner(1, "x"), "outer")
      serde.deserialize(serde.serialize(NestedOuter(null, "outer"))) shouldBe NestedOuter(null, "outer")
   }

   test("round trip nullable nested data classes inside lists and maps") {
      val serde = BinarySerdeFactory().serdeFor(NestedInCollections::class)
      val value = NestedInCollections(
         list = listOf(NestedInner(1, "a"), null),
         map = mapOf("x" to NestedInner(2, "b"), "y" to null),
      )
      serde.deserialize(serde.serialize(value)) shouldBe value
   }

   test("round trip nullable nested data class through DataSerde") {
      val serde = DataSerdeFactory(EncoderFactory.get(), DecoderFactory.get(), CodecFactory.nullCodec())
         .serdeFor(NestedOuter::class)
      val value = NestedOuter(NestedInner(1, "x"), "outer")
      serde.deserialize(serde.serialize(value)) shouldBe value
   }
})
