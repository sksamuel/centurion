package com.sksamuel.centurion.avro.io

import com.sksamuel.centurion.avro.encoders.ReflectionRecordEncoder
import com.sksamuel.centurion.avro.io.serde.DataSerde
import com.sksamuel.centurion.avro.io.serde.DataSerdeFactory
import com.sksamuel.centurion.avro.schemas.ReflectionSchemaBuilder
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.apache.avro.file.CodecFactory
import org.apache.avro.file.DataFileStream
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory
import org.apache.avro.io.EncoderFactory
import java.io.ByteArrayOutputStream

data class DataSerdeFoo(val a: Int, val b: String)

class DataSerdeTest : FunSpec({

   test("DataSerdeFactory() default constructor round trips without a codec") {
      val serde = DataSerdeFactory().serdeFor(DataSerdeFoo::class)
      serde.deserialize(serde.serialize(DataSerdeFoo(1, "x"))) shouldBe DataSerdeFoo(1, "x")
   }

   test("DataSerde with a null codec factory round trips") {
      val serde = DataSerde<DataSerdeFoo>(EncoderFactory.get(), DecoderFactory.get(), null)
      serde.deserialize(serde.serialize(DataSerdeFoo(1, "x"))) shouldBe DataSerdeFoo(1, "x")
   }

   test("DataSerde with an explicit codec round trips") {
      val serde = DataSerde<DataSerdeFoo>(EncoderFactory.get(), DecoderFactory.get(), CodecFactory.deflateCodec(6))
      serde.deserialize(serde.serialize(DataSerdeFoo(1, "x"))) shouldBe DataSerdeFoo(1, "x")
   }

   test("DataWriter with a null codec factory writes uncompressed data") {
      val schema = ReflectionSchemaBuilder().schema(DataSerdeFoo::class)
      val baos = ByteArrayOutputStream()
      DataWriter(schema, baos, ReflectionRecordEncoder(schema, DataSerdeFoo::class), null).use {
         it.write(DataSerdeFoo(1, "x"))
      }
      DataFileStream(baos.toByteArray().inputStream(), GenericDatumReader<GenericRecord>()).use {
         (it.getMetaString("avro.codec") ?: "null") shouldBe "null"
         it.next()["a"] shouldBe 1
      }
   }
})
