package com.sksamuel.centurion.avro.encoders

import com.sksamuel.centurion.avro.decoders.ReflectionRecordDecoder
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder
import java.util.UUID
import kotlin.reflect.typeOf

data class WithUUID(val id: UUID, val maybe: UUID?, val ids: List<UUID>)

class UUIDEncoderDispatchTest : FunSpec({

   test("encoderFor resolves an encoder for UUID with a STRING schema") {
      val uuid = UUID.randomUUID()
      val encoder = Encoder.encoderFor(typeOf<UUID>(), Schema.create(Schema.Type.STRING)) as Encoder<UUID>
      encoder.encode(Schema.create(Schema.Type.STRING), uuid) shouldBe uuid.toString()
   }

   test("round trip UUID fields through the reflection encoder and decoder") {
      val schema = SchemaBuilder.record("WithUUID").fields()
         .requiredString("id")
         .optionalString("maybe")
         .name("ids").type().array().items().stringType().noDefault()
         .endRecord()
      val value = WithUUID(UUID.randomUUID(), UUID.randomUUID(), listOf(UUID.randomUUID(), UUID.randomUUID()))
      val record = ReflectionRecordEncoder(schema, WithUUID::class).encode(schema, value)
      ReflectionRecordDecoder(schema, WithUUID::class).decode(schema, record) shouldBe value
      ReflectionRecordDecoder(schema, WithUUID::class)
         .decode(schema, ReflectionRecordEncoder(schema, WithUUID::class).encode(schema, value.copy(maybe = null))) shouldBe
         value.copy(maybe = null)
   }
})
