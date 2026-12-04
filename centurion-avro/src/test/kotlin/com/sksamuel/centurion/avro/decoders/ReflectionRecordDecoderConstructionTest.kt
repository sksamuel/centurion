package com.sksamuel.centurion.avro.decoders

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.types.shouldBeInstanceOf
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import java.lang.reflect.InvocationTargetException

data class ConstructionValidated(val a: Int) {
   init {
      require(a >= 0) { "a must be non-negative" }
   }
}

private data class ConstructionPrivate(val a: Int, val b: String)

class ReflectionRecordDecoderConstructionTest : FunSpec({

   test("exceptions thrown by the constructor surface as InvocationTargetException wrapping the cause") {
      val schema = SchemaBuilder.record("ConstructionValidated").fields().requiredInt("a").endRecord()
      val record = GenericData.Record(schema).also { it.put("a", -1) }
      val ex = shouldThrow<InvocationTargetException> {
         ReflectionRecordDecoder(schema, ConstructionValidated::class).decode(schema, record)
      }
      ex.cause.shouldBeInstanceOf<IllegalArgumentException>()
      ex.cause!!.message shouldBe "a must be non-negative"
   }

   test("private data classes can be constructed") {
      val schema = SchemaBuilder.record("ConstructionPrivate").fields().requiredInt("a").requiredString("b").endRecord()
      val record = GenericData.Record(schema).also { it.put("a", 1); it.put("b", "x") }
      ReflectionRecordDecoder(schema, ConstructionPrivate::class).decode(schema, record) shouldBe
         ConstructionPrivate(1, "x")
   }
})
