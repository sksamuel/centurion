package com.sksamuel.centurion.avro.schemas

import com.sksamuel.centurion.avro.io.serde.BinarySerdeFactory
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import io.kotest.matchers.string.shouldNotContain

enum class NamingTopLevelEnum { A, B }
data class NamingTopLevel(val a: Int, val e: NamingTopLevelEnum)

class NamingOuter {
   enum class NestedEnum { X, Y }
   data class Nested(val a: Int, val e: NestedEnum)
}

class ReflectionSchemaBuilderNamingTest : FunSpec({

   test("top level record and enum names are unchanged") {
      ReflectionSchemaBuilder().schema(NamingTopLevel::class).toString() shouldBe
         """{"type":"record","name":"NamingTopLevel","namespace":"com.sksamuel.centurion.avro.schemas","fields":[{"name":"a","type":"int"},{"name":"e","type":{"type":"enum","name":"NamingTopLevelEnum","symbols":["A","B"]}}]}"""
   }

   test("nested classes use the Kotlin qualified name") {
      val schema = ReflectionSchemaBuilder().schema(NamingOuter.Nested::class)
      schema.fullName shouldBe "com.sksamuel.centurion.avro.schemas.NamingOuter.Nested"
      schema.name shouldBe "Nested"
      schema.namespace shouldBe "com.sksamuel.centurion.avro.schemas.NamingOuter"
      schema.getField("e").schema().fullName shouldBe "com.sksamuel.centurion.avro.schemas.NamingOuter.NestedEnum"
   }

   test("local classes produce a legal avro name") {
      data class Local(val a: Int)
      val schema = ReflectionSchemaBuilder().schema(Local::class)
      schema.fullName shouldNotContain "$"
      schema.name.endsWith("Local") shouldBe true
   }

   test("round trip a nested data class through BinarySerde") {
      val serde = BinarySerdeFactory().serdeFor(NamingOuter.Nested::class)
      val value = NamingOuter.Nested(1, NamingOuter.NestedEnum.Y)
      serde.deserialize(serde.serialize(value)) shouldBe value
   }
})
