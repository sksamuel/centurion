package com.sksamuel.centurion.avro.encoders

import com.sksamuel.centurion.avro.io.serde.BinarySerdeFactory
import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.shouldBe
import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericRecord

data class AccessorIsPrefixed(val isActive: Boolean, val name: String)
data class AccessorPrivateProperty(val a: Int, private val secret: String) {
   fun secret() = secret
}

data class AccessorInternalProperty(val a: Int, internal val b: String)
private data class AccessorPrivateClass(val a: Int, val isB: Boolean)

class ReflectionRecordEncoderAccessorTest : FunSpec({

   test("boolean properties prefixed with 'is' use the isX() getter") {
      val schema = SchemaBuilder.record("AccessorIsPrefixed").fields()
         .requiredBoolean("isActive")
         .requiredString("name")
         .endRecord()
      val record = ReflectionRecordEncoder<AccessorIsPrefixed>(schema)
         .encode(schema, AccessorIsPrefixed(true, "x"))
      record["isActive"] shouldBe true
      record["name"] shouldBe "x"
   }

   test("private constructor properties are read from the backing field") {
      val schema = SchemaBuilder.record("AccessorPrivateProperty").fields()
         .requiredInt("a")
         .requiredString("secret")
         .endRecord()
      val record = ReflectionRecordEncoder<AccessorPrivateProperty>(schema)
         .encode(schema, AccessorPrivateProperty(1, "shh"))
      record["a"] shouldBe 1
      record["secret"] shouldBe "shh"
   }

   test("internal properties with mangled getter names") {
      val schema = SchemaBuilder.record("AccessorInternalProperty").fields()
         .requiredInt("a")
         .requiredString("b")
         .endRecord()
      val record: GenericRecord = ReflectionRecordEncoder<AccessorInternalProperty>(schema)
         .encode(schema, AccessorInternalProperty(1, "x"))
      record["b"] shouldBe "x"
   }

   test("private data classes") {
      val schema = SchemaBuilder.record("AccessorPrivateClass").fields()
         .requiredInt("a")
         .requiredBoolean("isB")
         .endRecord()
      val record = ReflectionRecordEncoder(schema, AccessorPrivateClass::class)
         .encode(schema, AccessorPrivateClass(1, true))
      record["a"] shouldBe 1
      record["isB"] shouldBe true
   }

   test("round trip 'is' prefixed and private properties through BinarySerde") {
      val serde1 = BinarySerdeFactory().serdeFor(AccessorIsPrefixed::class)
      serde1.deserialize(serde1.serialize(AccessorIsPrefixed(true, "x"))) shouldBe AccessorIsPrefixed(true, "x")

      val serde2 = BinarySerdeFactory().serdeFor(AccessorPrivateProperty::class)
      serde2.deserialize(serde2.serialize(AccessorPrivateProperty(1, "shh"))).secret() shouldBe "shh"
   }
})
