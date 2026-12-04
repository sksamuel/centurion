package com.sksamuel.centurion.avro.schemas

import org.apache.avro.Schema
import org.apache.avro.SchemaBuilder
import org.apache.avro.util.Utf8
import java.math.BigInteger
import java.nio.ByteBuffer
import kotlin.reflect.KClass
import kotlin.reflect.KType
import kotlin.reflect.full.memberProperties

/**
 * Uses reflection to build a [org.apache.avro.Schema] from a [kotlin.reflect.KClass].
 */
class ReflectionSchemaBuilder(
   private val useJavaString: Boolean = false,
) {

   fun schema(kclass: KClass<*>): Schema {

      require(kclass.isData) { "Can only be called on data classes: was $kclass" }

      val builder = SchemaBuilder.record(avroFullName(kclass)).namespace(kclass.java.packageName)
      return kclass.memberProperties.fold(builder.fields()) { acc, op ->
         acc.name(op.name).type(schemaFor(op.returnType)).noDefault()
      }.endRecord()
   }

   private fun schemaFor(type: KType): Schema {

      val builder = SchemaBuilder.builder()

      val schema: Schema = when (val classifier = type.classifier) {
         String::class -> if (useJavaString) STRING_SCHEMA_JAVA else STRING_SCHEMA
         Utf8::class -> STRING_SCHEMA
         Boolean::class -> builder.booleanType()
         Int::class -> builder.intType()
         Long::class -> builder.longType()
         Short::class -> builder.intType()
         Byte::class -> builder.intType()
         Double::class -> builder.doubleType()
         Float::class -> builder.floatType()
         ByteArray::class -> builder.bytesType()
         ByteBuffer::class -> builder.bytesType()
         BigInteger::class -> builder.bytesType()
         Set::class -> builder.array().items(schemaFor(type.arguments.first().type!!))
         List::class -> builder.array().items(schemaFor(type.arguments.first().type!!))
         Array::class -> builder.array().items(schemaFor(type.arguments.first().type!!))
         LongArray::class -> builder.array().items(Schema.create(Schema.Type.LONG))
         IntArray::class -> builder.array().items(Schema.create(Schema.Type.INT))
         Map::class -> builder.map().values(schemaFor(type.arguments[1].type!!))
         is KClass<*> if classifier.java.isEnum -> builder
            .enumeration(avroFullName(classifier))
            .namespace(classifier.java.packageName)
            .symbols(*classifier.java.enumConstants.map { (it as Enum<*>).name }
               .toTypedArray())

         is KClass<*> if classifier.isData -> schema(classifier)
         else -> error("Unsupported type $classifier")
      }

      return if (type.isMarkedNullable) SchemaBuilder.unionOf().nullType().and().type(schema).endUnion() else schema
   }

   /**
    * Returns the full Avro name to use for [kclass].
    *
    * For top level classes this is the same as the JVM class name, eg `com.foo.Bar`.
    *
    * The JVM binary name of a nested class uses `$` as a separator (eg `com.foo.Outer$Inner`),
    * which is not a legal character in an Avro name, so the Kotlin qualified name is used
    * instead (eg `com.foo.Outer.Inner`), resulting in name `Inner` in namespace `com.foo.Outer`.
    *
    * Local and anonymous classes have no qualified name, so `$` is replaced with `_`.
    */
   private fun avroFullName(kclass: KClass<*>): String {
      return kclass.qualifiedName ?: kclass.java.name.replace('$', '_')
   }
}
