package com.sksamuel.centurion.avro.encoders

import com.sksamuel.centurion.avro.schemas.ReflectionSchemaBuilder
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import java.lang.invoke.LambdaConversionException
import java.lang.invoke.LambdaMetafactory
import java.lang.invoke.MethodHandles
import java.lang.invoke.MethodType
import java.lang.reflect.Method
import java.lang.reflect.Modifier
import java.util.function.Function
import kotlin.reflect.KClass
import kotlin.reflect.KProperty1
import kotlin.reflect.full.declaredMemberProperties
import kotlin.reflect.jvm.javaField
import kotlin.reflect.jvm.javaGetter

/**
 * An [Encoder] that returns a [org.apache.avro.generic.GenericRecord] for data classes, using
 * reflection to access the fields of the data class.
 *
 * The [ReflectionRecordEncoder] will build and cache the reflection calls once the encoder is created
 * from the given schema.
 *
 * This encoder requires a small overhead in CPU time verus programmatically generated encoders of around 10%.
 *
 * To benefit from the cached encodings ensure that you create a reflection-based encoder
 * once per class and re-use it throughout your project.
 *
 * Instances of this class are thread-safe.
 */
class ReflectionRecordEncoder<T : Any>(schema: Schema, kclass: KClass<T>) : Encoder<T> {

   companion object {

      /**
       * Creates a [ReflectionRecordEncoder] for the given [schema] and type [T].
       */
      inline operator fun <reified T : Any> invoke(schema: Schema): ReflectionRecordEncoder<T> {
         return ReflectionRecordEncoder(schema, T::class)
      }

      /**
       * Creates a [ReflectionRecordEncoder] for the given type [T].
       * This will automatically build the Avro schema for the type [T] using
       * [ReflectionSchemaBuilder].
       */
      inline operator fun <reified T : Any> invoke(): ReflectionRecordEncoder<T> {
         val schema = ReflectionSchemaBuilder().schema(T::class)
         return ReflectionRecordEncoder(schema, T::class)
      }

      /**
       * Creates a [ReflectionRecordEncoder] for the given type [T].
       * This will automatically build the Avro schema for the type [T] using
       * [ReflectionSchemaBuilder].
       */
      operator fun <T : Any> invoke(kclass: KClass<T>): ReflectionRecordEncoder<T> {
         val schema = ReflectionSchemaBuilder().schema(kclass)
         return ReflectionRecordEncoder(schema, kclass)
      }
   }

   private val encoders: Array<Encoding> = buildEncodings(schema, kclass)

   override fun encode(schema: Schema, value: T): GenericRecord {
      val record = GenericData.Record(schema)
      val all = encoders
      for (i in all.indices) {
         val e = all[i]
         val encoded = e.encoder.encode(e.schema, e.fn.apply(value))
         record.put(e.pos, encoded)
      }
      return record
   }

   @Suppress("UNCHECKED_CAST")
   private fun buildEncodings(schema: Schema, kclass: KClass<out Any>): Array<Encoding> {
      val lookup = MethodHandles.lookup()
      val members = kclass.declaredMemberProperties.toList()
      return Array(members.size) { idx ->
         val member: KProperty1<out Any, *> = members[idx]

         val avroField = schema.getField(member.name)
            ?: error("Could not find field ${member.name} in Avro schema")

         val encoder = Encoder.encoderFor(
            type = member.returnType,
            schema = avroField.schema()
         ) as Encoder<Any?>

         Encoding(encoder, accessor(lookup, kclass, member), avroField.pos(), avroField.schema())
      }
   }

   /**
    * Returns a [Function] that reads the value of [member] from an instance of [kclass].
    *
    * The JVM getter is resolved through Kotlin reflection rather than by building a `getX` name,
    * so that properties whose getters do not follow that pattern are supported, eg `isActive`
    * (whose getter is `isActive()`), or internal properties (whose getter names are mangled).
    *
    * Where possible the getter is bound via [LambdaMetafactory] so that it can be inlined by the JIT.
    * Otherwise, eg for non-public classes, the getter is invoked reflectively. Private properties
    * have no getter, so they fall back to reading the backing field.
    */
   private fun accessor(
      lookup: MethodHandles.Lookup,
      kclass: KClass<out Any>,
      member: KProperty1<out Any, *>,
   ): Function<Any?, Any?> {

      val getter = member.javaGetter
      if (getter != null && Modifier.isPublic(getter.modifiers)) {
         try {
            return lambda(lookup, kclass, getter)
         } catch (_: ReflectiveOperationException) {
         } catch (_: LambdaConversionException) {
         } catch (_: IllegalAccessError) {
         }
      }

      if (getter != null) {
         getter.isAccessible = true
         return Function { getter.invoke(it) }
      }

      val field = member.javaField ?: error("Could not find a Java getter or backing field for ${member.name}")
      field.isAccessible = true
      return Function { field.get(it) }
   }

   /**
    * Binds [getter] to a [Function] via [LambdaMetafactory] so the call can be inlined by the JIT.
    */
   @Suppress("UNCHECKED_CAST")
   private fun lambda(lookup: MethodHandles.Lookup, kclass: KClass<out Any>, getter: Method): Function<Any?, Any?> {

      val methodHandle = lookup.unreflect(getter)

      // this is the interface we're going to be implementing with the interface method type
      val factoryType = MethodType.methodType(Function::class.java)

      // this is the method we will be implementing
      val interfaceMethodType = MethodType.methodType(getter.returnType, kclass.java)

      val callSite = LambdaMetafactory.metafactory(
         /* caller = */ lookup,
         /* interfaceMethodName = */ "apply", // the name of the SAM inside the Function interface
         /* factoryType = */ factoryType,
         /* interfaceMethodType = */ MethodType.methodType(Any::class.java, Any::class.java), // erased apply
         /* implementation = */ methodHandle, // this is the reflection call that will be inlined
         /* dynamicMethodType = */ interfaceMethodType, // runtime version of apply
      )

      return callSite.target.invokeExact() as Function<Any?, Any?>
   }

   private data class Encoding(
      val encoder: Encoder<Any?>,
      val fn: Function<Any?, Any?>,
      val pos: Int,
      val schema: Schema
   )
}


