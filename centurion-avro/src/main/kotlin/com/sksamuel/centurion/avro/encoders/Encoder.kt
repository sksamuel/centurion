package com.sksamuel.centurion.avro.encoders

import com.sksamuel.centurion.avro.schemas.unionNonNullComponent
import org.apache.avro.Schema
import org.apache.avro.util.Utf8
import java.math.BigDecimal
import java.math.BigInteger
import java.nio.ByteBuffer
import java.time.Instant
import java.time.LocalDateTime
import java.time.LocalTime
import java.util.UUID
import kotlin.reflect.KClass
import kotlin.reflect.KType
import kotlin.reflect.typeOf

/**
 * An [Encoder] typeclass encodes a JVM value of type T into a value suitable
 * for use with Avro.
 *
 * For example, an encoder could encode a String as an instance of [org.apache.avro.util.Utf8],
 * or it could encode it as an instance of [org.apache.avro.generic.GenericFixed].
 *
 * Some encoders use the schema to determine the encoding function to return. For example, Strings
 * can be encoded as [org.apache.avro.util.Utf8]s, [org.apache.avro.generic.GenericFixed]s,
 * [java.nio.ByteBuffer] or [java.lang.String]. Therefore, the [Encoder[String]] typeclass instance
 * uses the schema to select which of these implementations to use.
 *
 * Other types do not require the schema at all. For example, the default Int [Encoder] always
 * returns a [java.lang.Integer] regardless of any schema input.
 */
fun interface Encoder<T> {

   companion object {

      /**
       * Returns an [Encoder] that encodes by simply returning the input value.
       */
      fun <T : Any> identity(): Encoder<T> = Encoder { schema, value -> value }

      fun encoderFor(type: KType, schema: Schema): Encoder<*> {
         if (type.isMarkedNullable) require(schema.isUnion) { "Require UNION for fields marked nullable" }
         val nonNullSchema = if (schema.isUnion) schema.unionNonNullComponent() else schema
         val encoder: Encoder<*> = when (val classifier = type.classifier) {
            String::class if nonNullSchema.type == Schema.Type.STRING -> JavaStringEncoder
            String::class if nonNullSchema.type == Schema.Type.BYTES -> ByteStringEncoder
            String::class if nonNullSchema.type == Schema.Type.FIXED -> FixedStringEncoder
            String::class -> StringEncoder
            Utf8::class -> Utf8Encoder
            Boolean::class -> BooleanEncoder
            Float::class -> FloatEncoder
            Double::class -> DoubleEncoder
            Int::class -> IntEncoder
            Long::class -> LongEncoder
            Short::class -> ShortEncoder
            Byte::class -> ByteEncoder
            BigDecimal::class if nonNullSchema.type == Schema.Type.BYTES -> BigDecimalBytesEncoder
            BigDecimal::class if nonNullSchema.type == Schema.Type.FIXED -> BigDecimalFixedEncoder
            BigDecimal::class -> BigDecimalStringEncoder
            BigInteger::class if nonNullSchema.type == Schema.Type.BYTES -> BigIntegerBytesEncoder
            BigInteger::class -> BigIntegerStringEncoder
            ByteBuffer::class -> ByteBufferEncoder
            ByteArray::class -> ByteArrayEncoder
            List::class -> {
               val firstArgType = type.arguments.firstOrNull()?.type
               when {
                  firstArgType == typeOf<Long>() -> PassThroughListEncoder
                  firstArgType == typeOf<Int>() -> PassThroughListEncoder
                  firstArgType == typeOf<Short>() -> PassThroughListEncoder
                  firstArgType == typeOf<Byte>() -> PassThroughListEncoder
                  firstArgType == typeOf<Boolean>() -> PassThroughListEncoder
                  firstArgType == typeOf<String>() -> PassThroughListEncoder
                  firstArgType == typeOf<Double>() -> PassThroughListEncoder
                  firstArgType == typeOf<Float>() -> PassThroughListEncoder
                  else -> ListEncoder(encoderFor(firstArgType!!, nonNullSchema.elementType))
               }
            }

            LongArray::class -> LongArrayEncoder()
            IntArray::class -> IntArrayEncoder()
            Set::class -> {
               val firstArgType = type.arguments.firstOrNull()?.type
               when {
                  firstArgType == typeOf<Long>() -> PassThroughSetEncoder
                  firstArgType == typeOf<Int>() -> PassThroughSetEncoder
                  firstArgType == typeOf<Short>() -> PassThroughSetEncoder
                  firstArgType == typeOf<Byte>() -> PassThroughSetEncoder
                  firstArgType == typeOf<Boolean>() -> PassThroughSetEncoder
                  firstArgType == typeOf<String>() -> PassThroughSetEncoder
                  firstArgType == typeOf<Double>() -> PassThroughSetEncoder
                  firstArgType == typeOf<Float>() -> PassThroughSetEncoder
                  else -> SetEncoder(encoderFor(firstArgType!!, nonNullSchema.elementType))
               }
            }

            Map::class -> MapEncoder(encoderFor(type.arguments[1].type!!, nonNullSchema.valueType))

            LocalTime::class -> LocalTimeEncoder
            LocalDateTime::class -> LocalDateTimeEncoder
            Instant::class -> InstantEncoder
            UUID::class if nonNullSchema.type == Schema.Type.STRING -> JavaStringUUIDEncoder
            is KClass<*> if classifier.java.isEnum -> EnumEncoder()
            is KClass<*> if classifier.isData -> ReflectionRecordEncoder(nonNullSchema, classifier)
            else -> error("No Encoder available for type $type with schema ${schema.type} ($schema)")
         }
         return if (type.isMarkedNullable) NullEncoder(schema, encoder) else encoder
      }
   }

   fun encode(schema: Schema, value: T): Any?

   /**
    * Returns an [Encoder<U>] by applying a function [fn] that maps a [U]
    * to an [T], before encoding as an [T] using this encoder.
    */
   fun <U> contraMap(fn: (U) -> T): Encoder<U> {
      val self = this
      return Encoder { schema, value ->
         self.encode(schema, fn(value))
      }
   }
}

