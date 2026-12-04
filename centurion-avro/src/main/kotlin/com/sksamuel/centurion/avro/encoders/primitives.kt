package com.sksamuel.centurion.avro.encoders

/**
 * Avro has no byte type, so bytes are widened to Ints to be written as INTs.
 * Widening is required for unions, as Avro cannot resolve a [Byte] against a union's branches.
 */
val ByteEncoder: Encoder<Byte> = Encoder { _, value -> value.toInt() }

/**
 * Avro has no short type, so shorts are widened to Ints to be written as INTs.
 * Widening is required for unions, as Avro cannot resolve a [Short] against a union's branches.
 */
val ShortEncoder: Encoder<Short> = Encoder { _, value -> value.toInt() }

val IntEncoder: Encoder<Int> = Encoder.identity()
val LongEncoder: Encoder<Long> = Encoder.identity()
val BooleanEncoder: Encoder<Boolean> = Encoder.identity()
val FloatEncoder: Encoder<Float> = Encoder.identity()
val DoubleEncoder: Encoder<Double> = Encoder.identity()
