package io.fginc.legio.sql.internal.plan;

import io.fginc.legio.sql.SqlRefusedException;
import io.fginc.legio.sql.SqlType;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeSystemImpl;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;

/** Between Calcite's types and ours. */
final class Types {

    private static final int INTEGER_DIGITS = 10;
    private static final int BIGINT_DIGITS = 19;
    /** Digits after the point of a quotient or an average, at least. */
    private static final int QUOTIENT_SCALE = 16;

    private Types() {}

    /** Calcite's defaults, but decimals of {@link SqlType#MAX_PRECISION} digits, and text never padded. */
    private static final class TypeSystem extends RelDataTypeSystemImpl {
        @Override
        public int getMaxPrecision(SqlTypeName type) {
            return type == SqlTypeName.DECIMAL ? SqlType.MAX_PRECISION : super.getMaxPrecision(type);
        }

        @Override
        public int getMaxScale(SqlTypeName type) {
            return type == SqlTypeName.DECIMAL ? SqlType.MAX_PRECISION : super.getMaxScale(type);
        }

        /** Wider than its values: {@code BIGINT} for {@code INTEGER}, else as many digits as a decimal has. */
        @Override
        public RelDataType deriveSumType(RelDataTypeFactory factory, RelDataType argument) {
            return switch (argument.getSqlTypeName()) {
                case INTEGER -> nullable(factory, factory.createSqlType(SqlTypeName.BIGINT));
                case BIGINT -> decimal(factory, 0);
                case DECIMAL -> decimal(factory, argument.getScale());
                default -> super.deriveSumType(factory, argument);
            };
        }

        /**
         * {@code DOUBLE} for {@code DOUBLE}, else a decimal of {@link #QUOTIENT_SCALE} digits after the point, or
         * of the scale of the values when larger; fewer when the integer part of the values needs the room.
         */
        @Override
        public RelDataType deriveAvgAggType(RelDataTypeFactory factory, RelDataType argument) {
            return switch (argument.getSqlTypeName()) {
                case INTEGER, BIGINT, DECIMAL -> {
                    SqlType type = fromCalcite(argument);
                    int room = SqlType.MAX_PRECISION - (digits(type) - type.scale());
                    yield decimal(factory, Math.min(Math.max(QUOTIENT_SCALE, type.scale()), room));
                }
                default -> super.deriveAvgAggType(factory, argument);
            };
        }

        /**
         * {@link #QUOTIENT_SCALE} digits after the point, or the larger scale of both numbers as long as the longest
         * integer part of a quotient keeps its room. An integer part too long for what is left fails the job.
         */
        @Override
        public RelDataType deriveDecimalDivideType(RelDataTypeFactory factory, RelDataType left, RelDataType right) {
            if (!SqlTypeUtil.isExactNumeric(left)
                    || !SqlTypeUtil.isExactNumeric(right)
                    || !(SqlTypeUtil.isDecimal(left) || SqlTypeUtil.isDecimal(right))) {
                return null;
            }
            SqlType a = fromCalcite(left);
            SqlType b = fromCalcite(right);
            int room = SqlType.MAX_PRECISION - (digits(a) - a.scale() + b.scale());
            int scale = Math.max(QUOTIENT_SCALE, Math.min(Math.max(a.scale(), b.scale()), room));
            return factory.createSqlType(SqlTypeName.DECIMAL, SqlType.MAX_PRECISION, scale);
        }

        private static RelDataType decimal(RelDataTypeFactory factory, int scale) {
            return nullable(factory, factory.createSqlType(SqlTypeName.DECIMAL, SqlType.MAX_PRECISION, scale));
        }

        private static RelDataType nullable(RelDataTypeFactory factory, RelDataType type) {
            return factory.createTypeWithNullability(type, true);
        }

        /** The branches of a CASE: 'a' beside 'abc' stays 'a', not 'a' and two spaces. */
        @Override
        public boolean shouldConvertRaggedUnionTypesToVarying() {
            return true;
        }
    }

    /** Text of any language: Calcite's default character set is Latin-1. */
    static JavaTypeFactoryImpl factory() {
        return new JavaTypeFactoryImpl(new TypeSystem()) {
            @Override
            public Charset getDefaultCharset() {
                return StandardCharsets.UTF_8;
            }
        };
    }

    /** {@code type} for Calcite, nullable: a row may miss any value, and Calcite must not assume otherwise. */
    static RelDataType toCalcite(RelDataTypeFactory factory, SqlType type) {
        RelDataType plain = switch (type.kind()) {
            case BOOLEAN -> factory.createSqlType(SqlTypeName.BOOLEAN);
            case INTEGER -> factory.createSqlType(SqlTypeName.INTEGER);
            case BIGINT -> factory.createSqlType(SqlTypeName.BIGINT);
            case DOUBLE -> factory.createSqlType(SqlTypeName.DOUBLE);
            case DECIMAL -> factory.createSqlType(SqlTypeName.DECIMAL, type.precision(), type.scale());
            case VARCHAR -> SqlTypeUtil.addCharsetAndCollation(factory.createSqlType(SqlTypeName.VARCHAR), factory);
            case DATE -> factory.createSqlType(SqlTypeName.DATE);
        };
        return factory.createTypeWithNullability(plain, true);
    }

    /**
     * Our type for {@code type}, {@code null} for the type of a bare {@code NULL}.
     *
     * @throws SqlRefusedException when we have none
     */
    static SqlType fromCalcite(RelDataType type) {
        return switch (type.getSqlTypeName()) {
            case NULL -> null;
            case BOOLEAN -> SqlType.BOOLEAN;
            case INTEGER -> SqlType.INTEGER;
            case BIGINT -> SqlType.BIGINT;
            case DOUBLE -> SqlType.DOUBLE;
            case DECIMAL -> SqlType.decimal(type.getPrecision(), type.getScale());
            case CHAR, VARCHAR -> SqlType.VARCHAR;
            case DATE -> SqlType.DATE;
            default -> throw new SqlRefusedException("Unsupported SQL: values of type " + type.getSqlTypeName());
        };
    }

    static boolean numeric(SqlType type) {
        return switch (type.kind()) {
            case INTEGER, BIGINT, DOUBLE, DECIMAL -> true;
            case BOOLEAN, VARCHAR, DATE -> false;
        };
    }

    /**
     * How to compare or combine two numbers: integers as integers, exact numbers as decimals, and anything with
     * a {@code DOUBLE} as doubles.
     */
    static SqlType.Kind common(SqlType a, SqlType b) {
        if (a.kind() == SqlType.Kind.DOUBLE || b.kind() == SqlType.Kind.DOUBLE) {
            return SqlType.Kind.DOUBLE;
        }
        if (a.kind() == SqlType.Kind.DECIMAL || b.kind() == SqlType.Kind.DECIMAL) {
            return SqlType.Kind.DECIMAL;
        }
        return a.kind() == SqlType.Kind.BIGINT ? a.kind() : b.kind();
    }

    /**
     * Whether every value of {@code from} has one in {@code to}: the same, or the nearest {@code DOUBLE}. The only
     * conversions this module makes.
     */
    static boolean widens(SqlType from, SqlType to) {
        if (from.equals(to)) {
            return true;
        }
        if (!numeric(from) || !numeric(to) || from.kind() == SqlType.Kind.DOUBLE) {
            return false;
        }
        return switch (to.kind()) {
            case DOUBLE -> true;
            case BIGINT -> from.kind() == SqlType.Kind.INTEGER;
            case DECIMAL -> to.scale() >= scale(from) && to.precision() - to.scale() >= digits(from) - scale(from);
            default -> false;
        };
    }

    /** Digits after the point of an exact number. */
    static int scale(SqlType type) {
        return type.scale();
    }

    private static int digits(SqlType type) {
        return switch (type.kind()) {
            case INTEGER -> INTEGER_DIGITS;
            case BIGINT -> BIGINT_DIGITS;
            default -> type.precision();
        };
    }
}
