/*
 * Copyright (c) "Neo4j"
 * Neo4j Sweden AB [http://neo4j.com]
 *
 * This file is part of Neo4j.
 *
 * Neo4j is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package org.neo4j.gds.compat;

import org.jetbrains.annotations.Nullable;
import org.neo4j.internal.id.IdGenerator;
import org.neo4j.internal.id.IdGeneratorFactory;
import org.neo4j.internal.id.IdType;
import org.neo4j.internal.recordstorage.RecordIdType;

import java.util.Arrays;
import java.util.Objects;
import java.util.stream.Stream;

public final class InternalReadOps {

    public static long getHighestPossibleNodeCount(@Nullable IdGeneratorFactory idGeneratorFactory) {
        return InternalReadOps.findValidIdGeneratorsStreamWithDefaultIdTypes(
                idGeneratorFactory
            )
            .mapToLong(IdGenerator::getHighId)
            .max()
            .orElseThrow(InternalReadOps::unsupportedStoreFormatException);
    }


    public static Stream<IdGenerator> findValidIdGeneratorsStreamWithDefaultIdTypes(
        @Nullable IdGeneratorFactory idGeneratorFactory
    ) {
       return findValidIdGeneratorsStream(
           idGeneratorFactory,
           RecordIdType.NODE,
           BlockFormat.INSTANCE.nodeType,
           BlockFormat.INSTANCE.dynamicNodeType
       );
    }

    public static Stream<IdGenerator> findValidIdGeneratorsStream(
        @Nullable IdGeneratorFactory idGeneratorFactory,
        IdType... idTypes
    ) {
        if (idGeneratorFactory == null || idTypes.length == 0) {
            return Stream.empty();
        }
        return Arrays.stream(idTypes).mapMulti((idType, downstream) -> {
            try {
                var idGenerator = idGeneratorFactory.get(idType);
                if (idGenerator != null) {
                    downstream.accept(idGenerator);
                }
            } catch (Exception ignored) {
            }
        });
    }

    public static IllegalStateException unsupportedStoreFormatException() {
        return new IllegalStateException(
            "Unsupported store format for GDS; GDS cannot read data from this database. " +
                "Please try to use Cypher projection instead.");
    }

    private static final class BlockFormat {
        private static final BlockFormat INSTANCE = new BlockFormat();

        private org.neo4j.internal.id.IdType nodeType = null;
        private org.neo4j.internal.id.IdType dynamicNodeType = null;

        BlockFormat() {
            // Newest Neo4j versions moved the block storage engine's id types out of the
            // enterprise-only `com.neo4j` package into the community `org.neo4j` package
            // (see neo4j/neo4j#41310, "Move block format into community edition"). At that
            // location, `BlockIdType` is always a sealed interface implemented by the
            // `BlockStoreIdType` enum, so we know which shape to resolve without probing.
            if (!resolveFromInterface("org.neo4j.internal.blockformat")) {
                // Older Neo4j versions used the legacy `com.neo4j` location. There,
                // `BlockIdType` was originally the enum itself, before it became an
                // interface implemented by `BlockStoreIdType` (the same shape as the new
                // location above). Try both shapes to stay compatible with either.
                if (!resolveFromEnum("com.neo4j.internal.blockformat")) {
                    resolveFromInterface("com.neo4j.internal.blockformat");
                }
            }
        }

        /**
         * Resolves the block format id types assuming {@code BlockIdType} is itself the enum
         * holding the id type constants (oldest Neo4j versions).
         * Returns {@code true} if both {@code nodeType} and {@code dynamicNodeType} were found.
         */
        private boolean resolveFromEnum(String blockFormatPackage) {
            try {
                var blockIdType = Class.forName(blockFormatPackage + ".BlockIdType");
                if (blockIdType.isInterface()) {
                    return false;
                }
                var blockTypes = Objects.requireNonNull(blockIdType.getEnumConstants());
                for (Object blockType : blockTypes) {
                    var type = (Enum<?>) blockType;
                    switch (type.name()) {
                        case "NODE" -> this.nodeType = (org.neo4j.internal.id.IdType) type;
                        case "DYNAMIC_NODE" -> this.dynamicNodeType = (org.neo4j.internal.id.IdType) type;
                    }
                }
                return this.nodeType != null && this.dynamicNodeType != null;
            } catch (ClassNotFoundException | NullPointerException | ClassCastException ignored) {
                return false;
            }
        }

        /**
         * Resolves the block format id types assuming {@code BlockIdType} is an interface
         * implemented by the {@code BlockStoreIdType} enum, which holds the id type constants.
         * Returns {@code true} if both {@code nodeType} and {@code dynamicNodeType} were found.
         */
        private boolean resolveFromInterface(String blockFormatPackage) {
            try {
                var blockStoreIdType = Class.forName(blockFormatPackage + ".BlockStoreIdType");
                var blockTypes = Objects.requireNonNull(blockStoreIdType.getEnumConstants());
                for (Object blockType : blockTypes) {
                    var type = (Enum<?>) blockType;
                    switch (type.name()) {
                        case "X1" -> this.nodeType = (org.neo4j.internal.id.IdType) type;
                        case "XD_NODE" -> this.dynamicNodeType = (org.neo4j.internal.id.IdType) type;
                    }
                }
                return this.nodeType != null && this.dynamicNodeType != null;
            } catch (ClassNotFoundException | NullPointerException | ClassCastException ignored) {
                return false;
            }
        }
    }

    private InternalReadOps() {
        throw new UnsupportedOperationException("No instances");
    }
}
