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
package org.neo4j.gds.core.model;

import org.neo4j.configuration.Config;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.gds.api.schema.GraphSchema;
import org.neo4j.gds.model.ModelConfig;

import java.time.Clock;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Objects;

public record ModelMetadata(
    List<String> sharedWith,
    ModelType algoType,
    GraphSchema graphSchema,
    ModelConfig trainConfig,
    ZonedDateTime creationTime,
    CustomInfo customInfo,
    String gdsVersion
) {
    public ModelMetadata {
        sharedWith = List.copyOf(sharedWith);
        Objects.requireNonNull(creationTime);
    }

    private static final String ALL_USERS = "*";

    public static ModelMetadata of(
        String gdsVersion,
        ModelType algoType,
        GraphSchema graphSchema,
        ModelConfig trainConfig,
        CustomInfo customInfo
    ) {
        return new ModelMetadata(
            List.of(),
            algoType,
            graphSchema,
            trainConfig,
            now(),
            customInfo,
            gdsVersion
        );
    }

    public String creator() {
        return trainConfig.username();
    }

    public String name() {
        return isPublished()
            ? trainConfig.modelName() + ModelConstants.PUBLIC_MODEL_SUFFIX
            : trainConfig.modelName();
    }

    public ModelMetadata withCreationTime(ZonedDateTime creationTime) {
        return new ModelMetadata(sharedWith, algoType, graphSchema, trainConfig, creationTime, customInfo, gdsVersion);
    }

    public ModelMetadata publish() {
        return new ModelMetadata(
            List.of(ALL_USERS),
            algoType,
            graphSchema,
            trainConfig,
            creationTime,
            customInfo,
            gdsVersion
        );
    }

    public boolean isPublished() {
        return sharedWith.contains(ALL_USERS);
    }

    public ModelKey key() {
        return new ModelKey(creator(), name(), creationTime);
    }

    private static ZonedDateTime now() {
        var zoneId = Config.EMPTY.get(GraphDatabaseSettings.db_temporal_timezone);
        return ZonedDateTime.now(Clock.system(zoneId != null ? zoneId : ZoneId.systemDefault()));
    }
}
