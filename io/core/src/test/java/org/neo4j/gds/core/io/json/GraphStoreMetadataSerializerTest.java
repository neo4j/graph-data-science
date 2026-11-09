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
package org.neo4j.gds.core.io.json;

import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.neo4j.gds.core.loading.ArrayNodeTranslatorBuilder;
import tools.jackson.databind.json.JsonMapper;

import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

class GraphStoreMetadataSerializerTest {

    @Test
    void serializeDatabaseInfo() {
        var databaseName = "neo";
        var databaseLocation = DatabaseInfo.DatabaseLocation.LOCAL;
        var databaseInfo = new DatabaseInfo(databaseName, databaseLocation, Optional.empty());

        var result = serialize(databaseInfo);

        var expected = formatWithoutWhitespace(
            """
                {
                     "databaseName":"%s",
                     "databaseLocation":"%s",
                     "remoteDatabaseId":null
                }
                """,
            databaseName,
            databaseLocation
        );
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void serializeDatabaseInfoWithRemote() {
        var databaseName = "neo";
        var databaseLocation = DatabaseInfo.DatabaseLocation.REMOTE;
        var remoteDatabaseId = "foo";
        var databaseInfo = new DatabaseInfo(databaseName, databaseLocation, Optional.of(remoteDatabaseId));

        var result = serialize(databaseInfo);

        var expected = formatWithoutWhitespace(
            """
                {
                     "databaseName":"%s",
                     "databaseLocation":"%s",
                     "remoteDatabaseId":"%s"
                }
                """,
            databaseName,
            databaseLocation,
            remoteDatabaseId
        );
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void roundTripDatabaseInfo() {
        var databaseName = "neo";
        var databaseLocation = DatabaseInfo.DatabaseLocation.LOCAL;
        var databaseInfo = new DatabaseInfo(databaseName, databaseLocation, Optional.empty());

        var result = deserialize(serialize(databaseInfo), DatabaseInfo.class);

        assertThat(result).isEqualTo(databaseInfo);
    }

    @Test
    void serializeIdMapInfo() {
        var idMapType = ArrayNodeTranslatorBuilder.ID;
        long nodeCount = 1337L;
        long maxOriginalId = 1984L;
        var nodeLabelCounts = new TreeMap<String, Long>();
        nodeLabelCounts.put("A", 42L);
        nodeLabelCounts.put("B", 1984L);

        var idMapInfo = new IdMapInfo(idMapType, nodeCount, maxOriginalId, nodeLabelCounts);

        var result = serialize(idMapInfo);

        var expected = formatWithoutWhitespace(
            """
                {
                    "idMapType": "%s",
                    "nodeCount": %d,
                    "maxOriginalId": %d,
                    "nodeLabelCounts": {
                        "A": 42,
                        "B": 1984
                    }
                }
                """,
            idMapType,
            nodeCount,
            maxOriginalId
        );

        assertThat(result).isEqualTo(expected);
    }

    @Test
    void roundTripIdMapInfo() {
        var idMapType = ArrayNodeTranslatorBuilder.ID;
        long nodeCount = 1337L;
        long maxOriginalId = 1984L;
        var nodeLabelCounts = new TreeMap<String, Long>();
        nodeLabelCounts.put("A", 42L);
        nodeLabelCounts.put("B", 1984L);

        var idMapInfo = new IdMapInfo(idMapType, nodeCount, maxOriginalId, nodeLabelCounts);

        var result = deserialize(serialize(idMapInfo), IdMapInfo.class);

        assertThat(result).isEqualTo(idMapInfo);
    }

    static Stream<Arguments> defaultValues() {
        return Stream.of(
            Arguments.of(
                org.neo4j.gds.api.DefaultValue.of(42L, true),
                """
                    {
                      "value": {
                        "long": 42
                      },
                      "isUserDefined": true
                    }
                    """
            ),
            Arguments.of(
                org.neo4j.gds.api.DefaultValue.of(42L, false),
                """
                    {
                      "value": {
                        "long": 42
                      },
                      "isUserDefined": false
                    }
                    """
            ),
            Arguments.of(
                org.neo4j.gds.api.DefaultValue.of(new long[]{1, 3, 3, 7}, false),
                """
                    {
                      "value": {
                        "long_array": [1, 3, 3, 7]
                      },
                      "isUserDefined": false
                    }
                    """
            ),
            Arguments.of(
                org.neo4j.gds.api.DefaultValue.of(new float[]{1.0f, 3.0f, 3.0f}, true),
                """
                    {
                      "value": {
                        "float_array": [1.0, 3.0, 3.0]
                      },
                      "isUserDefined": true
                    }
                    """
            ),
            Arguments.of(
                org.neo4j.gds.api.DefaultValue.of(new double[]{1.0, 3.0}, true),
                """
                    {
                      "value": {
                        "double_array": [1.0, 3.0]
                      },
                      "isUserDefined": true
                    }
                    """
            ),
            Arguments.of(
                org.neo4j.gds.api.DefaultValue.forFloatArray(),
                """
                    {
                      "value": null,
                      "isUserDefined": false
                    }
                    """
            )
        );
    }

    @ParameterizedTest
    @MethodSource("defaultValues")
    void serializeDefaultValue(org.neo4j.gds.api.DefaultValue defaultValue, String expected) {
        var input = new DefaultValue(defaultValue.getObject(), defaultValue.isUserDefined());

        var result = serialize(input);

        assertThat(result).isEqualTo(formatWithoutWhitespace(expected));
    }

    @Test
    void serializeGraphStoreMetadata() {
        var graphStoreMetadata = getGraphStoreMetadata();

        var result = serialize(graphStoreMetadata);

        var expected = formatWithoutWhitespace(
            """
                {
                  "databaseInfo": {
                    "databaseName": "neo",
                    "databaseLocation": "LOCAL",
                    "remoteDatabaseId": null
                  },
                  "writeMode": "LOCAL",
                  "idMapInfo": {
                    "idMapType": "array",
                    "nodeCount": 42,
                    "maxOriginalId": 42,
                    "nodeLabelCounts": {
                      "A": 42
                    }
                  },
                  "relationshipInfo": {
                    "REL": {
                      "relationshipCount": 1337,
                      "isInverseIndexed": false,
                      "propertyCount": 1
                    }
                  },
                  "nodeSchema": {
                    "A": {
                      "propertySchemas": {
                        "foo": {
                          "valueType": "LONG",
                          "defaultValue": {
                            "value": {
                              "long": 42
                            },
                            "isUserDefined": false
                          },
                          "propertyState": "PERSISTENT"
                        }
                      }
                    }
                  },
                  "relationshipSchema": {
                    "REL": {
                      "direction": "DIRECTED",
                      "propertySchemas": {
                        "bar": {
                          "valueType": "DOUBLE",
                          "defaultValue": {
                            "value": 4.2,
                            "isUserDefined": false
                          },
                          "propertyState": "PERSISTENT",
                          "aggregation": "NONE"
                        }
                      }
                    }
                  }
                }
                """
        );
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void roundTripGraphStoreMetadata() {
        var graphStoreMetadata = getGraphStoreMetadata();

        var result = deserialize(serialize(graphStoreMetadata), GraphStoreMetadata.class);

        assertThat(result).isEqualTo(graphStoreMetadata);
    }

    private static String serialize(Object object) {
        return JsonMapper.builder().build().writeValueAsString(object);
    }

    private static <T> T deserialize(String jsonString, Class<T> clazz) {
        return JsonMapper.builder().build().readValue(jsonString, clazz);
    }

    private static String formatWithoutWhitespace(String base, Object... args) {
        return String.format(base, args)
            .replace(" ", "")
            .replace("\n", "");
    }

    @Test
    void serializeGraphStoreMetadataWithVectorProperties() {
        var graphStoreMetadata = getGraphStoreMetadataWithVectorProperties();

        var result = serialize(graphStoreMetadata);

        var expected = formatWithoutWhitespace(
            """
                {
                  "databaseInfo": {
                    "databaseName": "neo",
                    "databaseLocation": "LOCAL",
                    "remoteDatabaseId": null
                  },
                  "writeMode": "LOCAL",
                  "idMapInfo": {
                    "idMapType": "array",
                    "nodeCount": 42,
                    "maxOriginalId": 42,
                    "nodeLabelCounts": {
                      "A": 42
                    }
                  },
                  "relationshipInfo": {},
                  "nodeSchema": {
                    "A": {
                      "propertySchemas": {
                        "doubleEmbedding": {
                          "valueType": "DOUBLE_VECTOR",
                          "defaultValue": {
                            "value": null,
                            "isUserDefined": false
                          },
                          "propertyState": "PERSISTENT",
                          "dimension": 256
                        },
                        "floatEmbedding": {
                          "valueType": "FLOAT_VECTOR",
                          "defaultValue": {
                            "value": null,
                            "isUserDefined": false
                          },
                          "propertyState": "PERSISTENT",
                          "dimension": 3
                        },
                        "weights": {
                          "valueType": "FLOAT_ARRAY",
                          "defaultValue": {
                            "value": null,
                            "isUserDefined": false
                          },
                          "propertyState": "PERSISTENT"
                        }
                      }
                    }
                  },
                  "relationshipSchema": {}
                }
                """
        );
        assertThat(result).isEqualTo(expected);
    }

    @Test
    void roundTripGraphStoreMetadataWithVectorProperties() {
        var graphStoreMetadata = getGraphStoreMetadataWithVectorProperties();

        var result = deserialize(serialize(graphStoreMetadata), GraphStoreMetadata.class);

        assertThat(result).isEqualTo(graphStoreMetadata);
    }

    private static @NonNull GraphStoreMetadata getGraphStoreMetadataWithVectorProperties() {
        var nodeSchema = Map.of(
            "A",
            new NodeSchema(
                new TreeMap<>(
                    Map.of(
                        "floatEmbedding",
                        new NodePropertySchema(
                            ValueType.FLOAT_VECTOR,
                            new DefaultValue(org.neo4j.gds.api.DefaultValue.forFloatArray().getObject(), false),
                            PropertyState.PERSISTENT,
                            3
                        ),
                        "doubleEmbedding",
                        new NodePropertySchema(
                            ValueType.DOUBLE_VECTOR,
                            new DefaultValue(org.neo4j.gds.api.DefaultValue.forDoubleArray().getObject(), false),
                            PropertyState.PERSISTENT,
                            256
                        ),
                        "weights",
                        new NodePropertySchema(
                            ValueType.FLOAT_ARRAY,
                            new DefaultValue(org.neo4j.gds.api.DefaultValue.forFloatArray().getObject(), false),
                            PropertyState.PERSISTENT
                        )
                    )
                )
            )
        );
        return new GraphStoreMetadata(
            new DatabaseInfo("neo", DatabaseInfo.DatabaseLocation.LOCAL, Optional.empty()),
            WriteMode.LOCAL,
            new IdMapInfo(ArrayNodeTranslatorBuilder.ID, 42, 42, Map.of("A", 42L)),
            Map.of(),
            nodeSchema,
            Map.of()
        );
    }

    private static @NonNull GraphStoreMetadata getGraphStoreMetadata() {
        var databaseLocation = DatabaseInfo.DatabaseLocation.LOCAL;
        var databaseInfo = new DatabaseInfo("neo", databaseLocation, Optional.empty());
        var writeMode = WriteMode.LOCAL;
        var idMapInfo = new IdMapInfo(ArrayNodeTranslatorBuilder.ID, 42, 42, Map.of("A", 42L));
        var relationshipInfo = Map.of(
            "REL",
            new RelationshipInfo(1337L, false, 1)
        );
        var nodeSchema = Map.of(
            "A",
            new NodeSchema(
                Map.of(
                    "foo",
                    new NodePropertySchema(ValueType.LONG, new DefaultValue(42L, false), PropertyState.PERSISTENT)

                )
            )
        );
        var relationshipSchema = Map.of(
            "REL",
            new RelationshipSchema(
                Direction.DIRECTED,
                Map.of(
                    "bar",
                    new RelationshipPropertySchema(
                        ValueType.DOUBLE,
                        new DefaultValue(4.2, false),
                        PropertyState.PERSISTENT,
                        Aggregation.NONE
                    )
                )
            )
        );
        return new GraphStoreMetadata(
            databaseInfo,
            writeMode,
            idMapInfo,
            relationshipInfo,
            nodeSchema,
            relationshipSchema
        );
    }
}
