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

import java.util.Collection;
import java.util.Locale;

import static org.neo4j.gds.core.StringSimilarity.prettySuggestions;

/**
 * Signals a user error: the requested model does not exist.
 * Extends {@link IllegalArgumentException} so that it is not counted as an algorithm failure.
 */
public class ModelDoesNotExistException extends IllegalArgumentException {
    public ModelDoesNotExistException(String modelName, Collection<String> availableModelNames) {
        super(prettySuggestions(
            String.format(Locale.ENGLISH, "Model with name `%s` does not exist.", modelName),
            modelName,
            availableModelNames
        ));
    }
}
