# Modes

This directory hosts the modes in GDS.

Modes are integrations or adapters on top of the application layer.
They are used by end products like plugin or Snowflake. 
They sit here by themselves because they can be reusable.

Also, handily, these sit outside application layer, so we can use config-api in them.
Because we absolutely want to avoid having config-api as a dependency in the application layer.

Finally, modes are Neo4j agnostic, so let's keep them clean of those types of dependencies.
