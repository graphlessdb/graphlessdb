/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using GraphlessDB.Collections.Immutable;

namespace GraphlessDB.Analyzers
{
    public sealed class GraphSchemaParser
    {
        public static readonly GraphSchemaParser Default = new();

#pragma warning disable CA1822 // Mark members as static
        public GraphSchema Parse(string namespaceValue, string name, string value)
#pragma warning restore CA1822 // Mark members as static
        {
            var enums = ImmutableList.CreateBuilder<EnumSchema>();
            var entities = ImmutableList.CreateBuilder<Entity>();
            using var reader = new StringReader(value);
            var enumSchema = (EnumSchema?)null;
            var entity = (Entity?)null;
            string? line;
            while ((line = reader.ReadLine()) != null)
            {
                line = line.Trim();
                if (line.Length == 0)
                {
                    continue;
                }

                if (enumSchema != null)
                {
                    if (line == "}")
                    {
                        enums.Add(enumSchema);
                        enumSchema = null;
                        continue;
                    }

                    enumSchema = enumSchema with { Values = enumSchema.Values.Items.Add(ParseName(line, line)).ToImmutableListSequence() };
                }
                else if (entity != null)
                {
                    if (line == "}")
                    {
                        entities.Add(entity is Edge { In.NodeName.Length: 0 } or Edge { Out.NodeName.Length: 0 }
                            ? throw new InvalidOperationException($"Edge '{entity.Name}' must have 'in' and 'out'")
                            : entity);
                        entity = null;
                        continue;
                    }

                    entity = ParseEntityLine(entity, line);
                }
                else if (TryParseStart(line, "enum", out var enumName))
                {
                    enumSchema = new EnumSchema(enumName, ImmutableListSequence<string>.Empty);
                }
                else if (TryParseStart(line, "node", out var nodeName))
                {
                    entity = new Node(nodeName, ImmutableListSequence<EntityProperty>.Empty);
                }
                else if (TryParseStart(line, "edge", out var edgeName))
                {
                    entity = new Edge(
                        edgeName,
                        new NodeRef(string.Empty, string.Empty),
                        new NodeRef(string.Empty, string.Empty),
                        ImmutableListSequence<EntityProperty>.Empty);
                }
                else
                {
                    throw InvalidLine(line);
                }
            }

            if (enumSchema != null || entity != null)
            {
                throw new InvalidOperationException($"Invalid schema format, '{enumSchema?.Name ?? entity?.Name}' has no '}}'");
            }

            return new GraphSchema(
                namespaceValue,
                name,
                enums
                    .ToImmutableList()
                    .ToImmutableListSequence(),
                entities
                    .ToImmutableList()
                    .ToImmutableListSequence())
                    .ThrowIfInvalid();
        }

        private static bool TryParseStart(string line, string kind, out string name)
        {
            name = string.Empty;
            if (!line.StartsWith(kind + " ", StringComparison.Ordinal) || !line.EndsWith(" {", StringComparison.Ordinal))
            {
                return false;
            }

            name = ParseName(line.Substring(kind.Length, line.Length - kind.Length - 1), line);
            return true;
        }

        private static Entity ParseEntityLine(Entity entity, string line)
        {
            if (entity is Edge edge)
            {
                if (line.StartsWith("in ", StringComparison.Ordinal))
                {
                    var (name, type) = ParsePair(line.Substring(3), line);
                    return edge with { In = new NodeRef(name, type) };
                }

                if (line.StartsWith("out ", StringComparison.Ordinal))
                {
                    var (name, type) = ParsePair(line.Substring(4), line);
                    return edge with { Out = new NodeRef(name, type) };
                }
            }

            var (propertyName, propertyType) = ParsePair(line, line);
            return entity with
            {
                Properties = entity
                    .Properties
                    .Items
                    .Add(new EntityProperty(propertyName, propertyType))
                    .ToImmutableListSequence()
            };
        }

        private static (string Name, string Type) ParsePair(string value, string line)
        {
            var parts = value.Split(':');
            return parts.Length == 2
                ? (ParseName(parts[0], line), ParseName(parts[1], line))
                : throw InvalidLine(line);
        }

        private static string ParseName(string value, string line)
        {
            var name = value.Trim();
            return name.Length > 0 && name.All(c => char.IsLetterOrDigit(c) || c == '_')
                ? name
                : throw InvalidLine(line);
        }

        private static InvalidOperationException InvalidLine(string line)
        {
            return new InvalidOperationException($"Invalid schema format '{line}'");
        }
    }
}
