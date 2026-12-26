using System;
using System.Diagnostics.CodeAnalysis;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;

namespace GraphlessDB.Query.Services
{
    internal static class ValueFilterItemExtensions
    {
        public static bool IsMatch(this ValueFilterItem source, INode node)
        {
            return IsMatch(source, node, node.GetType());
        }

        public static bool IsMatch(this ValueFilterItem source, IEdge edge)
        {
            return IsMatch(source, edge, edge.GetType());
        }

        public static bool IsMatch(
            this ValueFilterItem source, object entity, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)] Type type)
        {
            var property = type.GetProperty(source.Name)
                ?? throw new GraphlessDBOperationException($"Expected property '{source.Name}' was missing");

            return (source.Value, property.GetValue(entity)) switch
            {
                (EnumFilter filter, var value) => filter.IsMatch(value),
                (IdFilter or StringFilter or DateTimeFilter, null) => false,
                (IdFilter filter, string value) => filter.IsMatch(value),
                (StringFilter filter, string value) => filter.IsMatch(value),
                (DateTimeFilter filter, DateTime value) => filter.IsMatch(value),
                _ => throw new NotSupportedException(),
            };
        }
    }
}
