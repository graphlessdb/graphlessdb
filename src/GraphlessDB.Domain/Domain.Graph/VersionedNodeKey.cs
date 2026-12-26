using System;

namespace GraphlessDB.Domain.Graph
{
    public sealed class VersionedNodeKey
    {
        public VersionedNodeKey(string id, int version)
        {
            if (string.IsNullOrWhiteSpace(id))
            {
                throw new ArgumentException("Cannot be null, empty or whitespace", nameof(id));
            }

            if (version < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(version), "Cannot be less than zero");
            }

            Id = id;
            Version = version;
        }

        public string Id { get; }

        public int Version { get; }
    }
}
