using System;
using System.Collections.Immutable;

namespace GraphlessDB.Storage
{
    public sealed record NodeIntegrity(
        string TypeName,
        string Subject,
        ImmutableList<Exception> Errors);
}
