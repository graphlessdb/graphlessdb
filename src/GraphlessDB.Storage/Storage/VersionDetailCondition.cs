namespace GraphlessDB.Storage
{
    public sealed record VersionDetailCondition(int? NodeVersion, int? AllEdgesVersion)
    {
        public static readonly VersionDetailCondition None = new(null, null);
    }
}
