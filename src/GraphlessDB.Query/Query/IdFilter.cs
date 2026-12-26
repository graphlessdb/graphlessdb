namespace GraphlessDB.Query
{
    public sealed class IdFilter : IValueFilter
    {
        public string? Eq { get; set; }
        public string? Ne { get; set; }
        public string[]? In { get; set; }
    }
}
